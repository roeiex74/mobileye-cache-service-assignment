"""Wrapper that adds a cache around a ``Callable[[str], dict]`` pipeline."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

import structlog

from cache_service.backends.protocol import CacheBackend
from cache_service.keys import make_cache_key
from cache_service.serialization import deserialize, serialize

log = structlog.get_logger(__name__)


@dataclass(frozen=True)
class CacheStats:
    """Snapshot of a ``CachedPipeline``'s aggregate counters."""

    hits: int
    misses: int
    total_compute_s: float
    total_cache_read_s: float


class CachedPipeline:
    """Cache-wrapping call shim with the same shape as the wrapped pipeline."""

    def __init__(
        self,
        pipeline_fn: Callable[[str], dict],
        backend: CacheBackend,
        pipeline_version: str,
    ) -> None:
        self._pipeline_fn = pipeline_fn
        self._backend = backend
        self._version = pipeline_version
        # Thread-safe counters: ThreadPoolExecutor calls __call__ concurrently.
        self._lock = threading.Lock()
        self._hits = 0
        self._misses = 0
        self._compute_s = 0.0
        self._read_s = 0.0

    def __call__(self, clip_name: str) -> dict:
        key = make_cache_key(clip_name, self._version)
        start = time.perf_counter()
        cached = self._backend.get(key)

        if cached is not None:
            result = deserialize(cached)
            duration_s = time.perf_counter() - start
            with self._lock:
                self._hits += 1
                self._read_s += duration_s
            log.info(
                "cache_hit",
                clip=clip_name,
                key=key,
                duration_ms=round(duration_s * 1000, 3),
                payload_bytes=len(cached),
            )
            return result

        result = self._pipeline_fn(clip_name)
        payload = serialize(result)
        self._backend.put(key, payload)
        duration_s = time.perf_counter() - start
        with self._lock:
            self._misses += 1
            self._compute_s += duration_s
        log.info(
            "cache_miss",
            clip=clip_name,
            key=key,
            duration_ms=round(duration_s * 1000, 3),
            payload_bytes=len(payload),
        )
        return result

    def stats(self) -> CacheStats:
        """Immutable snapshot of accumulated hit/miss counts and timings."""
        with self._lock:
            return CacheStats(
                hits=self._hits,
                misses=self._misses,
                total_compute_s=self._compute_s,
                total_cache_read_s=self._read_s,
            )
