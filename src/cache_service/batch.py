"""Batch runner for ``CachedPipeline`` with per-item error isolation."""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field

import structlog

from cache_service.cached_pipeline import CachedPipeline

log = structlog.get_logger(__name__)


@dataclass
class BatchResult:
    """Outcome of ``run_batch``. Successes and failures are keyed by clip name."""

    successes: dict[str, dict] = field(default_factory=dict)
    failures: dict[str, Exception] = field(default_factory=dict)
    elapsed_s: float = 0.0
    hits: int = 0
    misses: int = 0
    total_compute_s: float = 0.0
    total_cache_read_s: float = 0.0


def run_batch(
    clip_names: list[str],
    cached_pipeline: CachedPipeline,
    max_workers: int = 8,
) -> BatchResult:
    """Run ``cached_pipeline`` over ``clip_names`` in parallel, isolating failures."""
    result = BatchResult()
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(cached_pipeline, clip): clip for clip in clip_names}
        for future in as_completed(futures):
            clip = futures[future]
            try:
                result.successes[clip] = future.result()
            except Exception as exc:
                log.error(
                    "batch_item_failed",
                    clip=clip,
                    error=str(exc),
                    error_type=type(exc).__name__,
                    exc_info=True,
                )
                result.failures[clip] = exc
    result.elapsed_s = time.perf_counter() - start

    stats = cached_pipeline.stats()
    result.hits = stats.hits
    result.misses = stats.misses
    result.total_compute_s = stats.total_compute_s
    result.total_cache_read_s = stats.total_cache_read_s
    return result
