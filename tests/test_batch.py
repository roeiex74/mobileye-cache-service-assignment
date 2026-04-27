"""Tests for ``cache_service.batch.run_batch`` and ``BatchResult``."""

from __future__ import annotations

import time

from cache_service.backends.local import LocalDiskBackend
from cache_service.batch import BatchResult, run_batch
from cache_service.cached_pipeline import CachedPipeline


def _make_pipeline(
    backend: LocalDiskBackend, pipeline_fn: object, version: str = "v1"
) -> CachedPipeline:
    return CachedPipeline(
        pipeline_fn=pipeline_fn,  # type: ignore[arg-type]
        backend=backend,
        pipeline_version=version,
    )


def test_all_success(local_backend: LocalDiskBackend) -> None:
    def fn(clip_name: str) -> dict:
        return {"clip": clip_name, "ok": True}

    cp = _make_pipeline(local_backend, fn)
    result = run_batch(["a", "b", "c"], cp, max_workers=2)

    assert isinstance(result, BatchResult)
    assert set(result.successes.keys()) == {"a", "b", "c"}
    assert result.failures == {}
    for clip, payload in result.successes.items():
        assert payload["clip"] == clip
        assert payload["ok"] is True


def test_empty_input_returns_empty_result(local_backend: LocalDiskBackend) -> None:
    def fn(_: str) -> dict:
        return {}

    cp = _make_pipeline(local_backend, fn)
    result = run_batch([], cp, max_workers=4)
    assert result.successes == {}
    assert result.failures == {}


def test_single_failure_isolated_from_others(local_backend: LocalDiskBackend) -> None:
    class UpstreamError(RuntimeError):
        pass

    def fn(clip_name: str) -> dict:
        if clip_name == "b":
            raise UpstreamError("b is bad")
        return {"clip": clip_name}

    cp = _make_pipeline(local_backend, fn)
    result = run_batch(["a", "b", "c"], cp, max_workers=2)

    assert set(result.successes.keys()) == {"a", "c"}
    assert set(result.failures.keys()) == {"b"}
    assert isinstance(result.failures["b"], UpstreamError)


def test_all_failure(local_backend: LocalDiskBackend) -> None:
    class BoomError(RuntimeError):
        pass

    def fn(clip_name: str) -> dict:
        raise BoomError(f"fail {clip_name}")

    cp = _make_pipeline(local_backend, fn)
    result = run_batch(["a", "b", "c"], cp, max_workers=4)

    assert result.successes == {}
    assert set(result.failures.keys()) == {"a", "b", "c"}
    for exc in result.failures.values():
        assert isinstance(exc, BoomError)


def test_concurrency_faster_than_sequential(local_backend: LocalDiskBackend) -> None:
    """With ``max_workers=4`` and 4 items sleeping 0.2s each, wall time should be well
    under the sequential total of 0.8s. Loose bound: under 0.6s.
    """
    sleep_s = 0.2
    n = 4

    def fn(clip_name: str) -> dict:
        time.sleep(sleep_s)
        return {"clip": clip_name}

    cp = _make_pipeline(local_backend, fn)

    start = time.perf_counter()
    result = run_batch([f"c{i}" for i in range(n)], cp, max_workers=n)
    elapsed = time.perf_counter() - start

    assert len(result.successes) == n
    sequential = sleep_s * n
    assert elapsed < sequential * 0.75, (
        f"expected parallel speedup; sequential≈{sequential}s, got {elapsed:.3f}s"
    )
