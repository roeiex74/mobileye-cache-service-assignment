"""Tests for ``cache_service.cached_pipeline.CachedPipeline``."""

from __future__ import annotations

import time
from collections.abc import Callable

import numpy as np
import pytest

from cache_service.backends.local import LocalDiskBackend
from cache_service.cached_pipeline import CachedPipeline


def _assert_pipeline_outputs_equal(a: dict, b: dict) -> None:
    """Structural equality for the pipeline-shaped dict (handles numpy arrays)."""
    assert a.keys() == b.keys()
    assert a["clip_name"] == b["clip_name"]
    assert len(a["frame_data"]) == len(b["frame_data"])
    for fa, fb in zip(a["frame_data"], b["frame_data"], strict=True):
        assert fa["frame_id"] == fb["frame_id"]
        np.testing.assert_array_equal(fa["image"], fb["image"])
    assert a["metadata"].keys() == b["metadata"].keys()
    for k in a["metadata"]:
        va, vb = a["metadata"][k], b["metadata"][k]
        if isinstance(va, np.ndarray):
            np.testing.assert_array_equal(va, vb)
        else:
            assert va == vb


def test_cache_miss_invokes_pipeline_and_returns_result(
    local_backend: LocalDiskBackend,
    call_counter_pipeline_fn: Callable[[], tuple[Callable[[str], dict], list[str]]],
) -> None:
    fn, calls = call_counter_pipeline_fn()
    cp = CachedPipeline(pipeline_fn=fn, backend=local_backend, pipeline_version="v1")

    result = cp("clip_a")
    assert calls == ["clip_a"]
    assert result["clip_name"] == "clip_a"


def test_cache_hit_does_not_invoke_pipeline(
    local_backend: LocalDiskBackend,
    call_counter_pipeline_fn: Callable[[], tuple[Callable[[str], dict], list[str]]],
) -> None:
    fn, calls = call_counter_pipeline_fn()
    cp = CachedPipeline(pipeline_fn=fn, backend=local_backend, pipeline_version="v1")

    cp("clip_a")
    cp("clip_a")  # second call must hit cache

    assert calls == ["clip_a"], f"pipeline should not be called twice, got calls={calls}"


def test_cache_hit_returns_structurally_equal_result(
    local_backend: LocalDiskBackend,
    deterministic_pipeline_fn: Callable[[str], dict],
) -> None:
    cp = CachedPipeline(
        pipeline_fn=deterministic_pipeline_fn,
        backend=local_backend,
        pipeline_version="v1",
    )
    first = cp("clip_a")
    second = cp("clip_a")
    _assert_pipeline_outputs_equal(first, second)


def test_version_change_causes_cache_miss(
    local_backend: LocalDiskBackend,
    call_counter_pipeline_fn: Callable[[], tuple[Callable[[str], dict], list[str]]],
) -> None:
    fn, calls = call_counter_pipeline_fn()
    cp_v1 = CachedPipeline(pipeline_fn=fn, backend=local_backend, pipeline_version="v1")
    cp_v2 = CachedPipeline(pipeline_fn=fn, backend=local_backend, pipeline_version="v2")

    cp_v1("clip_a")
    cp_v2("clip_a")

    assert calls == ["clip_a", "clip_a"], "version change must force a recompute"


def test_pipeline_exception_propagates_and_is_not_cached(
    local_backend: LocalDiskBackend,
) -> None:
    call_count = {"n": 0}

    class PipelineError(RuntimeError):
        pass

    def boom(clip_name: str) -> dict:
        call_count["n"] += 1
        raise PipelineError(f"upstream failed for {clip_name}")

    cp = CachedPipeline(pipeline_fn=boom, backend=local_backend, pipeline_version="v1")

    with pytest.raises(PipelineError):
        cp("bad_clip")
    # Second call should ALSO hit the pipeline (no exception was cached).
    with pytest.raises(PipelineError):
        cp("bad_clip")
    assert call_count["n"] == 2, "exceptions must not be cached"


@pytest.mark.parametrize(
    "clip_name",
    [
        "clip/with/slashes",  # would be path-unsafe without hashing
        "clip with spaces",
        "клип_кириллица",  # non-ASCII
        "clip-😀-emoji",  # astral-plane unicode
        "../../etc/passwd",  # path-traversal attempt
    ],
)
def test_unicode_and_path_unsafe_clip_names_roundtrip(
    local_backend: LocalDiskBackend,
    call_counter_pipeline_fn: Callable[[], tuple[Callable[[str], dict], list[str]]],
    clip_name: str,
) -> None:
    """SHA-256 keying must neutralize clip names that would otherwise be path-unsafe."""
    fn, calls = call_counter_pipeline_fn()
    cp = CachedPipeline(pipeline_fn=fn, backend=local_backend, pipeline_version="v1")

    first = cp(clip_name)
    second = cp(clip_name)

    assert calls == [clip_name], "second call must hit cache, not recompute"
    assert first["clip_name"] == clip_name == second["clip_name"]


def test_stats_track_hits_misses_and_hit_is_faster_than_miss(
    local_backend: LocalDiskBackend,
) -> None:
    """Stats counters reflect call outcomes and hit latency beats miss latency.

    Uses a pipeline_fn with a fixed sleep so the miss-path compute time is
    guaranteed to dominate cache read+deserialize. Without the sleep the mock
    pipeline is fast enough that host timing noise could flake the ordering.
    """
    compute_sleep_s = 0.05  # 50 ms floor on every miss

    def slow_pipeline(clip_name: str) -> dict:
        time.sleep(compute_sleep_s)
        return {"clip_name": clip_name, "frame_data": [], "metadata": {}}

    cp = CachedPipeline(
        pipeline_fn=slow_pipeline,
        backend=local_backend,
        pipeline_version="v1",
    )

    cp("clip_a")  # miss
    cp("clip_a")  # hit

    stats = cp.stats()
    assert stats.hits == 1
    assert stats.misses == 1
    # Miss wall time must include at least the 50 ms sleep.
    assert stats.total_compute_s >= compute_sleep_s
    # Hit wall time must be measurably lower than miss wall time.
    assert stats.total_cache_read_s < stats.total_compute_s, (
        f"expected hit ({stats.total_cache_read_s:.4f}s) < miss "
        f"({stats.total_compute_s:.4f}s)"
    )
