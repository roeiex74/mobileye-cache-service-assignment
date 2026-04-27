"""Shared fixtures for the cache-service test suite."""

from __future__ import annotations

import os
from collections.abc import Callable, Iterator
from pathlib import Path

import boto3
import numpy as np
import pytest
from moto import mock_aws

from cache_service.backends.local import LocalDiskBackend
from cache_service.backends.s3 import S3Backend

TEST_BUCKET = "test-cache-bucket"
TEST_REGION = "us-east-1"
TEST_PREFIX = "cache/"


@pytest.fixture
def tmp_cache_dir(tmp_path: Path) -> Path:
    """Provide a fresh cache directory per test."""
    d = tmp_path / "cache"
    d.mkdir()
    return d


@pytest.fixture
def local_backend(tmp_cache_dir: Path) -> LocalDiskBackend:
    """A ``LocalDiskBackend`` rooted at a fresh tmp directory."""
    return LocalDiskBackend(cache_dir=tmp_cache_dir, orphan_sweep_max_age_hours=1)


@pytest.fixture
def mock_s3_env() -> Iterator[str]:
    """Spin up a mocked S3 via ``moto.mock_aws`` and yield the bucket name."""
    # Ensure no real AWS credentials leak into the test.
    old = {k: os.environ.get(k) for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")}
    os.environ["AWS_ACCESS_KEY_ID"] = "testing"
    os.environ["AWS_SECRET_ACCESS_KEY"] = "testing"  # noqa: S105 -- moto dummy creds
    os.environ["AWS_DEFAULT_REGION"] = TEST_REGION
    try:
        with mock_aws():
            client = boto3.client("s3", region_name=TEST_REGION)
            client.create_bucket(Bucket=TEST_BUCKET)
            yield TEST_BUCKET
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


@pytest.fixture
def s3_backend(mock_s3_env: str) -> S3Backend:
    """An ``S3Backend`` pointing at the moto-mocked bucket."""
    return S3Backend(bucket=mock_s3_env, prefix=TEST_PREFIX, region=TEST_REGION)


@pytest.fixture
def sample_pipeline_output() -> dict:
    """A realistic payload shaped like ``expensive_pipeline``'s return value."""
    rng = np.random.default_rng(seed=42)
    return {
        "clip_name": "sample_clip",
        "frame_data": [
            {
                "frame_id": i,
                "image": rng.integers(0, 255, (4, 4, 3), dtype=np.uint8),
                "speed": float(rng.uniform(0, 120)),
                "yaw_rate": float(rng.uniform(-5, 5)),
            }
            for i in range(3)
        ],
        "metadata": {
            "focal_length": float(rng.uniform(500, 2000)),
            "camera_height": float(rng.uniform(1.0, 2.0)),
            "pitch": float(rng.uniform(-2, 2)),
            "yaw": float(rng.uniform(-2, 2)),
            "roll": float(rng.uniform(-0.5, 0.5)),
            "rotation_matrix": rng.uniform(-1.0, 1.0, (4, 4)),
        },
    }


@pytest.fixture
def deterministic_pipeline_fn() -> Callable[[str], dict]:
    """A fake pipeline that is truly deterministic across calls.

    The real ``expensive_pipeline`` calls ``np.random.default_rng()`` without a
    seed, so it is NOT deterministic. This fake seeds on ``clip_name`` so tests
    can assert equality between runs.
    """

    def _fn(clip_name: str) -> dict:
        seed = abs(hash(clip_name)) % (2**32)
        rng = np.random.default_rng(seed=seed)
        return {
            "clip_name": clip_name,
            "frame_data": [
                {
                    "frame_id": i,
                    "image": rng.integers(0, 255, (4, 4, 3), dtype=np.uint8),
                    "speed": float(rng.uniform(0, 120)),
                    "yaw_rate": float(rng.uniform(-5, 5)),
                }
                for i in range(2)
            ],
            "metadata": {
                "rotation_matrix": rng.uniform(-1.0, 1.0, (4, 4)),
                "focal_length": float(rng.uniform(500, 2000)),
            },
        }

    return _fn


@pytest.fixture
def call_counter_pipeline_fn() -> Callable[[], tuple[Callable[[str], dict], list[str]]]:
    """Factory returning ``(pipeline_fn, calls_list)``.

    ``calls_list`` records the clip_name of every invocation so tests can verify
    that a cache hit skips the pipeline.
    """

    def _factory() -> tuple[Callable[[str], dict], list[str]]:
        calls: list[str] = []

        def _fn(clip_name: str) -> dict:
            calls.append(clip_name)
            rng = np.random.default_rng(seed=len(calls))
            return {
                "clip_name": clip_name,
                "frame_data": [
                    {
                        "frame_id": 0,
                        "image": rng.integers(0, 255, (2, 2, 3), dtype=np.uint8),
                    }
                ],
                "metadata": {"call_index": len(calls)},
            }

        return _fn, calls

    return _factory
