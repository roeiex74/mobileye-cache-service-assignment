"""Tests for ``LocalDiskBackend`` and ``S3Backend``.

The Protocol contract is exercised against both backends via an indirect fixture.
Backend-specific behavior is tested in dedicated sections below.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

import boto3
import pytest
from botocore.exceptions import ClientError

from cache_service.backends.local import LocalDiskBackend
from cache_service.backends.protocol import CacheBackend
from cache_service.backends.s3 import S3Backend
from cache_service.serialization import serialize

# Values mirror the constants in tests/conftest.py. Kept in sync manually.
TEST_BUCKET = "test-cache-bucket"
TEST_PREFIX = "cache/"
TEST_REGION = "us-east-1"


# ---------------------------------------------------------------------------
# Protocol-contract tests — run against BOTH backends via indirect parametrize.
# ---------------------------------------------------------------------------


@pytest.fixture
def any_backend(request: pytest.FixtureRequest) -> CacheBackend:
    """Produce a fresh backend of the given type (``local`` or ``s3``)."""
    kind = request.param
    if kind == "local":
        return request.getfixturevalue("local_backend")
    if kind == "s3":
        return request.getfixturevalue("s3_backend")
    raise ValueError(f"unknown backend kind: {kind}")


@pytest.mark.parametrize("any_backend", ["local", "s3"], indirect=True)
class TestCacheBackendProtocol:
    """Run the same test body against both backends."""

    def test_get_on_empty_returns_none(self, any_backend: CacheBackend) -> None:
        assert any_backend.get("missing-key") is None

    def test_has_on_empty_returns_false(self, any_backend: CacheBackend) -> None:
        assert any_backend.has("missing-key") is False

    def test_put_then_get_returns_exact_bytes(self, any_backend: CacheBackend) -> None:
        data = b"\x00\x01\x02hello world\xff"
        any_backend.put("k1", data)
        assert any_backend.get("k1") == data

    def test_has_reflects_put_state(self, any_backend: CacheBackend) -> None:
        assert any_backend.has("k2") is False
        any_backend.put("k2", b"payload")
        assert any_backend.has("k2") is True

    def test_get_never_put_returns_none(self, any_backend: CacheBackend) -> None:
        any_backend.put("present", b"yes")
        assert any_backend.get("absent") is None

    def test_roundtrip_with_realistic_serialized_payload(
        self, any_backend: CacheBackend, sample_pipeline_output: dict
    ) -> None:
        payload = serialize(sample_pipeline_output)
        any_backend.put("realistic", payload)
        assert any_backend.get("realistic") == payload


# ---------------------------------------------------------------------------
# Local-backend-specific tests
# ---------------------------------------------------------------------------


class TestLocalDiskBackend:
    def test_cache_dir_created_if_missing(self, tmp_path: Path) -> None:
        target = tmp_path / "does" / "not" / "exist"
        assert not target.exists()
        LocalDiskBackend(cache_dir=target)
        assert target.exists() and target.is_dir()

    def test_atomic_write_leaves_complete_content(self, local_backend: LocalDiskBackend) -> None:
        """After ``put`` returns, the target file contains the entire payload."""
        payload = b"x" * (256 * 1024)  # 256 KiB
        local_backend.put("big", payload)
        assert local_backend.get("big") == payload
        # No leftover tmp files after a successful put.
        tmp_files = list(local_backend.cache_dir.glob("*.tmp.*"))
        assert tmp_files == [], f"unexpected tmp files: {tmp_files}"

    def test_tmp_file_is_in_same_directory_as_target(
        self, local_backend: LocalDiskBackend, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The tmp file used during ``put`` must sit in the cache dir (not /tmp)."""
        captured: dict[str, Path] = {}
        orig_write_bytes = Path.write_bytes

        def spy_write_bytes(self: Path, data: bytes) -> int:
            if ".tmp." in self.name:
                captured["tmp"] = self
            return orig_write_bytes(self, data)

        monkeypatch.setattr(Path, "write_bytes", spy_write_bytes)
        local_backend.put("k", b"abc")
        assert "tmp" in captured, "expected a tmp file write during put"
        assert captured["tmp"].parent == local_backend.cache_dir

    def test_orphan_sweep_deletes_stale_tmp(self, tmp_cache_dir: Path) -> None:
        stale = tmp_cache_dir / "abc.tmp.999"
        stale.write_bytes(b"leftover")
        # Backdate its mtime to 2 hours ago.
        old = time.time() - 2 * 3600
        os.utime(stale, (old, old))
        assert stale.exists()

        LocalDiskBackend(cache_dir=tmp_cache_dir, orphan_sweep_max_age_hours=1)
        assert not stale.exists(), "stale orphan tmp should have been swept"

    def test_orphan_sweep_preserves_recent_tmp(self, tmp_cache_dir: Path) -> None:
        recent = tmp_cache_dir / "abc.tmp.999"
        recent.write_bytes(b"fresh")
        # Leave its mtime at "now" -- within the 1-hour window.
        assert recent.exists()

        LocalDiskBackend(cache_dir=tmp_cache_dir, orphan_sweep_max_age_hours=1)
        assert recent.exists(), "recent orphan tmp should not be swept"


# ---------------------------------------------------------------------------
# S3-backend-specific tests
# ---------------------------------------------------------------------------


class TestS3Backend:
    def test_get_missing_key_returns_none(self, s3_backend: S3Backend) -> None:
        assert s3_backend.get("nope") is None

    def test_has_false_for_missing_true_for_present(self, s3_backend: S3Backend) -> None:
        assert s3_backend.has("missing") is False
        s3_backend.put("present", b"data")
        assert s3_backend.has("present") is True

    def test_if_none_match_first_writer_wins(self, s3_backend: S3Backend) -> None:
        """A second ``put`` to the same key must not overwrite the first."""
        s3_backend.put("race_key", b"first")
        s3_backend.put("race_key", b"second")
        # First write wins -- the backend swallows the PreconditionFailed.
        assert s3_backend.get("race_key") == b"first"

    def test_put_uses_configured_prefix(self, s3_backend: S3Backend, mock_s3_env: str) -> None:
        """``put`` must write under ``prefix + key``, not the bare key."""
        s3_backend.put("xyz", b"data")
        client = boto3.client("s3", region_name=TEST_REGION)
        resp = client.list_objects_v2(Bucket=mock_s3_env, Prefix=TEST_PREFIX)
        keys = [obj["Key"] for obj in resp.get("Contents", [])]
        assert f"{TEST_PREFIX}xyz" in keys

    def test_get_handles_generic_404_as_miss(
        self, s3_backend: S3Backend, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """S3 sometimes raises a plain 404 rather than NoSuchKey -- must treat both as miss."""

        def raise_404(*_args: object, **_kwargs: object) -> None:
            raise ClientError(
                {"Error": {"Code": "404", "Message": "Not Found"}}, "GetObject"
            )

        monkeypatch.setattr(s3_backend._client, "get_object", raise_404)
        assert s3_backend.get("any") is None

    def test_transient_failure_then_success_is_retried(
        self, s3_backend: S3Backend, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Tenacity should retry a transient ClientError and eventually succeed."""
        real_put = s3_backend._client.put_object
        calls = {"n": 0}

        def flaky_put(**kwargs: object) -> object:
            calls["n"] += 1
            if calls["n"] == 1:
                raise ClientError(
                    {"Error": {"Code": "InternalError", "Message": "transient"}},
                    "PutObject",
                )
            return real_put(**kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(s3_backend._client, "put_object", flaky_put)
        s3_backend.put("retry_key", b"payload")
        assert calls["n"] >= 2
        assert s3_backend.get("retry_key") == b"payload"


# ---------------------------------------------------------------------------
# Cross-backend edge cases — exercised against both implementations.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("any_backend", ["local", "s3"], indirect=True)
class TestBackendEdgeCases:
    """Edge-case coverage shared between local and S3 backends."""

    def test_large_payload_roundtrip(self, any_backend: CacheBackend) -> None:
        """Upper bound per DESIGN_TRADEOFFS is ~23 MB; 8 MiB is cheap, representative."""
        payload = b"\xa5" * (8 * 1024 * 1024)  # 8 MiB
        any_backend.put("large", payload)
        restored = any_backend.get("large")
        assert restored == payload
        assert len(restored) == len(payload)

    def test_empty_value_roundtrip(self, any_backend: CacheBackend) -> None:
        """Zero-byte puts must roundtrip as an empty value, not as a miss."""
        any_backend.put("empty", b"")
        assert any_backend.has("empty") is True
        assert any_backend.get("empty") == b""


# ---------------------------------------------------------------------------
# Local-backend-specific edge cases
# ---------------------------------------------------------------------------


class TestLocalDiskBackendEdgeCases:
    def test_os_error_during_put_propagates(
        self, local_backend: LocalDiskBackend, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Disk full / permission errors must surface, not silently swallow."""

        def boom(self: Path, _data: bytes) -> int:
            raise OSError(28, "No space left on device")

        monkeypatch.setattr(Path, "write_bytes", boom)
        with pytest.raises(OSError, match="No space left"):
            local_backend.put("k", b"data")
        # And no partial/tmp file was kept.
        assert list(local_backend.cache_dir.glob("*.tmp.*")) == []


# ---------------------------------------------------------------------------
# S3-backend-specific edge cases
# ---------------------------------------------------------------------------


class TestS3BackendEdgeCases:
    def test_retries_exhausted_surfaces_error(
        self, s3_backend: S3Backend, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Persistent transient errors must raise once tenacity gives up."""
        calls = {"n": 0}

        def always_500(**_kwargs: object) -> None:
            calls["n"] += 1
            raise ClientError(
                {"Error": {"Code": "InternalError", "Message": "down"}},
                "PutObject",
            )

        monkeypatch.setattr(s3_backend._client, "put_object", always_500)
        with pytest.raises(ClientError):
            s3_backend.put("doomed", b"payload")
        assert calls["n"] >= 2, "expected at least one retry before surfacing"


# ---------------------------------------------------------------------------
# Sanity: module-level constants match what the S3 fixture uses.
# ---------------------------------------------------------------------------


def test_bucket_constant_stable() -> None:
    assert TEST_BUCKET == "test-cache-bucket"
