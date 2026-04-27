"""Cache-key derivation. Pure, deterministic, filesystem-safe."""

from __future__ import annotations

import hashlib


def make_cache_key(clip_name: str, pipeline_version: str) -> str:
    """Return the SHA-256 hex digest of ``clip_name|pipeline_version``.

    Version is included so bumping the pipeline version invalidates the whole cache
    without requiring a delete sweep.
    """
    payload = f"{clip_name}|{pipeline_version}".encode()
    return hashlib.sha256(payload).hexdigest()
