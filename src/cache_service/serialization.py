"""Serialization of pipeline outputs to bytes with a magic-header sentinel."""

from __future__ import annotations

import pickle

MAGIC = b"RCLP\x01"  # Road-CLiP, version 1 -- format sentinel, not a tamper guard.


class CacheFormatError(Exception):
    """Raised when serialized bytes lack the expected magic header."""


def serialize(obj: dict) -> bytes:
    """Serialize ``obj`` to bytes with a leading magic header."""
    return MAGIC + pickle.dumps(obj, protocol=5)


def deserialize(data: bytes) -> dict:
    """Deserialize bytes produced by ``serialize``. Raises ``CacheFormatError`` on mismatch."""
    if not data.startswith(MAGIC):
        raise CacheFormatError(
            f"magic header mismatch: expected {MAGIC!r}, got {data[: len(MAGIC)]!r}"
        )
    return pickle.loads(data[len(MAGIC) :])
