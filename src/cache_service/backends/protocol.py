"""Protocol definition for pluggable cache backends."""

from __future__ import annotations

from typing import Protocol, runtime_checkable


@runtime_checkable
class CacheBackend(Protocol):
    """Storage contract for the cache. Returns bytes; serialization is done upstream."""

    def get(self, key: str) -> bytes | None:
        """Return stored bytes for ``key`` or ``None`` if not present."""
        ...

    def put(self, key: str, data: bytes) -> None:
        """Store ``data`` under ``key``. Idempotent from the caller's perspective."""
        ...

    def has(self, key: str) -> bool:
        """Return ``True`` if ``key`` is present in the backend."""
        ...
