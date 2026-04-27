"""Local-disk cache backend. Atomic writes via tmp-file + ``os.replace``."""

from __future__ import annotations

import os
import time
from pathlib import Path

import structlog

log = structlog.get_logger(__name__)


class LocalDiskBackend:
    """File-per-key cache on the local filesystem.

    Writes are atomic: each ``put`` writes to ``{target}.tmp.{pid}`` in the same
    directory as the target, then ``os.replace`` swaps it in. Orphan tmp files
    left behind by killed processes are swept on startup.
    """

    def __init__(self, cache_dir: Path, orphan_sweep_max_age_hours: int = 1) -> None:
        self.cache_dir = Path(cache_dir)
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self._sweep_orphans(max_age_hours=orphan_sweep_max_age_hours)

    def _path(self, key: str) -> Path:
        return self.cache_dir / key

    def get(self, key: str) -> bytes | None:
        path = self._path(key)
        if not path.exists():
            return None
        return path.read_bytes()

    def put(self, key: str, data: bytes) -> None:
        target = self._path(key)
        # CRITICAL: tmp file must sit in the same directory as the target so that
        # os.replace performs an atomic rename within a single filesystem.
        # Use with_name(..append..) rather than with_suffix so keys containing dots
        # (not possible with sha256 hex today, but defensive) don't silently alias.
        tmp = target.with_name(f"{target.name}.tmp.{os.getpid()}")
        tmp.write_bytes(data)
        os.replace(tmp, target)  # noqa: PTH105 -- explicit os.replace for atomicity clarity

    def has(self, key: str) -> bool:
        return self._path(key).exists()

    def _sweep_orphans(self, max_age_hours: int) -> None:
        """Delete ``*.tmp.*`` files older than ``max_age_hours`` on startup."""
        cutoff = time.time() - max_age_hours * 3600
        for p in self.cache_dir.glob("*.tmp.*"):
            try:
                if p.stat().st_mtime < cutoff:
                    p.unlink(missing_ok=True)
                    log.info("local_orphan_swept", path=str(p))
            except OSError as exc:
                log.warning("local_orphan_sweep_failed", path=str(p), error=str(exc))
