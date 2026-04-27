"""Storage backends for the cache, with a factory that dispatches on settings."""

from __future__ import annotations

from cache_service.backends.local import LocalDiskBackend
from cache_service.backends.protocol import CacheBackend
from cache_service.backends.s3 import S3Backend
from cache_service.config import Settings

__all__ = [
    "CacheBackend",
    "LocalDiskBackend",
    "S3Backend",
    "make_backend",
]


def make_backend(settings: Settings) -> CacheBackend:
    """Return a backend instance selected by ``settings.backend``."""
    if settings.backend == "local":
        return LocalDiskBackend(
            cache_dir=settings.local.cache_dir,
            orphan_sweep_max_age_hours=settings.local.orphan_sweep_max_age_hours,
        )
    if settings.backend == "s3":
        if settings.s3 is None:
            raise ValueError("backend=s3 requires APP_S3__BUCKET to be set")
        return S3Backend(
            bucket=settings.s3.bucket,
            prefix=settings.s3.prefix,
            region=settings.s3.region,
        )
    raise ValueError(f"unknown backend: {settings.backend}")
