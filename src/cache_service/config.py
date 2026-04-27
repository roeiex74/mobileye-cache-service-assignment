"""Application settings loaded from environment variables via pydantic-settings."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import BaseModel, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class LocalBackendSettings(BaseModel):
    """Settings specific to the local-disk backend."""

    cache_dir: Path = Path("/var/cache/clips")
    orphan_sweep_max_age_hours: int = 1


class S3BackendSettings(BaseModel):
    """Settings specific to the S3 backend."""

    bucket: str
    prefix: str = "cache/"
    region: str = "eu-west-1"


class Settings(BaseSettings):
    """Top-level settings. Env vars use prefix ``APP_`` and ``__`` as nested delimiter."""

    backend: Literal["local", "s3"] = "local"
    pipeline_version: str = "v1"
    local: LocalBackendSettings = LocalBackendSettings()
    s3: S3BackendSettings | None = None
    log_level: str = "INFO"
    batch_max_workers: int = 8

    model_config = SettingsConfigDict(
        env_prefix="APP_",
        env_nested_delimiter="__",
        env_file=".env",
        extra="ignore",
    )

    @model_validator(mode="after")
    def _validate_backend_requirements(self) -> Settings:
        """Fail loudly if backend=s3 is selected without an S3 bucket configured."""
        if self.backend == "s3" and (self.s3 is None or not self.s3.bucket):
            raise ValueError("backend=s3 requires APP_S3__BUCKET to be set")
        return self
