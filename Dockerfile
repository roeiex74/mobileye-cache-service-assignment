# syntax=docker/dockerfile:1.7
# Multi-stage build for the cache-service CLI.
#   Stage 1 (builder): install the package + deps into a venv
#   Stage 2 (runtime): minimal image, non-root, copy the venv

# ---------- Stage 1: builder ----------
FROM python:3.11-slim AS builder

WORKDIR /build

# Build a virtualenv and install the package + deps into it so we can copy a
# single self-contained tree to the runtime stage.
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

RUN pip install --no-cache-dir --upgrade pip

# Copy only what's needed to install the package. Tests, docs, and local
# caches are excluded via .dockerignore to keep builder context small.
COPY pyproject.toml ./
COPY src ./src

RUN pip install --no-cache-dir .


# ---------- Stage 2: runtime ----------
FROM python:3.11-slim AS runtime

# Non-root user for the runtime. UID is explicit so mounted volumes can be
# chowned to 1000 without guessing.
RUN useradd --create-home --uid 1000 --shell /bin/bash appuser

# Copy the prebuilt venv; this brings in the cache_service package + boto3,
# pydantic, typer, structlog, tenacity, numpy. No build tools in the final image.
COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

WORKDIR /app

# pipeline_mock.py lives outside `src/` in the assignment layout ("DO NOT
# MODIFY" per the brief). We drop it into /app and surface it via PYTHONPATH
# so `from pipeline_mock import expensive_pipeline` resolves inside the
# container. The cli.py guard ensures this doesn't conflict with dev mode,
# where the file is found relative to the source tree instead.
COPY pipeline_mock.py /app/pipeline_mock.py
ENV PYTHONPATH=/app

# Default local-backend cache directory inside the container. The built-in
# default (/var/cache/clips) isn't writable by the non-root user without a
# chown dance, so we point at a /app-owned path that's created below. S3
# backend users can ignore this and set APP_BACKEND=s3 + APP_S3__BUCKET.
ENV APP_LOCAL__CACHE_DIR=/app/cache

RUN mkdir -p /app/cache && chown -R appuser:appuser /app

USER appuser

# Structured JSON logs by default in containers. Override with LOG_FORMAT=console
# for local-pretty development runs.
ENV LOG_FORMAT=json

ENTRYPOINT ["cache-service"]
CMD ["--help"]
