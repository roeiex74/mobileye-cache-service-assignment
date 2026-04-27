"""Typer CLI entrypoint. Wires config, backend, cached pipeline, and batch runner."""

from __future__ import annotations

import sys
from pathlib import Path

import typer

# The assignment ships ``pipeline_mock.py`` as a sibling of ``src/``. In dev mode
# (running from the source tree) we add the assignment root to sys.path so the
# mock is importable without installing it. In installed/container mode,
# Path(__file__) resolves inside site-packages and pipeline_mock.py won't exist
# there -- callers must put pipeline_mock on PYTHONPATH (or we deploy it into the
# image at a known path). The guard makes both modes safe.
_ASSIGNMENT_ROOT = Path(__file__).resolve().parent.parent.parent
if (_ASSIGNMENT_ROOT / "pipeline_mock.py").exists() and str(_ASSIGNMENT_ROOT) not in sys.path:
    sys.path.insert(0, str(_ASSIGNMENT_ROOT))

from pipeline_mock import expensive_pipeline  # noqa: E402

from cache_service.backends import make_backend  # noqa: E402
from cache_service.batch import run_batch  # noqa: E402
from cache_service.cached_pipeline import CachedPipeline  # noqa: E402
from cache_service.config import Settings  # noqa: E402
from cache_service.logging_setup import setup_logging  # noqa: E402

# Typer gotcha: an app with exactly one @app.command() treats that command as the
# implicit root, so the command name becomes a positional argument. Registering a
# second command (``version``) forces Typer into subcommand-dispatch mode, so
# ``cache-service run clip_a`` behaves as expected rather than treating ``run`` as
# a clip name.
app = typer.Typer(add_completion=False, help="Cache-wrapped expensive_pipeline runner.")

_CLIPS_ARG = typer.Argument(..., help="Clip names to process.")
_WORKERS_OPT = typer.Option(None, "--max-workers", "-w", help="Override APP_BATCH_MAX_WORKERS.")


@app.command()
def run(
    clips: list[str] = _CLIPS_ARG,
    max_workers: int | None = _WORKERS_OPT,
) -> None:
    """Run the cached pipeline over ``clips`` and print a summary."""
    settings = Settings()
    setup_logging(settings.log_level)

    backend = make_backend(settings)
    cached_pipeline = CachedPipeline(
        pipeline_fn=expensive_pipeline,
        backend=backend,
        pipeline_version=settings.pipeline_version,
    )
    result = run_batch(
        clip_names=clips,
        cached_pipeline=cached_pipeline,
        max_workers=max_workers if max_workers is not None else settings.batch_max_workers,
    )
    typer.echo(
        f"OK: {len(result.successes)} / FAIL: {len(result.failures)}  "
        f"(hits={result.hits}, misses={result.misses}, "
        f"elapsed={result.elapsed_s:.2f}s, "
        f"compute={result.total_compute_s:.2f}s, "
        f"read={result.total_cache_read_s:.2f}s)"
    )
    if result.failures:
        raise typer.Exit(code=1)


@app.command()
def version() -> None:
    """Print the package version."""
    typer.echo("cache-service 0.1.0")


if __name__ == "__main__":
    app()
