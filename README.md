# cache-service

A persistent caching layer wrapping an expensive ML pipeline. Caches per-clip outputs on local disk or S3 so repeated runs are instant instead of 2–5 minutes. Ships two interchangeable backends selected via config, atomic writes with first-writer-wins semantics, per-item error isolation in batch, and structlog-based observability.

---

## Architecture at a glance

```
           ┌───────────────────────────────────────────────────────────┐
           │                    run_batch(clip_names)                  │
           │                 (ThreadPoolExecutor + isolation)           │
           └───────────────────────────┬───────────────────────────────┘
                                       │ per-clip
                                       ▼
                   ┌────────────────────────────────────┐
                   │          CachedPipeline            │
                   │   1. key = sha256(clip|version)    │
                   │   2. backend.get(key) → hit → deser│
                   │   3. miss → run pipeline           │
                   │   4. serialize + backend.put       │
                   └──────────┬──────────────┬──────────┘
                              │              │
                      ┌───────▼───┐   ┌──────▼───────┐
                      │ Serializer│   │ CacheBackend │  (Protocol)
                      │ pickle p5 │   └──────┬───────┘
                      │ + magic   │          │
                      └───────────┘   ┌──────┴────────┐
                                ┌─────▼──────┐  ┌─────▼──────┐
                                │ LocalDisk  │  │    S3      │
                                │ tmp+rename │  │ IfNoneMatch│
                                └────────────┘  └────────────┘
```

Full walkthrough of modules, invariants, and lifecycle flows: [MECHANISM_DESIGN.md](./MECHANISM_DESIGN.md).

Modules under `src/cache_service/`:
- `config.py` — pydantic-settings, `APP_` env prefix
- `keys.py` — `sha256(clip_name|pipeline_version)` hex digest
- `serialization.py` — pickle protocol 5 + 5-byte magic header
- `backends/` — `protocol.py`, `local.py`, `s3.py`, plus `make_backend()` factory
- `cached_pipeline.py` — `CachedPipeline` callable wrapper
- `batch.py` — `run_batch()` with `ThreadPoolExecutor`
- `cli.py` — Typer entrypoint
- `logging_setup.py` — structlog (JSON in containers, pretty in dev)

---

## Quickstart — local backend

```bash
# 1. Install (editable, with dev extras for tests)
pip install -e ".[dev]"

# 2. Configure
cp .env.example .env
# Edit .env: set APP_BACKEND=local and APP_LOCAL__CACHE_DIR=/tmp/cache-service
# Or override inline (see step 3).

# 3. Run a batch
APP_BACKEND=local APP_LOCAL__CACHE_DIR=/tmp/cache-service \
    cache-service run clip_a clip_b clip_c

# 4. Observe the logs. First run: three `cache_miss` entries. Re-run the same
#    command: three `cache_hit` entries and sub-millisecond per-clip reads.
cache-service run clip_a clip_b clip_c
```

---

## Quickstart — S3 backend

Assumes AWS credentials are already resolvable by boto3 (`~/.aws/credentials`, env vars, or instance role).

```bash
# 1. Create a bucket (one-off)
aws s3 mb s3://my-cache-bucket --region eu-west-1

# 2. Point the service at it
export APP_BACKEND=s3
export APP_S3__BUCKET=my-cache-bucket
export APP_S3__REGION=eu-west-1

# 3. Run
cache-service run clip_a clip_b clip_c
```

Missing `APP_S3__BUCKET` with `APP_BACKEND=s3` fails loudly at startup (pydantic `ValidationError`).

---

## CLI reference

Two subcommands:

```bash
cache-service run <clip_name> [<clip_name> ...] [--max-workers N]
cache-service version
```

- `run` — process one or more clips through the cached pipeline. `--max-workers` / `-w` overrides `APP_BATCH_MAX_WORKERS`. Exits non-zero if any clip failed.
- `version` — print the package version.

**Typer invocation note.** The CLI registers `run` and `version` as distinct subcommands, so the subcommand name is required:

```bash
# Correct
cache-service run clip_a clip_b

# Wrong — Typer treats `clip_a` as the subcommand and errors out
cache-service clip_a clip_b
```

---

## Configuration

All settings come from environment variables (`APP_` prefix, `__` for nested fields). An optional `.env` file at the working directory is picked up automatically.

| Env var | Default | Purpose |
|---|---|---|
| `APP_BACKEND` | `local` | `local` or `s3` |
| `APP_PIPELINE_VERSION` | `v1` | Cache-busting tag mixed into every key |
| `APP_LOG_LEVEL` | `INFO` | structlog filter level |
| `APP_BATCH_MAX_WORKERS` | `8` | ThreadPool size for `run_batch` |
| `APP_LOCAL__CACHE_DIR` | `/var/cache/clips` | Local backend cache directory (Docker image overrides to `/app/cache`) |
| `APP_LOCAL__ORPHAN_SWEEP_MAX_AGE_HOURS` | `1` | Startup-sweep cutoff for `.tmp.*` orphans |
| `APP_S3__BUCKET` | (required when `APP_BACKEND=s3`) | S3 bucket name |
| `APP_S3__PREFIX` | `cache/` | Key prefix inside the bucket |
| `APP_S3__REGION` | `eu-west-1` | S3 region passed to boto3 |
| `LOG_FORMAT` | unset (pretty) | Set to `json` for structured JSON logs |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_DEFAULT_REGION` | — | Standard boto3 credential resolution |

See [MECHANISM_DESIGN.md §6](./MECHANISM_DESIGN.md) for the authoritative table.

---

## Usage examples

```bash
# Single clip, local backend, pretty logs
APP_BACKEND=local cache-service run clip_42

# Batch with explicit worker override
cache-service run clip_a clip_b clip_c clip_d --max-workers 2

# S3 backend via .env file
cp .env.example .env   # edit APP_S3__BUCKET
cache-service run clip_a clip_b
```

Expected output (successful run):

```
OK: 3 / FAIL: 0
```

A partial failure prints the same summary with a non-zero failure count and exits with code 1. The failing clip is logged as a `batch_item_failed` structured event with `clip`, `error`, `error_type`, and a traceback.

---

## Docker

Multi-stage Dockerfile. Builder stage installs the package into a venv; runtime stage is `python:3.11-slim` with the venv copied in, no build tools, running as non-root `appuser` (UID 1000). Defaults to JSON logs (`LOG_FORMAT=json`) and a writable cache dir at `/app/cache`.

```bash
# Build
docker build -t cache-service .

# Run — local backend (cache lives inside the container; lost on removal)
docker run --rm cache-service run clip_a clip_b clip_c

# Run — local backend with a host-mounted cache (persistent across runs)
docker run --rm \
    -v "$PWD/.cache:/app/cache" \
    cache-service run clip_a clip_b clip_c

# Run — S3 backend via .env file
docker run --rm --env-file .env cache-service run clip_a clip_b
```

The container entrypoint is `cache-service`; `CMD ["--help"]` so `docker run --rm cache-service` prints usage.

---

## Testing

```bash
# From the project root
pip install -e ".[dev]"
PYTHONPATH=src pytest
```

The suite has 47 tests across 5 files covering keys, serialization, both backends (parametrized over `LocalDiskBackend` and `S3Backend`), the `CachedPipeline` wrapper, and batch isolation. S3 tests use `moto[s3]` — no real AWS calls.

---

## Design highlights

- **`CacheBackend` Protocol with two implementations** — `LocalDiskBackend` (default, zero AWS setup for the reviewer) and `S3Backend` (production/distributed). Selected via `APP_BACKEND` through a single factory function.
- **Pickle protocol 5 + 5-byte magic header (`RCLP\x01`)** — fastest option for numpy-heavy nested dicts with zero-copy out-of-band buffers; the magic byte catches format drift and accidental mixing with other pickle files. Not a security boundary; the cache is a closed trust domain.
- **Atomic writes** — local backend writes to `{target}.tmp.{pid}` in the same directory, then `os.replace`; S3 backend uses `PutObject(IfNoneMatch="*")` for true first-writer-wins across distributed workers.
- **First-writer-wins semantics** — the first bytes to reach storage stay. Acceptable because the underlying pipeline is non-deterministic (see Known limitations), and both plausible outputs are valid.
- **Per-item error isolation in batch** — `run_batch` catches per-future exceptions, logs a structured `batch_item_failed` event, and continues; returns a `BatchResult` with separate `successes` and `failures` maps.
- **Fail-loudly config** — `APP_BACKEND=s3` without `APP_S3__BUCKET` raises at startup, not at first S3 call.
- **structlog everywhere** — `cache_hit`, `cache_miss`, `s3_put_lost_race`, `batch_item_failed` as first-class structured events; JSON renderer in containers, pretty renderer in dev.

Full rationale, rejected alternatives, and the menu of options considered per decision: [DESIGN_TRADEOFFS.md](./DESIGN_TRADEOFFS.md).

---

## Tradeoffs taken for the 3-hour scope

Each item ships the simpler shape and documents the production move. See the "Production / Scale-up Considerations" section of [DESIGN_TRADEOFFS.md](./DESIGN_TRADEOFFS.md) for the complete list.

- **Shipped a config toggle between one local and one S3 backend** — production would add a tiered cache (in-process LRU → local SSD → S3 → Glacier with lifecycle rules) because single-layer caches either waste money on hot data in S3 or lose durability when the node recycles.
- **Shipped pickle with a magic header, no compression** — production would add a `Serializer` Protocol and apply an image codec (JPEG/WebP) to the `image` field because generic byte compression gives <1% on near-random uint8 pixels while a domain codec gives 10–20x.
- **Shipped `IfNoneMatch="*"` for the S3 store race but no compute dedup** — production would add a Redis or DynamoDB-backed distributed lock (singleflight) because when recompute is 2–5 minutes, duplicate compute on popular keys wastes real money. Here, same-clip concurrency is rare enough to swallow.
- **Shipped `structlog` log lines for hit/miss/error** — production would add Prometheus metrics (hit rate, p95 read latency, payload-size histogram) and OpenTelemetry traces because hit-rate SLOs and per-layer latency attribution cannot be reconstructed from log tailing at scale.
- **Shipped `tenacity` retries on S3 only** — production would add bounded retry with a dead-letter destination on local FS `OSError(EIO)` because disk flakiness at fleet scale deserves the same replay tooling as network flakiness.
- **Shipped a synchronous startup sweep for `.tmp.*` orphans** — production would run a cron-based cleaner (k8s CronJob / ECS scheduled task) because `glob` on a million-entry cache directory blocks startup for seconds.

---

## Known limitations / next steps

- **Non-deterministic mock pipeline.** `pipeline_mock.py` uses an unseeded `np.random.default_rng()`, so repeated calls for the same `clip_name` return different bytes. The honest semantic is therefore **first-call-wins by `clip_name`**, not "cached output equals recomputed output." Upstream determinism is the pipeline's responsibility, not the cache's.
- **No DELETE in the cache API.** The `CacheBackend` Protocol exposes only `get`, `put`, `has`. Invalidation is by bumping `APP_PIPELINE_VERSION` (old keys become unreachable but remain on disk / in S3). A purge CLI is the natural next step.
- **No TTL or eviction.** The cache grows unbounded until operator intervention. S3 lifecycle rules handle this in practice but are not configured here.
- **No metrics beyond structlog.** No Prometheus, no CloudWatch metrics, no hit-rate SLO alerting. Log tailing is the only current observability surface.
- **No in-process singleflight.** N concurrent requests for the same uncached clip each run the pipeline; only the store is coordinated. Fine for this workload; not fine at scale. See [DESIGN_TRADEOFFS.md Decision 4](./DESIGN_TRADEOFFS.md).
- **Cache directory assumed to be on a local filesystem.** Atomic `os.replace` holds on same-mount ext4/xfs/apfs and on Windows. NFS breaks the guarantee (client-side caching of stale state); use S3 if you need distributed-worker sharing.
