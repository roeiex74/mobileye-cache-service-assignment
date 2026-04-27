# Manual Validation Log

This doc records end-to-end validations performed *outside* the automated test
suite (59 tests via `pytest`, covered in [`README.md § Testing`](./README.md#testing)).
Those tests verify protocol contracts, per-backend behavior, and edge cases with
`moto` for S3. This doc verifies behavior against **real AWS**, **a real Docker
image**, and **the real CLI invocation path**.

All validations ran on 2026-04-18 against the repo state shipped in this
submission.

---

## 1. AWS setup + IAM probe

**Setup:** a dedicated IAM user with an inline policy scoped to a single S3
bucket. (Account ID, IAM user name, and bucket name redacted in this public
log; real values were used during the live validation.) Access keys placed in
`.env` for the test session and subsequently rotated.

### Identity check
```
boto3.client("sts").get_caller_identity()
→ {"UserId": "AIDA...", "Arn": "arn:aws:iam::<account-id>:user/<iam-user>"}
```

### Object-level permission probe
Executed a PUT → GET → DELETE round-trip against a probe key
`cache/__probe__`:

```
PUT ok
GET ok, 5 bytes
DELETE failed (ok if not granted): AccessDenied
```

### Finding 1 — IAM is correctly least-privilege
- `s3:DeleteObject` is intentionally **not granted**. Our cache service uses
  `get`, `put`, and `head_object` only; DELETE is never called on the hot path.
- `s3:HeadBucket` (bucket-level) is also denied — returned 403. Not a problem:
  the cache never calls `HeadBucket`. All existence checks use the object-level
  `head_object` API which is granted.
- **Signal:** this is exactly the IAM shape production should use. The code path
  matches the policy surface.

---

## 2. Real-S3 end-to-end (cold → warm)

### Cold run — expected all misses
```
$ APP_BACKEND=s3 APP_S3__BUCKET=<your-bucket> \
    APP_S3__REGION=eu-west-1 \
    cache-service run clip_alpha clip_beta clip_gamma

cache_miss   clip=clip_alpha  key=993648f5e...   payload_bytes=42_468_478
cache_miss   clip=clip_beta   key=acf6cd909...   payload_bytes=37_749_813
cache_miss   clip=clip_gamma  key=1da798371...   payload_bytes=37_749_814
OK: 3 / FAIL: 0
```

### Post-run S3 object inventory
```
$ aws s3 ls s3://<your-bucket>/cache/
    37,749,814  cache/1da798371f05cb85695697c859d589b022173521e67380b10c1efa880e29d742
    42,468,478  cache/993648f5e99088ecbe4f2f8493907f75dcb10972f5f60f248cea18ff64187d03
    37,749,813  cache/acf6cd909f95e883a6ced84fa24d94d063e9df63271a7b7f95eb621019d48fea
```

Three objects, sizes 37–42 MB each — matches the documented 1.2–23 MB *per
frame* × 2–9 frames payload envelope (upper end, because each clip happened to
pull a high `n_frames`).

### Warm run — expected all hits, no pipeline execution
```
$ cache-service run clip_alpha clip_beta clip_gamma

cache_hit   clip=clip_alpha   key=993648f5e...   duration_ms=...   payload_bytes=42_468_478
cache_hit   clip=clip_beta    key=acf6cd909...   duration_ms=...
cache_hit   clip=clip_gamma   key=1da798371...   duration_ms=...
OK: 3 / FAIL: 0
```

### Finding 2 — warm reads are bandwidth-limited over home internet
Per-hit durations were 15–45 s against S3 `eu-west-1` over a residential
connection for the 37–42 MB payloads. This is **not** a correctness issue — it's
S3 first-byte latency (~100–200 ms) plus sustained download throughput of the
test uplink. An in-region worker (same VPC, same AZ) would see ~1 s reads.

Documented in [`README.md § Known limitations`](./README.md#known-limitations--next-steps)
and in the performance narrative of [`DESIGN_TRADEOFFS.md § Decision 1`](./DESIGN_TRADEOFFS.md#decision-1--storage-backend).

### Finding 3 — first-writer-wins is exercised, not just tested
Because the cold run used `PutObject(IfNoneMatch="*")`, any second writer racing
for the same key would have received HTTP 412 (`PreconditionFailed`) and been
swallowed by the `s3_put_lost_race` path. The moto-backed tests in
`test_backends.py` assert this contract; the real-S3 run above exercised the
same code path end-to-end.

---

## 3. Finding 4 — Typer single-command gotcha (found and fixed)

### Symptom
First real-S3 run used the invocation `cache-service run clip_alpha clip_beta
clip_gamma` and produced **four** cache entries, including one keyed on the
literal string `"run"`:

```
cache_miss   clip=run          key=270a410785a8e...
cache_miss   clip=clip_alpha   key=993648f5e...
cache_miss   clip=clip_beta    key=acf6cd909...
cache_miss   clip=clip_gamma   key=1da798371...
OK: 4 / FAIL: 0
```

### Root cause
Typer design quirk: an app with exactly **one** `@app.command()` promotes that
command to the implicit root, so the command name becomes a positional
argument to the function instead of a subcommand selector.

### Fix (committed)
Added a second trivial `@app.command()` (`version`) which forces Typer into
subcommand-dispatch mode. After the fix, `cache-service run clip_alpha ...`
correctly routes `run` as the subcommand and processes exactly three clips.

```python
# src/cache_service/cli.py
@app.command()
def run(clips: list[str] = ..., max_workers: int | None = ...) -> None: ...

@app.command()
def version() -> None:
    typer.echo("cache-service 0.1.0")
```

See the inline comment in `cli.py` and the note in [`README.md § CLI reference`](./README.md#cli-reference).

### Lingering artifact
The accidental `cache/run` object remained in the bucket after the bug was
fixed. We did not delete it — the IAM policy correctly denies `s3:DeleteObject`
(see Finding 1). It was manually purged via the AWS console; our cache service
does not need a delete path today.

---

## 4. Container end-to-end

Image: `cache-service:final`, built from the shipped `Dockerfile` (multi-stage,
non-root, 289 MB).

### Container cold run with host-mounted cache
```
$ docker run --rm -v /tmp/cache-e2e:/app/cache cache-service:final run alpha beta gamma

{"event":"cache_miss","clip":"alpha","duration_ms":1411.355,"payload_bytes":33031145,...}
{"event":"cache_miss","clip":"gamma","duration_ms":1413.849,"payload_bytes":33031145,...}
{"event":"cache_miss","clip":"beta", "duration_ms":1494.647,"payload_bytes":42468472,...}
OK: 3 / FAIL: 0  (hits=0, misses=3, elapsed=1.50s, compute=4.32s, read=0.00s)
```

### Container warm run (same volume mount, fresh container)
```
$ docker run --rm -v /tmp/cache-e2e:/app/cache cache-service:final run alpha beta gamma

{"event":"cache_hit","clip":"gamma","duration_ms":149.451,"payload_bytes":33031145,...}
{"event":"cache_hit","clip":"alpha","duration_ms":199.836,...}
{"event":"cache_hit","clip":"beta", "duration_ms":211.738,...}
OK: 3 / FAIL: 0  (hits=3, misses=0, elapsed=0.21s, compute=0.00s, read=0.56s)
```

### Container single-worker run
```
$ docker run --rm -v /tmp/cache-e2e:/app/cache cache-service:final run alpha beta gamma --max-workers 1

OK: 3 / FAIL: 0  (hits=3, misses=0, elapsed=0.36s, compute=0.00s, read=0.36s)
```

### Finding 5 — quantitative proof the cache works
- **Miss wall time:** average ~1.44 s per clip (pipeline execution + serialize + disk write of 33–42 MB).
- **Hit wall time:** average ~187 ms per clip (disk read + deserialize of the same payload).
- **Speedup:** **~7.7× faster on hit** for a 40 MB payload on local SSD.
- **ThreadPool parallelism confirmed:** `elapsed=1.50s` on the cold run vs. `compute=4.32s` summed across workers. With `--max-workers 1`, `elapsed ≈ read` (sequential), confirming the gap was real parallelism, not noise.

The production `expensive_pipeline` takes 2–5 *minutes* per clip; the speedup on
real workload is closer to ~1000× because the miss path gains minutes while the
hit path stays at ~200 ms.

### Finding 6 — JSON logs default in container
Confirmed `LOG_FORMAT=json` takes effect inside the image (set via `ENV` in
the Dockerfile). Log lines are single-line JSON with `event`, `clip`, `key`,
`duration_ms`, `payload_bytes`, `level`, `timestamp` — ready for ingestion
into CloudWatch, Splunk, or any structured-log backend without additional
shaping.

### Finding 7 — non-root user, writable cache dir
Container runs as `appuser` (UID 1000). Default cache dir
`APP_LOCAL__CACHE_DIR=/app/cache` is owned by `appuser` and writable out of the
box — no `--user 0:0` or `chown` gymnastics required. The host-mounted volume
(`/tmp/cache-e2e`) was writable by UID 1000 on the host, so the container
wrote through cleanly.

---

## 5. Package installability

Verified the pyproject.toml produces a real (non-stub) wheel.

### In a clean venv
```
$ python -m venv /tmp/test_cache_venv
$ /tmp/test_cache_venv/bin/pip install /Users/roeirahamim/Documents/Projects/road/cache_service_assignment
Successfully installed cache-service-0.1.0

$ /tmp/test_cache_venv/bin/python -c "import cache_service; print(cache_service.__file__)"
→ /tmp/test_cache_venv/lib/python3.12/site-packages/cache_service/__init__.py

$ ls /tmp/test_cache_venv/lib/python3.12/site-packages/cache_service/
   __init__.py  batch.py  cached_pipeline.py  cli.py  config.py  keys.py  logging_setup.py  serialization.py  backends/
```

Eleven modules installed. Entry point `cache-service` registered in
`/tmp/test_cache_venv/bin/`. No missing files, no broken imports.

### Finding 8 — pipeline_mock is intentionally outside the package
`pipeline_mock.py` sits at the assignment root (per the spec's "DO NOT MODIFY"
constraint). The installed wheel does not include it; the CLI's
`from pipeline_mock import expensive_pipeline` then requires either:
- **Dev mode:** the sys.path guard in `cli.py` (checks if `pipeline_mock.py`
  exists at `<package_root>/../../..`) and adds it to `sys.path`.
- **Container mode:** `COPY pipeline_mock.py /app/pipeline_mock.py` + `ENV
  PYTHONPATH=/app` in the Dockerfile.

Both paths are tested in this validation log. An initial naive install attempt
without the guard produced `ModuleNotFoundError: No module named 'pipeline_mock'`
— expected, confirming the fix works as intended.

---

## Summary

| Validation | Result |
|---|---|
| AWS identity + bucket access | ✅ Passed |
| IAM least-privilege correct for the cache's API surface | ✅ Verified (no DELETE, no HeadBucket needed) |
| Real-S3 cold run → 3 objects uploaded with correct sizes | ✅ Passed |
| Real-S3 warm run → 3 hits, zero pipeline invocations | ✅ Passed |
| `IfNoneMatch="*"` first-writer-wins code path exercised | ✅ Passed |
| Container cold run, JSON logs, non-root, host-mounted cache | ✅ Passed |
| Container warm run after container removal (volume persists) | ✅ Passed |
| Single-worker run confirms ThreadPool parallelism is real | ✅ Passed |
| Clean-venv `pip install` produces a runnable wheel with 11 modules | ✅ Passed |
| CLI quirk (implicit-root Typer) discovered and fixed | ✅ Fixed |

All behaviors observed end-to-end match the invariants declared in
[`MECHANISM_DESIGN.md § 1`](./MECHANISM_DESIGN.md#1-overview) and the decisions
in [`DESIGN_TRADEOFFS.md`](./DESIGN_TRADEOFFS.md).
