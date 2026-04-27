# Design Trade-offs — Cache Service Assignment

Running log of design decisions and the tradeoffs behind them. Read alongside
[`MECHANISM_DESIGN.md`](./MECHANISM_DESIGN.md), which describes the implemented
mechanism; this doc explains *why* each piece looks the way it does.

---

## TL;DR

Eight numbered decisions + a consolidated limitations section. Every decision
lists the rejected alternatives so the reviewer can see the menu we considered,
not just the final pick.

| # | Decision | Chosen shape |
|---|---|---|
| 1 | Storage backend | `CacheBackend` Protocol with two implementations — `LocalDiskBackend` (default) and `S3Backend` (swappable via `APP_BACKEND=s3`). |
| 2 | Serialization format | `pickle` protocol 5 + 5-byte magic header `RCLP\x01`. No compression. No `Serializer` Protocol yet. |
| 3 | Cache key | `sha256(f"{clip_name}\|{pipeline_version}")` hex digest. Version bump = full cache invalidation. |
| 4a | Local atomicity | Tmp-file in same dir + `os.replace`. Startup sweep for orphan `.tmp.*`. |
| 4b | S3 atomicity | `PutObject(IfNoneMatch="*")` — true first-writer-wins across distributed workers. |
| 5 | Interface shape | `CachedPipeline(pipeline_fn, backend, version)` class with `__call__(clip_name) -> dict`. |
| 6 | Edge-case test coverage | Unicode keys, large payload, empty value, local `OSError`, S3 retry exhaustion — shipped. Other cases documented as deferred. |
| 7 | Observability & timing | Shipped: `duration_ms` + `payload_bytes` on every hit/miss log line; `BatchResult` with `elapsed_s`, `hits`, `misses`, `total_compute_s`, `total_cache_read_s`; CLI summary prints them. |
| 8 | Versioning & invalidation | Version-bump invalidation works; content-hash, TTL, and force-refresh documented as next-increment features. |

Status legend: `DECIDED` = committed and shipped, `PARTIAL` = partly shipped, `CUT` = explicitly rejected, `OPEN` = still discussing.

### Reading order
1. **Context** — what we're wrapping, the payload shape, the pipeline's non-determinism gotcha.
2. **Decisions 1–8** — each contains: chosen shape, rationale, rejected alternatives, production note.
3. **Cut list** — features we chose NOT to ship and why.
4. **Limitations & future enhancements** — the consolidated submission-facing view of what's missing and what would come next, organized by theme.
5. **Production / scale-up considerations** — deep-dive on what a Mobileye-scale deployment adds across every decision axis.

---

## Table of contents

- [Context](#context)
- [Decision 1 — Storage backend](#decision-1--storage-backend)
- [Decision 2 — Serialization format](#decision-2--serialization-format)
- [Decision 3 — Cache key strategy](#decision-3--cache-key-strategy)
- [Decision 4 — Concurrency / atomicity](#decision-4--concurrency--atomicity)
- [Decision 5 — Interface shape](#decision-5--interface-shape)
- [Decision 6 — Edge-case test coverage](#decision-6--edge-case-test-coverage)
- [Decision 7 — Observability & timing](#decision-7--observability--timing)
- [Decision 8 — Versioning & invalidation gaps](#decision-8--versioning--invalidation-gaps)
- [Cut list (explicit non-goals)](#cut-list-explicit-non-goals)
- [Limitations & future enhancements](#limitations--future-enhancements)
- [Production / scale-up considerations](#production--scale-up-considerations)

---

## Context

Wrap `expensive_pipeline(clip_name: str) -> dict` (cannot modify) with a persistent cache.

**Pipeline output per clip:**
- `frame_data`: 2–9 frames, each with `(256, 768, 3) uint8` image + floats
- `metadata`: nested dict with floats + a `(4, 4)` numpy matrix
- **Payload size: ~1.2 MB – ~23 MB per clip** (uncompressed)

**Access pattern:** write-once, read-many. Reads must be "instant" on subsequent calls.

**Pipeline non-determinism (gotcha):** docstring claims deterministic, but implementation uses
unseeded `np.random.default_rng()` and `np.random.randint`. Same `clip_name` → different
output each call. Only `n_frames` is deterministic (derived from `sha256(clip_name)`).
→ Cache semantics must be **first-call-wins per `clip_name`**. Upstream determinism is the
pipeline's responsibility, not the cache's. Document this in README assumptions.

---

## Decision 1 — Storage backend

### Status: DECIDED (2026-04-18) — Ship BOTH: `LocalDiskBackend` default, `S3Backend` swappable via config

### Chosen shape
- `CacheBackend` Protocol with `get(key) -> bytes | None`, `put(key, bytes) -> None`, `has(key) -> bool`
- `LocalDiskBackend` — **default** backend. Runs when cloned with zero AWS setup.
- `S3Backend` — purpose-built ~60-LOC adapter at `src/cache_service/backends/s3.py`. Selected via `APP_BACKEND=s3`.
- One factory function `make_backend(settings) -> CacheBackend`.

### Rationale
- **Demo friction:** reviewer runs the code. Local default = zero AWS deps, zero creds, zero bucket setup. `cache-service run clip_a clip_b clip_c` works on a clean machine.
- **Spec framing:** "retrieved instantly" reads literally. 100–200 ms S3 first-byte is technically fine vs 2–5 min recompute, but the wording skews the reviewer toward expecting ms-range reads. Don't fight the wording.
- **No distributed requirement in spec:** no stated multi-worker sharing or durability SLA. S3-only would be solving a problem the spec didn't pose.
- **Blast radius:** network/creds/region failures during demo are irrelevant to cache correctness — don't introduce them.
- **Target stack is AWS** (per CLAUDE.md): not wiring S3 at all would miss a signal. `S3Client` already exists with retries + `moto[s3]` in test deps, so ~20 min to adapt.
- **Pluggable interface is real, not aspirational:** shipping two working backends with tests > shipping one backend and a stub.

### One-sentence story for the README
> "Default backend is local filesystem for dev speed and demo simplicity. `APP_BACKEND=s3` swaps to S3 for deployment on ECS/Batch where the container filesystem is ephemeral and workers are distributed."

### Rejected alternatives
See options table below — DocDB (3a/3b) disqualified by 16 MiB BSON cap + no GridFS on DocDB; Redis rejected on RAM cost for 10 MB values; Postgres not in stack; Parquet/HDF5 wrong access pattern for point lookup.

### Candidates

| Option | How it works | Key pro | Key con | Verdict |
|---|---|---|---|---|
| **1. Local filesystem** | `pickle.dump` to `/var/cache/<hash>.pkl` | Sub-ms reads, zero infra | Ephemeral on ECS/Fargate; not shared across workers | Good for dev / single EC2 worker |
| **2. S3 (one object per clip)** | PUT/GET `s3://bucket/cache/<hash>.pkl` | Durable (11 nines), unlimited, shared, cheap, IAM-gated | ~100–200 ms first-byte latency per read | Production distributed workers |
| **3a. DocDB inline binary** | `{_id, payload: BinData}` | Single system for metadata + blob | **16 MiB BSON doc cap — 23 MB clip cannot fit** | ❌ DISQUALIFIED |
| **3b. DocDB + GridFS** | Chunks blob across collections | Handles large blobs on MongoDB | **GridFS is NOT supported on DocumentDB** (AWS explicitly recommends S3 instead) | ❌ DISQUALIFIED |
| **4. Redis / ElastiCache** | `SET clip:<hash> <bytes>`, 512 MB value cap | Sub-ms reads, TTL built in | RAM cost: 1000 clips × 10 MB = 10 GB node; >1 MB values block single-threaded event loop | Small working set + latency SLA only |
| **5. Hybrid: local FS (L1) + S3 (L2)** | Read-through: check disk → S3 → compute | Warm ≈ ms, cold ≈ 200 ms, durable, shared | More code (two-tier invalidation, fill races, same-clip lock) | Production answer at our scale |
| **6. Postgres BYTEA** | `CREATE TABLE cache (hash PK, payload BYTEA)` | ACID + transactional | Not in our stack; bloats WAL/backups | Skip — no existing Postgres |
| **7. Parquet / HDF5 dataset** | Append per-clip rows to columnar dataset | Great for analytics / training | **Wrong access pattern** — point-lookup by key is slow without an index layer | Skip — access pattern mismatch |

### Key interview signal
Whichever we pick, the points come from **explicitly eliminating DocDB/GridFS** with citations:
- [DocumentDB 16 MiB doc cap](https://docs.aws.amazon.com/documentdb/latest/developerguide/limits.html)
- [AWS blog: Migrate from GridFS to S3 + DocDB](https://aws.amazon.com/blogs/database/migrate-an-application-from-using-gridfs-to-using-amazon-s3-and-amazon-documentdb-with-mongodb-compatibility/)

### Shortcut table

| If we care most about... | Pick |
|---|---|
| Zero infra, dev speed | Local FS |
| Durability + scale + cheap | S3 |
| Hot-path sub-ms | Redis |
| Prod SLA + distributed + durable | Hybrid (FS + S3) |
| Later analytical scans over all clips | Parquet/HDF5 on S3 |

### What was actually built
Purpose-built `S3Backend` (~60 LOC, `src/cache_service/backends/s3.py`) using boto3
directly. Uses `PutObject(IfNoneMatch="*")` for first-writer-wins (Decision 4b),
`NoSuchKey` for miss detection, `tenacity` for transient-error retries, and
`moto[s3]` in tests. Both backends ship behind a single `make_backend(settings)`
factory. Verified end-to-end against a real S3 bucket on 2026-04-18.

---

## Decision 2 — Serialization format

### Status: DECIDED (2026-04-18) — `pickle` protocol 5

### Chosen shape
- `pickle.dumps(obj, protocol=5)` on write, `pickle.loads(bytes)` on read.
- Stdlib only, no extra deps.
- Returns/consumes `bytes` → plugs into both `LocalDiskBackend` and `S3Backend` unchanged.

### Rationale
- **Speed:** fastest option for this payload shape. PEP 574 protocol-5 gives zero-copy out-of-band buffers for numpy, ~hundreds of MB/s for raw serialization.
- **Simplicity of implementation:** stdlib, zero deps, two function calls. No flatten/unflatten glue (unlike `np.savez`), no schema authoring (unlike Parquet/Arrow), no heavy dep (unlike HDF5).
- **Handles the nested dict shape natively:** preserves dtype, shape, nested structure exactly. A `uint8 (256, 768, 3)` image comes back bit-identical. A `(4, 4) float64` rotation matrix comes back bit-identical. No type coercion, no schema mismatch.

### Why the standard pickle concerns don't bite us
- **Arbitrary code execution on load** is only a risk if an attacker controls the bytes. Our cache is a **closed trust domain**: we write the bytes, we read them, the key is derived from `sha256(clip_name)`, no external ingress. Document this in README — don't hand-wave it.

### Rejected alternatives
- `joblib` — near-parity with pickle-5 post-PEP-574 for pure numpy; only real edge is `mmap_mode="r"` on load, which we don't need. Extra dep with no speed win.
- `np.savez_compressed` — forces us to flatten the nested dict by hand; coerces scalars/strings silently. Bug surface not worth the "no-pickle" optics.
- HDF5 — heavy dep, file-based API is awkward for our bytes-in/bytes-out backend Protocol.
- msgpack + msgpack-numpy — `msgpack-numpy` is inactive (no release in 12+ months). Risk for a reviewer-facing project.
- Parquet/Arrow — columnar, wrong access pattern for per-clip point lookup.
- Custom JSON + `.npy` zip — ~40 lines of hand-rolled glue we'd have to test. Signal-to-effort poor.

### Compression
**Skipped.** The payload is dominated by uint8 RGB image arrays. The mock data is
`np.random.randint` (near-random, entropy ~8 bits/byte) — gzip saves <1% at CPU cost.
Real dashcam frames compress ~5–15% at byte level — still not worth it. If payload
size ever matters, the right move is a proper image codec (JPEG/WebP) on the `image`
field BEFORE serialization — 10–20× gain — not generic byte compression.

### Sub-decision 2a — Serializer Protocol vs. hardcode pickle

**Chosen for this assignment: hardcode `pickle.dumps` / `pickle.loads` inline in the `CachedPipeline`.**
- One format shipped, one format used. A Protocol with a single implementation is cargo-culted symmetry that adds a file and a concept without carrying weight today.
- If a reviewer asks "what if you wanted npz?" the honest answer is: "15-line refactor to extract a `Serializer` Protocol." That answer is stronger than shipping the Protocol speculatively.

**Note for a production / maintainable robust pipeline:** a `Serializer` Protocol
(symmetric with `CacheBackend`) is the better long-term shape. It lets the team swap
formats per deployment (e.g., `npz` for cross-language consumers, `pickle` for Python-only
services, a future Arrow format for analytical readers) without touching the storage
layer. The 15 lines of indirection pay back the moment a second format is needed, and
enable per-format testing in isolation. Ship the Protocol when a second format is on
the roadmap — not before.

### Sub-decision 2b — Integrity guard on serialized bytes

**Chosen for this assignment: 5-byte magic header + version prefix only.**
- Write: `b"RCLP\x01" + pickle.dumps(obj, protocol=5)`
- Read: check first 5 bytes, reject mismatch with a clear error; strip and `pickle.loads` the rest.
- Catches truncation, wrong-format-on-read, and accidental mixing of cache files with other pickle files on disk. Costs ~5 lines.
- Does NOT pretend to be a security boundary — it's a format-sentinel, not a tamper-guard.

**Note for a production / maintainable robust pipeline:** an HMAC guard
(`hmac.new(local_key, payload, sha256).digest()` prepended, verified on read with
`hmac.compare_digest`) is the better long-term shape. It defends against:
- Byte-level corruption on storage media that escaped lower-layer integrity checks
- Tampering in scenarios where the cache crosses a weaker trust boundary (e.g., a
  shared bucket used by multiple services, a cache migrated across accounts)
- Accidental replay of stale cache entries after a pipeline version change, if the
  HMAC key is rotated with the pipeline version
Costs ~10 lines + key management (env var, KMS, or AWS Secrets Manager). Ship it when
the cache leaves the single-service trust domain or when the consequences of serving
corrupted results are material (e.g., downstream training jobs).

---

## Decision 3 — Cache key strategy

### Status: DECIDED (2026-04-18) — `sha256(f"{clip_name}|{pipeline_version}")` (hex digest)

### Rationale
- `clip_name` alone is sufficient for identity — it's the only input to the pipeline.
- `pipeline_version` (injected via config) lets us invalidate the whole cache on a
  pipeline change without deleting files — old keys are simply no longer looked up.
- `sha256` gives a fixed-length, filesystem-safe hex digest. Avoids issues with
  `clip_name` values that contain slashes, spaces, or other path-unsafe characters.
- Content-hashing the *output* defeats the purpose of the cache (you'd have to compute
  the output first). Hashing *inputs* beyond `clip_name` is unnecessary — there are none.

Chose not to belabor this — it's a low-risk choice with an obvious shape.

---

## Decision 4 — Concurrency / atomicity

### Status: DECIDED (2026-04-18) — tmp+replace on local, `IfNoneMatch="*"` on S3

---

### 4a — LocalDiskBackend: tmp-file + `os.replace` (DECIDED 2026-04-18)

**Mechanics:**
1. Serialize bytes.
2. Write to `{target_path}.tmp.{pid}` in the **same directory** as the target.
3. `os.replace(tmp_path, target_path)` — atomic on POSIX/Windows.
4. Readers always see either the old file or the new file, never a partial one.

**Why it's sufficient:**
- POSIX `rename(2)` is atomic when source and target are on the same filesystem. ext4,
  xfs, apfs all honor this. Windows `MoveFileExW` (what `os.replace` calls) is also atomic.
- A process killed mid-write leaves an orphan `.tmp.{pid}` — garbage, **not** corruption.
  Readers continue to see the previous good file (or no file, which is a cache miss).
- Two workers racing on the same key: both `os.replace` calls are individually atomic;
  second wins. Both produced valid serializations → reader gets a valid file either way.
  Matches our first-call-wins semantic from Decision 1.

**Caveats to bake into the code:**
1. **Tmp file MUST live in the same directory as the target** (not `/tmp`, not a separate
   volume). Cross-filesystem rename falls back to copy+unlink and loses atomicity.
   Enforce this by constructing the tmp path as `target_path.with_suffix(f".tmp.{pid}")`
   or equivalent.
2. **NFS:** atomicity holds on same NFS mount, but client caches can let readers briefly
   see stale state. Document in README: "cache directory must be on a local filesystem,
   not NFS." If someone ignores this, they get stale reads, not corruption.
3. **Orphan `.tmp.*` files accumulate** across crashes. Not a correctness issue — they
   will never be served as cache hits (different filename) — but they waste disk.

**Orphan cleanup — planned:**
- **Startup sweep:** on `LocalDiskBackend.__init__`, scan the cache directory for
  `*.tmp.*` files older than N hours (e.g., 1 hour) and delete them. ~5 LOC, zero deps.
  Safe because a live writer holds the tmp file for seconds, not hours.
- **Cron-based background cleaner (stretch goal):** if time permits, a separate
  `cleanup_orphans` CLI command + a systemd timer / k8s CronJob / ECS scheduled task
  example in the README. Keeps cleanup out of the request path for large caches.

---

### 4b — S3Backend: `PutObject(IfNoneMatch="*")` (DECIDED 2026-04-18)

**Mechanics:**
1. Serialize bytes.
2. `boto3_s3.put_object(Bucket=..., Key=..., Body=..., IfNoneMatch="*")`.
3. On success → first writer, object stored.
4. On `ClientError` with code `PreconditionFailed` (HTTP 412) → another writer won
   the race; swallow the error and fall through to a read of the winner's object.
5. All other errors propagate (real failures, not races).

**Why it's sufficient:**
- S3 object PUT is atomically visible — readers never see a partial object, even
  without conditional writes. So partial-read safety is already free.
- `IfNoneMatch="*"` adds **true first-writer-wins semantic across distributed workers**
  with no external lock service. The race winner is determined by S3, not by
  wall-clock order of worker starts.
- GA'd August 2024, native to boto3, requires zero new IAM permissions beyond
  `s3:PutObject`. Enforcement is server-side, not client-side.
- Consistent with the first-call-wins semantic we committed to in Decision 1.

**Why we chose this over plain race (Option 1):**
- **Cost:** ~5 lines of code — a single `ExtraArgs`/`IfNoneMatch` parameter plus a
  `try/except ClientError` block that inspects `e.response["Error"]["Code"]`.
- **Signal:** demonstrates awareness of S3 conditional writes as a coordination
  primitive — relevant in any interview context where distributed systems literacy
  matters. Explicitly chose not to leave this signal unclaimed.
- **Correctness gain:** two workers computing the same clip in parallel produce
  (potentially) different bytes (given the mock's non-determinism). Plain race means
  last-PUT-wins — whichever worker happens to finish uploading last. `IfNoneMatch`
  locks in whichever worker's PUT reaches S3 first, regardless of compute duration.
  Both are acceptable per our semantic, but first-writer-wins is the more predictable
  shape and it's what the reviewer will expect.

**What it does NOT solve:**
- Duplicate **compute** still happens — both workers run `expensive_pipeline` fully
  before either tries to PUT. `IfNoneMatch` coordinates the **store**, not the compute.
  This is acceptable for our workload (compute is 2–5 min in prod but rare same-clip
  concurrency). Real compute-dedup needs Option 7 (Redis/DDB distributed lock), which
  we've documented in the scale-up section as the next step.

**Sources:**
- [AWS: Amazon S3 now supports conditional writes (Aug 2024)](https://aws.amazon.com/about-aws/whats-new/2024/08/amazon-s3-conditional-writes/)
- [AWS: PutObject API reference — IfNoneMatch parameter](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html)

---

## Decision 5 — Interface shape

### Status: DECIDED (2026-04-18) — Wrapper class `CachedPipeline`

### Chosen shape
```python
class CachedPipeline:
    def __init__(
        self,
        pipeline_fn: Callable[[str], dict],
        backend: CacheBackend,
        version: str,
    ) -> None: ...

    def __call__(self, clip_name: str) -> dict: ...
```

- Fixed dependencies (`pipeline_fn`, `backend`, `version`) captured at construction time.
- `__call__(clip_name)` exposes a `Callable[[str], dict]` — drops straight into
  `ThreadPoolExecutor.map` for batch processing.

### Constraints that shaped this
- `pipeline_mock.py` cannot be modified → **decorator over `expensive_pipeline` is out**.
- Dependencies (`backend`, `version`) are fixed for the lifetime of a batch, not per-clip.
- Batch entrypoint wants a `Callable[[str], dict]` to `.map` over — a class `__call__`
  is the Pythonic way to express that.

### Rejected alternatives
- **Closure factory** (`make_cached_pipeline(fn, backend, version) -> Callable`) —
  equivalent to the class in behavior but less discoverable for a reviewer.
- **Module-level function with DI** (`cached_call(fn, backend, version, clip_name)`) —
  gives pure-function ergonomics (no `self`, no hidden state, easier isolated tests)
  but forces every call site to re-pass `(fn, backend, version)` or use `functools.partial`
  — which just reinvents the class with more ceremony. Wins when dependencies genuinely
  vary per call (ours don't). Signature grows with every new dependency (logger, metrics).

### Production note
A purer functional-core design would use the DI function + explicit composition; some
teams enforce this pattern. Revisit with a backend developer if the codebase adopts a
functional-core / imperative-shell convention.

---

## Cut list (explicit non-goals)

These will NOT ship, documented so the reviewer sees we considered them:

- **TTL / expiry** — write-once read-many, no staleness signal in spec
- **LRU eviction** — disk/S3 is cheap relative to recompute cost (2–5 min)
- **Metrics class** — structlog hit/miss log lines cover the interview signal
- **Async I/O** — ThreadPool is sufficient for I/O-bound batch
- **Stampede lock** — per-clip concurrency is rare; first-call-wins is acceptable
- **Compression** — decided in Decision 2 (skip; image codec is the real answer if size matters)

---

## Decision 6 — Edge-case test coverage

### Status: PARTIAL (2026-04-18) — shipped easy wins, deferred the rest

### Shipped
- **Unicode / path-unsafe clip names** (`test_cached_pipeline.py::test_unicode_and_path_unsafe_clip_names_roundtrip`) — slashes, spaces, Cyrillic, emoji, `../` traversal attempts. SHA-256 keying neutralizes all of them.
- **Large-payload roundtrip on both backends** (`test_backends.py::TestBackendEdgeCases::test_large_payload_roundtrip`) — 8 MiB, representative of the 1.2–23 MB range documented at the top of this doc. Validates the stated upper bound of the mechanism.
- **Empty-value roundtrip** (`test_backends.py::TestBackendEdgeCases::test_empty_value_roundtrip`) — zero-byte `put` must come back as an empty value, not a miss. Locks down the `bytes | None` contract.
- **`OSError` on local `put` propagates** (`test_backends.py::TestLocalDiskBackendEdgeCases::test_os_error_during_put_propagates`) — disk full / permission errors surface instead of being swallowed, and no tmp file is left behind.
- **S3 retry exhaustion surfaces `ClientError`** (`test_backends.py::TestS3BackendEdgeCases::test_retries_exhausted_surfaces_error`) — persistent 5xx causes tenacity to give up and raise, not retry forever.

### Deferred (document only)
| Edge case | Why not shipped | How to add |
|---|---|---|
| `CacheFormatError` on hit falls through to recompute | Requires a production change to `CachedPipeline.__call__` (currently crashes); out of 10-min scope | ~3 LOC try/except in `cached_pipeline.py`, plus a test that plants bad magic bytes into the backend and asserts the pipeline is re-invoked |
| Pipeline returns non-dict (`None`, `list`, primitive) | No guard today; `pickle` accepts anything. Low-signal for a 3-hour scope | Type-check in `CachedPipeline.__call__` or at the `serialize` boundary |
| In-process TOCTOU race (two threads miss → both compute → both put) on local backend | Documented as acceptable in Decision 4a (last-writer-wins, both valid), but not asserted in tests | Barrier-based test with two threads entering `__call__` simultaneously |
| `KeyboardInterrupt` / `SIGTERM` mid-batch | Hard to test reliably in CI; production concern is orphan tmp files (already swept on startup) | Manual test; document ThreadPool shutdown semantics in README |
| Backend-unavailable end-to-end (S3 down for the whole batch) | Per-item isolation already covers it; batch returns all failures | Integration test that replaces `put`/`get` with always-raise and asserts `BatchResult.failures` is populated |

### Why this split
Each shipped test is 5–15 LOC, exercises a real correctness boundary (keying, I/O failure modes, size bounds), and runs in <1s. Each deferred item either needs production code changes or a test harness we can't build in minutes. The reviewer gets the signal ("we thought about these") without the half-finished implementation cost.

---

## Decision 7 — Observability & timing

### Status: DECIDED (2026-04-18) — shipped the cheap high-signal increment

### Gap this closed
Earlier, `CachedPipeline` logged `cache_hit` / `cache_miss` with clip+key only — no
durations, no payload sizes, no aggregate counts. A batch printed `OK: N / FAIL: M`
and nothing else. Consequence: **no quantitative evidence in the output** that the
warm path was actually faster than the cold path — only the structural fact that
the pipeline wasn't re-invoked.

### What shipped (~60 LOC across 4 files)
1. Both branches of `CachedPipeline.__call__` wrapped with `time.perf_counter()`.
   Hit/miss log lines now carry `duration_ms` and `payload_bytes` per call.
2. `CachedPipeline` maintains thread-safe aggregate counters (hits, misses,
   `total_compute_s`, `total_cache_read_s`) under a `threading.Lock`. Exposed
   via an immutable `stats()` snapshot method.
3. `BatchResult` extended with `elapsed_s`, `hits`, `misses`, `total_compute_s`,
   `total_cache_read_s`. `run_batch` reads `cached_pipeline.stats()` at the end
   and populates them.
4. CLI summary prints the full tuple:
   ```
   OK: 3 / FAIL: 0  (hits=3, misses=0, elapsed=0.12s, compute=0.00s, read=0.08s)
   ```
5. Regression test `test_stats_track_hits_misses_and_hit_is_faster_than_miss`
   uses a 50 ms-sleep mock pipeline so the hit-path-faster-than-miss assertion
   is deterministic, not timing-noise dependent.

### What scales beyond that
Prometheus counters (hits/misses/errors), payload-size histograms, OpenTelemetry
spans across `pipeline → serialize → backend → storage`, and a hit-rate SLO alarm
all live in the "Production / scale-up considerations → Observability" section
below. The increment shipped here is the right shape for a single-service demo;
the rest pays off when the cache is shared and on-call starts asking "why is my
batch slow?".

---

## Decision 8 — Versioning & invalidation gaps

### Status: PARTIAL (2026-04-18) — version-bump works, data-drift and debugging paths deferred

### What already works
- **Pipeline-version invalidation** (`keys.py` includes `pipeline_version` in the digest) — bumping `APP_PIPELINE_VERSION` makes every previous entry unreachable without a delete sweep. Old files remain on disk until a separate lifecycle policy expires them.
- **Serializer-format drift** is caught by the magic header (`serialization.py`) — a wrong format raises `CacheFormatError` on read.

### What is NOT handled today

| Case | Handled? | Simple mitigation (deferred) |
|---|---|---|
| Upstream clip inputs changed silently (re-annotated frames, re-uploaded dashcam data) | **No** — SHA-256 is over `clip_name`, not content | Composite key `sha256(clip_name \| pipeline_version \| input_content_hash)` — requires access to raw clip bytes, documented in scale-up |
| Cache entry too old (staleness window) | **No** | Add `APP_CACHE_MAX_AGE_DAYS`; on hit, check `mtime` (local) or `LastModified` (S3); if older than the threshold, treat as miss |
| Ops-initiated forced recompute for debugging | **No** | Add `--force-refresh` CLI flag that skips `backend.get` and always computes + overwrites |
| Known-poisoned pipeline versions (blacklist) | **No** | External state required (DynamoDB/config file listing poisoned versions); defer to scale-up |
| Corrupt-on-read recovery (`CacheFormatError` in the hit path) | **No** — current behavior is to crash | Try/except in `CachedPipeline.__call__` that logs + falls through to recompute (same ~3 LOC called out in Decision 6) |

### Smallest robust increment (~50 LOC + 3 tests, ~25 min — next session)
1. Fall-through on `CacheFormatError` → `cache_corrupt_recompute` log line + treat as miss.
2. `APP_CACHE_MAX_AGE_DAYS` env var; default unset (off). `LocalDiskBackend.get` checks `mtime`; `S3Backend.get` checks `LastModified`. When stale, return `None` (miss).
3. `--force-refresh / -f` flag in `cli.py` that constructs the `CachedPipeline` with a `force=True` mode (or wraps it with a bypass).

Content-hash keys, HMAC + KMS, and poison-version blacklists stay in the scale-up section — each is a feature, not a patch.

---

## Limitations & future enhancements

A curated, submission-facing view of what the code does NOT do today, and what we
would add next. The deeper "Production / scale-up considerations" section that
follows breaks each item down by decision axis. Read this one first if you want the
punch list; read the next one if you want the full menu.

### Known limitations (what is NOT shipped)

| # | Limitation | Why it is acceptable today | Cost of fixing |
|---|---|---|---|
| 1 | **Duplicate compute on concurrent same-key requests.** Both workers run the full pipeline; only the *store* is coordinated (first-writer-wins). | Same-clip concurrency is rare in this workload. Compute is cheap for the mock; for the real pipeline (2–5 min) a dedup primitive matters more. | Add Redis `SETNX` or DynamoDB conditional-put distributed lock (~40 LOC + infra). |
| 2 | **`CacheFormatError` on read crashes** instead of falling through to a recompute. | The magic-header check only fires on corruption or format drift — both rare in a closed trust domain. | ~3 LOC try/except in `CachedPipeline.__call__`, plus one test (documented in Decision 6). |
| 3 | **No TTL / staleness window.** A cached entry from 6 months ago is still served. | Pipeline-version bumps are the declared invalidation signal; spec has no staleness requirement. | `APP_CACHE_MAX_AGE_DAYS` env var + `mtime` / `LastModified` check in backends (~15 LOC). |
| 4 | **No force-refresh CLI flag** for ops-initiated recomputation. | Not needed for the demo; version bump is the workaround. | Add `--force-refresh / -f` to `cli.py run`; passes `bypass=True` into `CachedPipeline` (~10 LOC). |
| 5 | **No content-addressed input hashing.** Cache key is `sha256(clip_name\|pipeline_version)` — if the clip's raw bytes change silently, the cache still returns the old result. | The spec only promises `clip_name` as input. Real dashcam workflows would include `input_content_hash` in the key. | Composite key `sha256(clip_name\|version\|input_hash)` — requires pipeline-side cooperation to expose the raw-input digest. |
| 6 | **No purge / DELETE API.** The `CacheBackend` Protocol has `get/put/has` only. | S3 lifecycle rules and local `rm` are the operational paths today; GDPR right-to-delete isn't in scope. | Add `delete(key)` to the Protocol + both backends; wire a `purge` CLI command. |
| 7 | **No Prometheus / CloudWatch metrics.** Only structlog event lines. | Hit/miss/duration is visible in logs today. Metrics matter when the cache is multi-tenant and on-call asks "why is my batch slow?". | Wire `prometheus_client` Counter/Histogram in `CachedPipeline` + an HTTP scrape endpoint. |
| 8 | **No `Serializer` Protocol.** `pickle.dumps` / `loads` are inlined. | Only one format is shipped — the Protocol would be a one-implementation abstraction. | ~15-line refactor once a second format (npz, Arrow) is on the roadmap. |
| 9 | **No image codec on the `image` field.** Pickle stores the raw `(256, 768, 3) uint8` array. | Mock data is near-random (incompressible). Real dashcam frames compress 10–20× with JPEG/WebP — order-of-magnitude gain when it matters. | Encode `image` to JPEG bytes *before* serialization; decode on read. ~20 LOC + a test. |
| 10 | **No HMAC integrity guard.** Magic header catches format drift but not tampering. | Closed trust domain — we write, we read, path-derived key. HMAC pays off when the cache crosses service boundaries. | ~10 LOC + key management (env var or AWS Secrets Manager). |
| 11 | **Cache directory is assumed to be on a local filesystem.** Atomic `os.replace` breaks on NFS (client-side stale caches). | Documented in README; S3 backend is the answer for distributed workers. | If someone must run on NFS, the right move is to switch backend rather than fight `rename(2)` semantics. |
| 12 | **Startup orphan sweep is synchronous.** `glob("*.tmp.*")` blocks `__init__` for N entries. | Fine up to ~tens of thousands of entries; noticeable past a million. | Move to a cron-based background cleaner (k8s CronJob / ECS scheduled task). |

### Future enhancements (what we would add next)

Ordered roughly by value-to-effort for a Mobileye-shaped production deployment.

1. **Fall-through on corrupt cache** — treat `CacheFormatError` as a miss, log `cache_corrupt_recompute`. Smallest robustness win; 3 LOC.
2. **`APP_CACHE_MAX_AGE_DAYS`** + backend-level staleness check. Enables time-based invalidation without a purge step.
3. **`--force-refresh` CLI flag** — lets ops bypass the cache to debug a suspected bad entry without bumping the pipeline version.
4. **Prometheus metrics + `/metrics` endpoint** — hit rate, p95 read latency, payload-size histogram, backend error rate. Feeds into alerting and SLOs.
5. **`Serializer` Protocol** — extract the pickle inline into a Protocol with one implementation today, room for npz / Arrow IPC tomorrow. 15 LOC refactor; enables per-format testing in isolation.
6. **Distributed compute-dedup lock** — Redis `SETNX` or DynamoDB conditional put. Only matters when same-clip concurrency is common AND recompute is expensive.
7. **Image codec on `image` field** — JPEG/WebP before pickling. 10–20× payload-size reduction on real data with zero schema change.
8. **HMAC integrity guard + KMS key rotation** — the next layer beyond the magic header once the cache crosses trust boundaries.
9. **Purge CLI / `delete` on the Protocol** — needed for compliance (GDPR, legal hold) and for cleanup after a poisoned-pipeline incident.
10. **Content-addressed input hashing** — correctness guarantee against silent upstream drift. Requires pipeline cooperation.
11. **Tiered cache (L1 in-process → L2 local SSD → L3 S3 → L4 Glacier)** — the serving-latency + durability + cost shape at Mobileye scale. Read-through on miss, async write-back on put.
12. **Cross-region replication + per-region read preference** — DR and serving-latency win when the cache is shared across regions.

Each enhancement is *additive* to the current shape — no rewrite required. The
`CacheBackend` Protocol, the ThreadPool batch model, the env-driven config, and
the `CachedPipeline` wrapper class all stay intact as these land.

---

## Production / Scale-up Considerations

The decisions above are scoped to a 3-hour assignment with a deterministic mock, a
handful of workers, and tens-to-hundreds of clips. Here's what changes — per decision
— when the workload scales to a real Mobileye-shaped production system.

### When the assumptions change
- **Cache size:** 10k–10M+ clips, TBs of payload
- **Access pattern:** concurrent reads from training jobs, analytics, online serving
- **Latency SLA:** sub-10 ms p50 reads for serving; seconds-tolerable for batch
- **Deployment:** multi-region, multi-account, shared with adjacent services
- **Pipeline churn:** output schema evolves; multiple pipeline versions coexist
- **Cost:** storage + egress starts mattering; lifecycle tiering pays off

### Storage — complex-case options (extends Decision 1)
- **Tiered cache (L1 memory → L2 local SSD → L3 S3 → L4 Glacier)** — each layer owns
  a different latency/cost point. L1 for hot-set in-process, L2 per-node SSD, L3
  durable shared, L4 archival for cold historical data. Read-through on miss, async
  write-back on put.
- **S3 Intelligent-Tiering or lifecycle rules** — auto-move objects unaccessed for 30/90/180
  days to Infrequent-Access / Glacier. Cuts storage cost ~40–70% with near-zero code.
- **S3 + DynamoDB index** — S3 holds blobs, DynamoDB holds metadata + existence index
  (sub-10 ms `has(key)` lookups without a HEAD to S3). Pays off above ~100k keys.
- **ElastiCache Redis for hot set** — in front of S3. Serving-latency path only; batch
  path still hits S3 directly. RAM budgeted to the working set, not the whole cache.
- **Per-region replication** — cross-region S3 replication for DR and locality. Each
  region reads its local replica; writes fan out asynchronously.
- **Separate buckets per pipeline version** — simpler lifecycle and access-control
  boundaries than path-prefix tenancy inside one bucket.

### Serialization — complex-case options (extends Decision 2)
- **`Serializer` Protocol with multiple implementations** — pickle for Python-only
  services, Arrow IPC for cross-language consumers, npz for ML trainers that want
  numpy-native, JSON+externalized blobs for analytics. Config-selected per deployment.
- **Image codec on the `image` field BEFORE serialization** — JPEG/WebP/AVIF gives
  10–20× size reduction on real dashcam frames. Decoupled from the container format.
- **Schema evolution** — versioned serializer tag in the header byte; reader dispatches
  to the right loader per version. Lets you migrate formats without a big-bang rewrite.
- **HMAC + KMS-rotated key** — integrity guard that scales with trust-boundary erosion.
  Key in AWS Secrets Manager, rotated per pipeline version.
- **Zstandard with a trained dictionary** — if image data has repeatable byte-level
  structure (e.g., after consistent JPEG encoding), a zstd dict gives another 10–30%.
  Only worth it past TB scale.

### Key strategy — complex-case options (extends Decision 3)
- **Composite keys:** `sha256(clip_name | pipeline_version | feature_flags | model_id)`
  — one cache serves multiple pipeline configurations without collision.
- **Content-addressed input hashing** — if inputs become richer than `clip_name`
  (e.g., a config blob, a frame range, a model weights hash), hash all of it. Gives
  correctness guarantees across reruns.
- **Secondary-index keys** — keep a separate DynamoDB/DocDB index from
  `(pipeline_version, date) → list[cache_key]` to support bulk invalidation and
  queries like "re-run all clips processed with pipeline v3.1".

### Concurrency — complex-case options (extends Decision 4)
- **Request coalescing / singleflight** — in-process dedup so N concurrent requests
  for the same key trigger one compute; the rest wait on the shared future. Eliminates
  dogpile on popular keys.
- **Distributed lock** (Redis `SETNX` + TTL, DynamoDB conditional put) — same-key
  compute coordination across workers. Required when recompute cost is high AND
  concurrency on the same key is common.
- **Write-ahead sentinel + heartbeat** — "compute in progress" marker with a lease.
  Dead worker's lease expires; another worker takes over. Prevents both orphaned
  locks and duplicate work.
- **Exactly-once store** via S3 conditional writes (`If-None-Match: *`) — newly
  available in S3; first writer wins, losers fail loudly instead of racing.

### Observability — complex-case options (extends the Cut list)
- **Prometheus / CloudWatch metrics:** hit rate, miss rate, p50/p95/p99 read latency,
  serialization latency, payload size histogram, backend error rate. The four golden
  signals for cache health.
- **OpenTelemetry traces** across `pipeline → serialize → backend → storage`. Lets
  you identify which layer owns a latency regression.
- **Structured event log** for cache lifecycle (put, get-hit, get-miss, evict,
  corruption-rejected) with `clip_id`, `pipeline_version`, `backend`, `size_bytes`.
  Feeds into Athena/Splunk for postmortems.
- **Cache hit-rate SLO** — alert when hit rate drops below threshold (signals either
  a new workload shift or a broken cache key).

### Lifecycle & governance — complex-case options (new concern)
- **Cache invalidation by version tag:** bumping `pipeline_version` makes all old
  keys unreachable without a delete — S3 lifecycle expires them over time.
- **Explicit purge path:** admin CLI / API that deletes by version prefix for
  compliance (GDPR right-to-delete, legal hold release).
- **Cost budgets per bucket / per pipeline version** — CloudWatch billing alarms
  tied to the tag namespace so a runaway cache writes don't burn through budget.
- **At-rest encryption:** SSE-KMS with per-team keys; bucket policy denies
  unencrypted puts.

### Multi-tenancy — complex-case options (new concern)
- **Namespace prefix per tenant/team** — `s3://cache/<team>/<pipeline>/<hash>`.
  IAM bucket policies enforce isolation at the prefix level.
- **Per-tenant quotas** — S3 Storage Lens + lifecycle rules enforce caps.
- **Shared vs. dedicated caches** — shared cache amortizes infra cost but exposes
  cross-tenant cache poisoning surface. Dedicated is simpler to reason about.

### Failure modes to plan for (complex-case)
- **Partial S3 outage:** fall back to local-only, log degraded mode, retry async
  replication when S3 recovers.
- **Corruption on read:** HMAC mismatch → evict, log, recompute, alert if rate > threshold.
- **Schema drift:** version tag in serializer prefix; loader dispatches or rejects.
- **Key collisions:** SHA-256 collision is astronomically unlikely, but document the
  blast radius (one clip serves wrong data until invalidated).
- **Poison cache:** bad upstream produces garbage that gets cached → need a trusted
  purge path and a "suspect window" re-compute tool.
