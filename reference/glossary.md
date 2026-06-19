# RecSysBatch Glossary

The ubiquitous language for this project. Terms are added as decisions land in ADRs.

### Pipeline stages
- **Read stage** — streams large MovieLens CSV shards from disk in bounded chunks
  (never loads a file whole). Disk I/O → handled with **threads**.
- **Enrich stage** — fetches per-movie metadata from a real public API (TMDB/OMDb)
  over the network. Network I/O → handled with **asyncio** (`aiohttp` + semaphore).
  See [ADR-0001](adr/0001-asyncio-role-network-enrichment.md).
- **Transform stage** — parses/filters/feature-builds records. CPU-bound → **processes**
  (`ProcessPoolExecutor`, bridged from the event loop via `run_in_executor`).
- **Aggregate stage** — combines per-partition results into the interaction model via
  **partition-then-merge** (preferred over a shared lock).
- **Write stage** — persists recommendations / model artifacts.

### Concurrency concepts
- **Conductor** — the asyncio event loop coordinating stages: owns the bounded queues,
  the semaphore, backpressure, and dispatches CPU work to the process pool.
- **Backpressure** — when a slow downstream stage (enrich) forces upstream (read) to
  slow down, via a **bounded queue** that blocks producers when full.
- **Bounded concurrency** — a cap (e.g. `asyncio.Semaphore`) on in-flight work, so the
  job never launches unbounded tasks/requests.
- **Partition-then-merge** — split work into independent partitions, aggregate each in
  isolation (no shared state), then merge results — avoids locks entirely.

### Graceful shutdown (see [ADR-0006](adr/0006-graceful-shutdown-asymmetric-drain.md))
- **Asymmetric drain** — at Ctrl-C, *cancel* in-flight enrichment (cheap, resume refetches)
  but *let in-flight count shards finish* (seconds; clean atomic writes), then final snapshot.
- **Two-stage Ctrl-C** — first = graceful drain + checkpoint; second = hard abort now.
- **Workers ignore SIGINT** — pool initializer sets `SIG_IGN` so only the parent handles
  Ctrl-C; workers never die mid-write.
- **Windows signal fallback** — `loop.add_signal_handler` is unsupported on Windows; use
  `signal.signal` / `KeyboardInterrupt` to trip an `asyncio.Event` the conductor awaits.
- **Exit codes** — `0` finished · `130` interrupted-but-resumable · non-zero strict/hard abort.

### Domain
- **Interaction model** — the user→item matrix derived from ratings.
- **Recommender** — deliberately simple item-item co-occurrence ("people who rated X
  also rated Y"). Kept dumb on purpose so the focus stays on concurrency.
- **Movie metadata** — genres/year/popularity/etc. fetched in the enrich stage.

### Batch semantics (see [ADR-0002](adr/0002-strict-completeness-incremental-batch.md))
- **Incremental batch** — a run processes only the *delta* (movies not already resolved),
  not the whole universe each night. The way real overnight batches actually work.
- **Enrichment store** — first-class artifact (`movies_enriched`) that is simultaneously
  the incremental state and the resume checkpoint. Not a "cache."
- **Resolution vs enrichment** — a movie is *resolved* when it reaches a terminal state
  (`enriched-ok` OR `terminal-absent`), not only when successfully enriched.
- **Transient failure** — retriable (429/timeout/5xx/reset); bounded to 5 retries w/ backoff.
- **Terminal-absent** — a permanently unresolvable movie (hard 404 / dead mapping);
  counted as resolved, logged, never retried.
- **Strict completeness** — the recommender refuses to build until *every* movie is
  resolved; `unresolved-after-retries` → abort the batch non-zero, no partial output.

### Checkpoint & resume (see [ADR-0005](adr/0005-checkpoint-resume-atomic-snapshot.md))
- **Exactly-once aggregation** — each shard's counts are merged into the model exactly once
  despite crashes; the hard part because counts are additive (not idempotent).
- **Ledger** — the set of shard-ids already merged into the model; the resume key
  (`all_shards − ledger` = work remaining).
- **Atomic snapshot** — model + ledger written together to a temp file, fsync'd, then
  **atomic-renamed** to publish. A crash never leaves a half-merged model.
- **Checkpoint cadence (K)** — snapshot every K shards (start 32); bounds rework-on-crash
  to ≤ K shards. The frequent-vs-cheap tradeoff; may go time-based if shard sizes vary.
- **Idempotency token** — the shard-id; "is it in the ledger?" guards against re-merging.
- **Two separate checkpoints** — enrichment store (keyed upsert, naturally idempotent) vs.
  co-occurrence model (atomic snapshot + ledger). Different idempotency stories; kept apart.

### Dataset
- **Shard / partition** — one of many files the big `ratings.csv` is split into, to
  mimic "many files" and enable per-partition parallelism. Partitioned **by `userId`**,
  not row offset, so each user is whole within one shard (see [ADR-0004](adr/0004-partition-by-user-range-shard.md)).
- **Range-sharding** — cutting the *already-sorted* ratings file into many shards on
  **user boundaries** (users 1..k, k+1..2k, …). The cheap cousin of a hash shuffle; built
  once as data prep. Guarantees whole users per shard with no cross-shard straddle.
- **Monotonicity guard** — runtime assertion that `userId` is non-decreasing while
  streaming; aborts loud on violation. Turns silent under-counting into a legible crash.
- **Boundary carry-over** — within a shard, the tail rows of a user straddling a `read_csv`
  chunk boundary are carried into the next chunk before the complete user is emitted.
- **Unique movies** — ~87k distinct `movieId`s in MovieLens 32M; the enrich stage's work unit.

### Recommender internals (see [ADR-0003](adr/0003-cooccurrence-bounding-partition-merge.md))
- **Co-occurrence** — count of how often two movies are rated by the same user; O(pairs), not O(ratings).
- **Per-user pair cap (N)** — limit on pairs any one user contributes; tames the quadratic blow-up.
- **Partial count dict** — one worker's local `cooccur` counts over its user partition;
  merged into the global model by element-wise **addition** (lock-free, order-independent).
- **Top-K per movie / threshold T** — standby memory bounds applied at write time if the
  merged sparse matrix is still too big.
