# RecSysBatch

An overnight, single-machine **batch recommender** built to exercise all three Python
concurrency models on *honest* work — and to make every correctness risk a **loud**
failure instead of a silently-wrong model.

> Rebuild a movie recommender from MovieLens 32M where 🧵 **threads** read shards,
> ⚡ **asyncio** enriches movies over the network, and ⚙ **processes** count
> co-occurrence — at flat, bounded memory, resumable across crashes and Ctrl-C.

This is a **learning project** (the sequel to RSSDispatcher). The dataset volume is
simulated; the *architecture* — partition-by-key, backpressure, exactly-once
checkpointing, graceful shutdown — is what transfers to real systems.

## The pipeline

```
prepare_data.py  ── range-shard ratings.csv on USER boundaries (ADR-0004)
        │
        ▼  one asyncio CONDUCTOR owns the run
  [read shards]      THREAD pool      disk I/O          (Lesson 3)
        │
        ├──────────► [enrich movies]  ASYNCIO + retries  network I/O  (Lessons 5–7)
        │            Semaphore (concurrency) · bounded queue (backpressure) · rate limit
        │            strict-on-resolution; incremental store
        │
        └──────────► [count pairs]    PROCESS pool       CPU-bound    (Lesson 4)
                     per-user cap · partition→merge (lock-free)
                         │
                         ▼  exactly-once merge + atomic (model+ledger) snapshot (Lesson 8)
                     [recommendations]   built only when all movies RESOLVED
```

Ctrl-C drains **asymmetrically** (cancel enrichment, let counters finish, final
snapshot) and exits with a meaningful code (Lesson 9).

## Why each model

| Stage | Work | Model | Why |
|---|---|---|---|
| Read shards | disk I/O | **threads** | local-disk reads have no true stdlib async; threads overlap the wait |
| Enrich movies | network I/O | **asyncio** | thousands of slow round-trips awaited concurrently on one loop |
| Count pairs | CPU-bound | **processes** | co-occurrence counting escapes the GIL across interpreters |
| Merge | reduce | main proc | lock-free **sum** of partials (associative + commutative) |

## Run it

```bash
pip install pandas pyarrow aiohttp psutil          # 3rd-party; concurrency is all stdlib

# 1) one-time: range-shard the dataset on user boundaries
python prepare_data.py data/raw/ml-32m/ratings.csv --out data/shards

# 2) run the assembled batch (subset shown; raise --max-shards for more)
python pipeline.py --shards data/shards --max-shards 4 --threshold 2 --recommend-for 1

# prints: movies resolved, model size, wall time, PEAK MEMORY (flat & bounded), top-5 recs
```

Resume is automatic — re-running skips resolved movies and ledgered shards. Kill it
mid-run (Ctrl-C) and re-run; it re-does almost nothing.

## Design decisions

Each decision is an ADR in [`reference/adr/`](reference/adr/); the one-page overview is
[`reference/architecture.md`](reference/architecture.md); terms in
[`reference/glossary.md`](reference/glossary.md).

| ADR | Decision | Bug it kills |
|---|---|---|
| [0001](reference/adr/0001-asyncio-role-network-enrichment.md) | asyncio earns its place via real network enrichment | contrived async |
| [0002](reference/adr/0002-strict-completeness-incremental-batch.md) | incremental batch + strict-on-resolution → loud abort | shipping a model built on a hole |
| [0003](reference/adr/0003-cooccurrence-bounding-partition-merge.md) | per-user pair cap + partition→merge | O(pairs) memory wall; lock contention |
| [0004](reference/adr/0004-partition-by-user-range-shard.md) | range-shard by userId + monotonicity guard | silent **under**-count |
| [0005](reference/adr/0005-checkpoint-resume-atomic-snapshot.md) | exactly-once via atomic (model+ledger) snapshot | silent **over**-count on resume |
| [0006](reference/adr/0006-graceful-shutdown-asymmetric-drain.md) | asymmetric drain + two-stage Ctrl-C | corrupt checkpoint on Ctrl-C |

## Learn it

The curriculum that builds this, lesson by lesson, is
[`reference/ROADMAP.md`](reference/ROADMAP.md). Lessons live in
[`lessons/`](lessons/); each runnable experiment is in [`experiments/`](experiments/).

## Modules

| File | Role |
|---|---|
| `prepare_data.py` | range-shard ratings.csv on user boundaries (ADR-0004) |
| `recommender.py` | item-item co-occurrence: cap, count, merge, recommend (ADR-0003) |
| `enrich.py` | async enrichment with a Semaphore (ADR-0001) |
| `resilience.py` | retries/backoff, transient-vs-terminal, strict gate, rate limiter (ADR-0002) |
| `checkpoint.py` | exactly-once merge + atomic (model+ledger) snapshot (ADR-0005) |
| `shutdown.py` | two-stage Ctrl-C, asymmetric drain, SIG_IGN workers (ADR-0006) |
| `pipeline.py` | the assembled batch; measures peak memory |

## Invariants

- **Flat, bounded memory** regardless of input size.
- **No silent wrongness** — every correctness risk is a loud failure.
- **Exactly-once aggregation** across crashes and Ctrl-C.
- **All three concurrency models on real work.**
