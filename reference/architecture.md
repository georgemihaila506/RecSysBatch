# RecSysBatch — Architecture Overview

The design that came out of the June 2026 grilling. One picture, then how the six ADRs
fit it. Read the [glossary](glossary.md) for terms; read [`adr/`](adr/) for the *why* of
each decision and the alternatives rejected.

## One-line thesis

A single-machine, **incremental, run-to-completion** batch that rebuilds a movie
recommender from MovieLens — engineered so all three Python concurrency models do
**honest** work: **threads** read shards, **asyncio** enriches over the network, **processes**
count co-occurrence, and a lock-free **partition→merge** aggregates the result.

## The pipeline

```
  prepare_data.py  (one-time data prep)
  ────────────────────────────────────
  range-shard ratings.csv by userId, cutting on USER BOUNDARIES        ── ADR-0004
  (exploits MovieLens' existing sort; cheap "range" cousin of a shuffle)
  → data/shards/shard_0000.csv … shard_NNNN.csv   (each shard = whole users)


  nightly batch  (run to completion; one asyncio CONDUCTOR owns the loop)
  ─────────────────────────────────────────────────────────────────────
                      ┌─────────────────────────────────────────────┐
   [Read shards]      │  bounded queue (backpressure) ──► slow stage │
   THREAD POOL  ──────┤  pushes back on the reader                   │
   parallel file I/O  └─────────────────────────────────────────────┘
   + monotonicity guard                       ▲
        │                                      │ concurrent, independent
        ▼                                      │
   [Count pairs]  PROCESS POOL                 │   [Enrich movies]  ASYNCIO + aiohttp
   per-user-capped co-occurrence              │   ~87k movies, Semaphore-bounded
   → partial counts                           │   strict-on-transient, retries/backoff
        │                                      │        │
        ▼                                      │        ▼
   [Merge] incremental into one global model   │   enrichment store (keyed upsert,
   + ledger of merged shard-ids                │   naturally idempotent)
   → ATOMIC (model+ledger) SNAPSHOT every K    │
        │                                      │
        ▼                                      ▼
   [Build + Write recommender]  ◄── only when ALL movies RESOLVED (strict)
```

### Why each stage uses the model it does
| Stage | Work type | Model | Why |
|---|---|---|---|
| Read shards | disk I/O | **threads** | local-disk reads have no true stdlib async; threads parallelize the wait |
| Enrich movies | network I/O | **asyncio** | thousands of slow round-trips awaited concurrently — async's textbook win |
| Count pairs | CPU-bound | **processes** | co-occurrence counting escapes the GIL via separate interpreters |
| Merge | reduce | main proc | lock-free **sum** of partials; the conductor coordinates |

## The six decisions (ADR index)

| ADR | Decision | Bug it kills |
|---|---|---|
| [0001](adr/0001-asyncio-role-network-enrichment.md) | asyncio earns its place via a **real network-enrichment** stage | contrived/forced async |
| [0002](adr/0002-strict-completeness-incremental-batch.md) | **incremental batch** + **strict-on-transient** completeness → loud abort | strict-hangs-forever; cache-vs-demo contradiction |
| [0003](adr/0003-cooccurrence-bounding-partition-merge.md) | **per-user pair cap** + **partition→merge** (lock-free) | O(pairs) memory wall; lock contention |
| [0004](adr/0004-partition-by-user-range-shard.md) | **partition by userId** via boundary-aligned **range-sharding** + monotonicity guard | *silent under-count* from scattered users |
| [0005](adr/0005-checkpoint-resume-atomic-snapshot.md) | exactly-once resume via **atomic (model+ledger) snapshot**, cadence K | *silent over-count* on resume (double-merge) |
| [0006](adr/0006-graceful-shutdown-asymmetric-drain.md) | **asymmetric drain** + two-stage Ctrl-C; workers ignore SIGINT | corrupt checkpoint on Ctrl-C |

## Invariants the whole design protects
- **Flat, bounded memory** regardless of input size (streaming reads, capped pairs, sparse model).
- **No silent wrongness** — every correctness risk is turned into a *loud* failure
  (monotonicity guard, strict abort, atomic publish) rather than a quietly bad model.
- **Exactly-once aggregation** across crashes and Ctrl-C; resume re-does ~nothing.
- **All three concurrency models on real work** — the project's pedagogical reason to exist.

## Deliberately out of scope
Distributed/multi-machine (Spark/Dask/Ray), long-running daemon, deep ML/recommender theory.
The volume is simulated; the *architecture* (partition-by-key, shuffle's cheap cousin,
backpressure, exactly-once checkpointing) is what transfers.
