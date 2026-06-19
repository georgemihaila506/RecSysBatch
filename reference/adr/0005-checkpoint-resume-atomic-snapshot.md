# ADR 0005 — Resume via incremental merge + atomic (model+ledger) snapshot

- **Status:** Accepted
- **Date:** 2026-06-18
- **Deciders:** George (learner), grilling session
- **Fulfils:** the resume promise in [ADR-0002](0002-strict-completeness-incremental-batch.md)

## Context

Co-occurrence counts are **additive, hence not idempotent**: re-merging a shard after a
crash double-counts (silent over-count — the inverse of ADR-0004's under-count). A resume
design must give **exactly-once** aggregation across crashes.

Two stores have *different* idempotency stories and stay **separate**:
- **Enrichment store** (ADR-0002) — keyed by `movieId`; re-fetch overwrites → naturally idempotent.
- **Co-occurrence model** — additive; needs explicit exactly-once machinery (this ADR).

Two designs were weighed (Q8): (i) immutable per-shard partial files + final reduce
(makes double-count *unrepresentable*), vs. (ii) incremental merge into one global model
+ a completed-shards ledger.

## Decision

**Chose (ii), for its teaching value** — it confronts the exactly-once problem directly
(idempotency, atomic commit, checkpoint cadence) instead of side-stepping it. (i) is the
safer engineering default and remains the fallback if (ii)'s complexity bites.

**Exactly-once mechanism = (A) atomic snapshot of (model + ledger) together.** After
merging shards, write the *whole* updated model **and** the ledger of merged shard-ids into
one new file, fsync, then **atomic-rename** to publish. A crash leaves either the previous
snapshot or the next one — **never a half-merged state**. On resume: load the snapshot, read
its ledger, re-process only shards *not* in the ledger. The shard-id is the idempotency token;
the atomic rename is the commit point.

**Checkpoint cadence = every K shards (start K = 32).** Snapshotting per-shard is wasteful
(rewrites the whole model each time). Snapshot every K shards; a crash re-does at most the
K shards merged since the last snapshot (safe — they aren't in the committed ledger).
- **Tuning rule:** pick K so (a) rework-on-crash (≤ K shards) is an acceptable slice of total
  runtime, and (b) checkpoint overhead stays small (target < ~5%) vs. the processing cost of
  K shards. Refinement if shard sizes vary wildly: switch to a **time-based** cadence
  (snapshot every N minutes of wall-clock) so rework is bounded in time, not shard count.

## Consequences

- The whole model is rewritten each checkpoint — tolerable because the model is a *sparse,
  per-user-capped* co-occurrence matrix (ADR-0003), not the dense 87k² grid.
- Resume logic is a set-difference: `all_shards − ledger`. The enrichment store resumes
  independently (skip already-resolved movies).
- Ties into graceful shutdown (next ADR): a clean Ctrl-C should force a **final snapshot**
  before exit so resume re-does ~nothing.

## Alternatives rejected

- **(i) immutable per-shard partials + final reduce** — best engineering (double-count
  impossible), kept as fallback, but skips the exactly-once lesson the learner wants.
- **(B) write-ahead log** — closer to a real DB, heavier than this project needs.
- **(C) idempotency-token check-before-merge** — only safe if check+merge+ledger are one
  atomic unit, which collapses into (A).
