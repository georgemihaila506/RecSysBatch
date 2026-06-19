# ADR 0004 — Partition by userId via boundary-aligned range-sharding

- **Status:** Accepted
- **Date:** 2026-06-18
- **Deciders:** George (learner), grilling session
- **Forced by:** [ADR-0003](0003-cooccurrence-bounding-partition-merge.md) (partition-merge correctness)

## Context

Co-occurrence pairs are only correct if **every user's ratings live entirely within one
partition** — otherwise cross-partition pairs are never generated and the lock-free sum
merge (ADR-0003) **silently under-counts**. So the shard key is forced to be `userId`,
not row offset.

Two ways to get user-contiguity were weighed (Q6): exploit the existing sort vs. a full
hash-repartition ("shuffle"). Exploiting the sort won — single pass, bounded memory — but
a naive single sequential stream deletes the mission's "read many shards in parallel with
threads" lesson (Q7).

## Decision

**Range-shard the sorted `ratings.csv` on user boundaries (option B).** MovieLens ships
sorted by `userId`; cut it into many shards where every boundary falls *between* users
(shard 1 = users 1..k, shard 2 = k+1..2k, …). Consequences by construction:

- Each shard is **independently whole** — no *cross-shard* straddle ever.
- Many shards → **read in parallel by a thread pool** (the threads-for-disk-I/O lesson, restored).
- Partition-merge still sums cleanly (each shard → partial count dict → element-wise add).
- It's **range** partitioning (cheap, exploits existing sort), not a hash shuffle.

**Built once as data prep** (`prepare_data.py`), not every run. The dataset is static;
the nightly batch consumes shards, it does not rebuild them. (Re-sharding a daily delta
would only matter for a streaming/daemon system, which the mission excludes.)

### Mandatory safeguard — monotonicity guard

Option B (and the streaming groupby inside each shard) depends on sort order. This
dependency is **enforced, not hoped**: while streaming, assert `userId` is non-decreasing;
on any violation, **abort loud** (same ethos as ADR-0002). This converts the catastrophic
*silent under-count* failure mode into an immediate, legible crash.

### Within-shard streaming groupby

Inside a shard, rows are still read in `read_csv` chunks; a user straddling a *chunk*
boundary has its tail **carried over** into the next chunk before the complete user is
emitted. (This is the only straddle left, and it's local to one shard/one reader.)

## Consequences

- One-time prep pass over ~900MB (range cut on user boundaries) — also a teaching moment:
  "range-partition by key, the cheap cousin of the hash shuffle rejected in Q6".
- Pipeline read stage = thread pool over shard files → bounded queue of complete-user
  batches → process pool counts pairs → sum-merge. All three models, each on real work.
- Slight shard-size imbalance possible (power-users cluster), bounded by the per-user cap.

## Alternatives rejected

- **Single sequential sorted stream (option A)** — simplest, but one reader; the
  threads-for-I/O lesson shrinks to "reader runs in a thread." Rejected to keep the lesson.
- **Hash-repartition / full shuffle (Q6 option ii)** — robust to input order but costs a
  full read+write shuffle pass; unnecessary when the input is already sorted.
