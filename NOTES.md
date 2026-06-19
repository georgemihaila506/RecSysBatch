# Teaching Notes — RecSysBatch

## About the learner
- Comfortable in Python. **Completed RSSDispatcher (Phase 1)** — owns concurrency
  fundamentals (I/O vs CPU, GIL, threads/async/processes, run_in_executor) and,
  notably, the wisdom that *concurrency has overhead and "faster" must be measured.*
- Learns best through a concrete, GitHub-bound project.
- Wanted this project to force four skills: queues/backpressure, shared state &
  locks, cancellation/graceful shutdown, rate limiting/retries.

## Conventions
- Shared stylesheet `assets/lesson.css`, quiz widget `assets/quiz.js` (copied from RSSDispatcher).
- Lessons `lessons/NNNN-*.html`; reference docs `reference/*.html`; learning records `learning-records/NNNN-*.md`.
- Dataset lives in `data/` (gitignored — never commit ~1GB of MovieLens).

## Lesson arc (revised after the design grilling — maps to ADRs in reference/adr/)
1. The overnight-batch problem + honest scope; get MovieLens; **see the memory wall** (naive load blows up / is slow).
2. **Chunked / streaming reads** — bounded memory; streaming groupby with **boundary carry-over** within a shard. *(ADR-0004 read side)*
3. **Partition by key** — why offset-sharding *silently under-counts* co-occurrence; **range-shard on user boundaries**; the **monotonicity guard**; many shards read in parallel by a **thread pool**. *(ADR-0004)*
4. **The recommender & its race** — co-occurrence is **O(pairs)**, not O(ratings); the memory wall again; **per-user pair cap**; demonstrate an aggregation **race** with shared counter + threads, then **partition→merge** (lock-free sum). *(ADR-0003)*
5. **The network stage** — `asyncio` + `aiohttp` enrichment of ~87k movies; **bounded concurrency** (`Semaphore`); *why asyncio earns its place on the network and not on disk*. *(ADR-0001)*
6. **Queues & backpressure** — wire the concurrent stages under one **asyncio conductor**; enrich is the slow stage; a bounded queue pushes back on the reader.
7. **Resilience & strict completeness** — retries/backoff/timeouts; **transient vs terminal** failures; **incremental batch**; strict-on-transient → **loud abort**, no partial output. *(ADR-0002)*
8. **Checkpoint & resume** — additive counts aren't idempotent → the **double-count bug**; **exactly-once** via **atomic (model+ledger) snapshot**; checkpoint **cadence K**. *(ADR-0005)*
9. **Cancellation & graceful shutdown** — **asymmetric drain** (cancel enrichment, drain count shards), **two-stage Ctrl-C**, **workers ignore SIGINT**, the **Windows signal** gotcha. *(ADR-0006)*
10. Assemble end-to-end, measure on 1GB+ with **flat bounded memory**, write the README (link the ADRs), ship to GitHub (new repo).

## Design decisions (settled — see reference/adr/ + reference/architecture.md)
The June 2026 grilling produced 6 ADRs. Headline outcome: **asyncio got a *real* job** —
a network-enrichment stage (TMDB/OMDb) — so all three concurrency models do honest work,
not theatre. This **revises** the MISSION's "leans more on multiprocessing" framing
(see note added at MISSION.md). All three are now first-class:
- **threads** → parallel shard reads (disk I/O)  · **asyncio** → network enrichment  · **processes** → CPU pair-counting.

## Open scoping notes
- Disk I/O ≠ network I/O — *still true*: reads are a **threads** job; the new **enrichment**
  stage is the **asyncio** job. The distinction is now a feature of the architecture, not a caveat.
- Possible advanced peek: `multiprocessing.shared_memory` / mmap to dodge the pickling tax at scale.
- Watch for the partition-vs-lock insight: best fix for shared-state contention is often to not share (ADR-0003).
- Two checkpoints, two idempotency stories: enrichment = keyed upsert; counts = atomic snapshot+ledger (ADR-0005). Keep them separate.
- ⚠ Enrichment adds an external dep (`aiohttp`) + an API key + network — a deliberate, scoped exception to "stdlib primitives only" (ADR-0001). Cache/incremental store keeps the demo honest (ADR-0002).
- ⚠ Workspace is in OneDrive — git-in-OneDrive caused spawn slowness + needed HTTPS-remote fix last project. Consider initializing the eventual repo outside the synced folder.
