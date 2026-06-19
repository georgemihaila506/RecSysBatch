# Mission: Overnight Recommendation Batch Builder (Python concurrency at scale)

## Why
Learn Python's three concurrency models — `multiprocessing`, `threading`,
`asyncio` coroutines — and the production skills around them, by building a
realistic **overnight batch job**: process a large file of historical user
activity (MovieLens ratings) and (re)build a product recommendation model.

The learner finished a prior project (RSSDispatcher) covering the fundamentals
(see "Prior knowledge"). This project is the harder sequel: same topic, bigger
stakes — a batch that must **fit in bounded memory and run reliably for a long
time**, not a one-shot job that finishes in a second.

## The application
`RecSysBatch` — a single-machine, batch (run-to-completion) pipeline:

1. **Read** a large partitioned activity dataset in chunks (never load it whole).
2. **Transform** records (parse, filter, feature-build) — CPU-bound.
3. **Aggregate** into a user→item interaction model via partition-then-merge.
4. **Build** a deliberately simple recommender (item-item co-occurrence:
   "people who rated X also rated Y"; matrix factorization is a stretch goal).
5. **Write** recommendations / model artifacts.

## Scale target & honest scope
- Must handle **~1 GB or more** of input on a normal laptop without exhausting RAM.
- Dataset: **real** — MovieLens 32M (`ratings.csv` ≈ 900 MB); shard into many
  partition files and optionally replicate to exceed 1 GB and mimic "many files".
- **Not** real terabytes. Real TB-overnight in industry = Spark / Dask / Ray /
  warehouse — explicitly out of scope. We build the patterns those tools are made
  of, scaled down. The volume is simulated; the architecture transfers.

## Success looks like
- Pipeline processes 1 GB+ with **flat, bounded memory** (not growing with input).
- Bounded concurrency — caps in-flight work; learner can explain why unbounded is a bug.
- Multi-stage pipeline with **bounded queues + backpressure** (a slow stage slows the reader).
- Aggregation correct across workers; learner can **demonstrate a race** then fix it (lock vs. partition-merge).
- **Graceful shutdown**: Ctrl-C drains in-flight work, shuts the pool down, writes a checkpoint; the job can **resume**.
- Flaky reads handled: per-item timeouts, retries with backoff, skip-and-log bad records.
- Shipped to GitHub (its own repo) with a README explaining the design.

## Skills to exercise (learner's explicit picks)
- Queues & backpressure
- Shared state & locks (incl. the partition-then-merge alternative)
- Cancellation & graceful shutdown (+ checkpoint/resume)
- Rate limiting / retries / resilience

## Constraints
- Python 3.12+, standard CPython. pandas allowed for chunked reads; concurrency primitives are the point.
- Lessons short, hands-on, tied to the pipeline. Simulated latency/failure is fine to teach mechanics.
- Don't re-teach Phase 1 fundamentals (see Prior knowledge).

## Out of scope
- Distributed / multi-machine (Spark, Dask, Ray, Celery, warehouses).
- Long-running daemon / scheduled service — this is batch (run to completion).
- Deep ML / recommender theory — keep the model dumb so the focus stays on concurrency.

## Prior knowledge (carried from RSSDispatcher — do not re-teach)
I/O-bound vs CPU-bound; the GIL; threads for I/O; coroutines (event loop,
cooperative scheduling, the blocking-call footgun); processes for CPU
(ProcessPoolExecutor, pickling tax, spawn + `__main__` guard); the
`loop.run_in_executor` bridge; and — demonstrated — that **concurrency has
overhead and "faster" is a measurement, not an assumption.**

New nuance to introduce: **disk I/O ≠ network I/O.** asyncio shines for network
waits; local-disk reads have no true stdlib async (libs fake it with threads),
so reading files is a *threads* job. This project leans more on multiprocessing.

> **Update (ADR-0001, 2026-06-18):** the "leans more on multiprocessing" framing was
> revised during design. A real **network-enrichment stage** (movie metadata via TMDB/OMDb)
> was added so `asyncio` does genuine network I/O — giving all three models honest work.
> See `reference/adr/` and `reference/architecture.md`.
