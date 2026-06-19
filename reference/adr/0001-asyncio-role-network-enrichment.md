# ADR 0001 — asyncio earns its place via a real network-enrichment stage

- **Status:** Accepted (the *why*); one consequence still open (see ADR-0002, batch cadence)
- **Date:** 2026-06-18
- **Deciders:** George (learner), grilling session

## Context

The mission is a single-machine, memory-bounded MovieLens batch. The natural work
decomposes as: **Read** big CSV shards (disk I/O → threads), **Transform/feature-build**
(CPU-bound → processes), **Aggregate + write** (merge). In that honest decomposition
**asyncio has no natural job** — there is no network, nothing to `await`. Forcing it in
would be a contrived loop.

The learner explicitly wants all three concurrency models (`multiprocessing`,
`threading`, `asyncio`) exercised on real work, not theatre.

## Decision

Add a **genuine network-bound stage** to the pipeline: enrich each unique movie
(~87k in MovieLens 32M) with metadata from a real public API (TMDB or OMDb).
This gives asyncio its textbook job — thousands of slow network round-trips awaited
concurrently — instead of a fake one.

Each concurrency model now does the thing it is actually best at:

```
[Read shards]   [Enrich movies]         [Transform/aggregate]   [Write]
 disk I/O        network I/O              CPU-bound              I/O
 THREADS    →    ASYNCIO + aiohttp   →    PROCESSES         →    main
                 (event loop +            (ProcessPool via
                  semaphore + queue)       run_in_executor)
```

asyncio also doubles as the **conductor** wiring bounded queues/backpressure between stages.

## Why this serves the learning goals

The four explicit skill targets become *real*, not simulated:
- **Backpressure** — enrichment is the slow stage; upstream must push back.
- **Rate limiting / retries** — the API really rate-limits (429s) and times out.
- **Cancellation / resume** — Ctrl-C must cancel in-flight coroutines and checkpoint.
- **Bounded concurrency** — the semaphore caps in-flight requests (uncapped = banned).

## Consequences / costs (accepted with eyes open)

- External dependency: needs an API key + network; batch is no longer hermetic.
- Adds a non-stdlib dep (`aiohttp`/`httpx`) — a deliberate exception to the
  "stdlib primitives are the point" constraint, scoped to this one stage.
- Caching the enrichment results creates a cold-cache-vs-warm-cache tension for the
  asyncio demo — **resolved by treating the batch as incremental** (see ADR-0002).
- Slightly widens scope beyond the core "memory-bounded local batch" thesis; mitigated
  by keeping the recommender dumb and the enrichment a single well-bounded stage.

## Alternatives rejected

- **(a) asyncio as coordinator only** — clean, but async never does real I/O; weaker lesson.
- **(c) drop asyncio, threads+processes only** — honest, but abandons a stated learning goal.
