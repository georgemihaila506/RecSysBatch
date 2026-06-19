# ADR 0002 — Incremental batch with strict-on-transient completeness

- **Status:** Accepted
- **Date:** 2026-06-18
- **Deciders:** George (learner), grilling session
- **Refines:** [ADR-0001](0001-asyncio-role-network-enrichment.md)

## Context

The enrich stage (ADR-0001) hits a real, flaky, rate-limited API over ~87k movies.
Two questions had to be settled before building:
1. Does enrichment re-run every night, or once? (the caching contradiction)
2. May the recommender build on partial enrichment, or must enrichment be complete first?

## Decision

### 1. The batch is **incremental**
Each run enriches only movies not already in a local **enrichment store**
(`movies_enriched` — parquet or SQLite). The store is a first-class pipeline
artifact, not a hidden cache. It simultaneously serves as:
- the **incremental state** (cold first run = all 87k; warm runs = only new movies),
- the **resume checkpoint** (a killed run leaves a half-full store; resume continues),
- and the source of the three demos: cold-run async win / warm-run idempotency /
  killed-then-resumed correctness.

### 2. Completeness is **strict, but on *resolution*, not *enrichment***
Every movie must reach a **terminal state** before the recommender builds. Terminal =
either `enriched-ok` **or** `terminal-absent` (hard 404 / no such movie / dead mapping).
A movie in an **unknown / retriable-pending** state blocks the build.

- **Transient failures** (429, timeout, 5xx, connection reset) → retriable.
  Bounded retries: **5 attempts with exponential backoff**.
- **Terminal failures** (404 / confirmed-dead mapping) → recorded as `terminal-absent`,
  counted as resolved, never retried. (Honours the mission's "skip-and-log bad records".)
- After 5 retries a transient failure becomes **`unresolved-after-retries`**.

### 3. Stopping rule: **bounded retries → abort, no partial output**
If any movie is still `unresolved-after-retries` when retries are exhausted, the batch
**aborts with a non-zero exit code** and writes its checkpoint. No recommendations are
produced for a run that could not fully resolve. An operator sees the failure explicitly;
the next (incremental) run resumes and only retries the stragglers.

Rationale for an *overnight* job: "it's 9am and the recommendations are silently wrong"
is worse than "it's 9am, the job failed loudly, yesterday's model still serves." Strict
completeness protects against shipping a model built on a hole.

## Consequences

- A bad-API night throws away an otherwise-successful 86,950-movie enrichment **for that
  run's output** — but not the *work* (the store persists; resume is cheap). Accepted.
- Requires a per-movie **state machine**: `unknown → {enriched-ok | terminal-absent |
  unresolved-after-retries}`. This state machine is the checkpoint.
- The recommender can assume a fully-resolved movie set every time it runs — simpler
  downstream code, no "degraded movie" handling.

## Alternatives rejected

- **Pure strict (100% enriched)** — incoherent: permanently-dead IDs make it unreachable;
  job blocks forever.
- **Proceed on partial data (eventual completeness)** — resilient but ships models built
  on holes; rejected for an overnight job where silent wrongness is the worst outcome.
- **Retry-until-deadline / retry-forever** — overnight job could run into the afternoon;
  rejected in favour of bounded attempts + loud abort.
