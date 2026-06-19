# ADR 0006 — Graceful shutdown: asymmetric drain + two-stage Ctrl-C

- **Status:** Accepted
- **Date:** 2026-06-18
- **Deciders:** George (learner), grilling session
- **Depends on:** [ADR-0005](0005-checkpoint-resume-atomic-snapshot.md) (final snapshot on exit)

## Context

At Ctrl-C, three things must stop in the right order: the asyncio **conductor**
(in-flight enrichment coroutines), the **ProcessPool** (workers mid-pair-count), and the
**checkpoint** (a final atomic snapshot, or resume re-does work). Key facts that shape it:

- Enrichment and pair-counting run **concurrently** (counting needs only `(userId, movieId)`,
  not enrichment metadata), so **both** are in flight at shutdown.
- They have **opposite drain economics**: enrichment is long but cheap to abandon (keyed
  store → resume refetches); count shards are short but their `run_in_executor` futures
  **cannot be cooperatively cancelled**, and dying mid-write risks a corrupt partial.

## Mandatory mechanics (not optional — correctness)

- **Workers ignore SIGINT.** Pool initializer sets `signal.signal(SIGINT, SIG_IGN)` so
  Ctrl-C hits *only the parent*; workers never die mid-write. The parent orchestrates the stop.
- **Windows signal fallback.** This project runs on Windows, where
  `loop.add_signal_handler(SIGINT, …)` raises `NotImplementedError`. Use
  `signal.signal(SIGINT, handler)` (or `try/except KeyboardInterrupt` around the loop run)
  to set an `asyncio.Event` the conductor awaits. Called out explicitly in the lesson.

## Decision

### First Ctrl-C — asymmetric drain (option i)
1. Set the shutdown event; **stop scheduling new work** (no new shards, no new fetches).
2. **Cancel** in-flight enrichment coroutines immediately — cheap; resume refetches unresolved.
3. **Let in-flight pair-count shards finish** (seconds away; their atomic partial writes
   complete cleanly) — do *not* kill them.
4. Fire the **final atomic snapshot** (model + ledger, ADR-0005).
5. `pool.shutdown(wait=True)`; close the loop; flush logs.
6. Exit with a dedicated **"interrupted-but-resumable"** code (conventionally 130 for SIGINT) —
   distinct from 0 (finished complete) and from the strict-abort non-zero of ADR-0002.

### Second Ctrl-C — hard abort
A second Ctrl-C during the drain escalates: terminate the pool (`cancel_futures=True`),
skip the drain, best-effort snapshot of **already-committed** work only, exit non-zero.
Respects an operator who can't wait; safe because resume is cheap (ADR-0005).

## Consequences

- Each stage is stopped the way its economics demand — no hours-long "drain enrichment".
- Clean exit leaves a fresh checkpoint, so resume re-does ~nothing.
- Three exit codes carry meaning: `0` finished, `130` interrupted-resumable,
  non-zero strict-abort / hard-abort.

## Alternatives rejected

- **(ii) cancel everything now** — simpler, but abandons nearly-done shards (wasteful rework).
  Viable fallback if the asymmetric handler proves too fiddly.
- **(iii) drain everything** — "drain enrichment" can mean hours; unacceptable for shutdown.
