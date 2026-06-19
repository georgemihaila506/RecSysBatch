# 0002 — Curriculum built end-to-end; Windows concurrency findings

- **Date:** 2026-06-19
- **Status:** All 10 lessons + 4 checkpoints built; full pipeline runs end-to-end.

## What was built

The complete RecSysBatch curriculum (`reference/ROADMAP.md`): Phases 0–6, Lessons
1–10, Checkpoints A–D. Each lesson has a runnable experiment in `experiments/` and the
production modules exist: `prepare_data.py`, `recommender.py`, `enrich.py`,
`resilience.py`, `checkpoint.py`, `shutdown.py`, `pipeline.py`, plus `README.md`.

Every quantitative claim was **measured on George's machine**, not asserted:
- Lesson 1 memory wall: ~31 bytes/row = the 4 typed columns (32 B). George's run:
  4M→199MB, 8M→323MB, 16M→573MB (linear; extrapolates to ~1GB at 32M).
- Lesson 4 O(pairs): one 26MB shard → **9.7M distinct pairs in ~30s** — the ADR-0003
  residual risk made physical. Full 32-shard model would be tens of GB (won't fit).
- Lesson 5 async: 100 mock fetches 28s serial → 1.9s concurrent (15×).
- Lesson 6 backpressure: bounded vs unbounded queue depth 50 vs 2000, same wall time.
- Lesson 8: naive resume over-counts by exactly K; exactly-once stays exact.
- Lesson 10 pipeline: peak ~70MB flat on a 4-shard synthetic run.

## Windows-specific findings (verified, not assumed)

These shaped real code and are worth remembering for any asyncio work on this box:

1. **Proactor fires concurrent `asyncio.sleep` timers early.** With two+ pending
   non-zero timers, a 5ms sleep collapsed to ~0.11ms. A single timer is honored
   (~8–12ms, with a ~12–16ms floor). Fixes used: drive fast stages with
   `asyncio.sleep(0)` (no timer) or a CPU busy-wait (Lesson 6); serialize the rate
   limiter's sleep under a lock so only one timer is ever pending (Lesson 7 — that's
   why 50/s actually measured ~50/s).
2. **`loop.add_signal_handler(SIGINT, …)` raises `NotImplementedError`** on Windows
   (confirmed). Fallback: `signal.signal(SIGINT, handler)` + `call_soon_threadsafe`
   to set an `asyncio.Event` (Lesson 9 / ADR-0006).

## Recurring testing gotcha

Piping a Python run into `head` makes `$?` report `head`'s exit code, not Python's.
Verify exit codes (strict-abort=1, SIGINT-drain=130) without the pipe.

## Next / open

- George has not yet run the full pipeline on the real `data/shards` at scale, nor
  shipped to GitHub (outside OneDrive). Phase 7 (matrix factorization,
  `shared_memory`) remains optional/unbuilt.
