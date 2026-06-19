# RecSysBatch — Phased Learning Roadmap

What you'll learn, in order. Each phase is one tangible win on the real pipeline, tied to a
decision already documented in [`adr/`](adr/) and the [architecture overview](architecture.md).

**The journey in one line:**
> Build an overnight MovieLens recommender batch where 🧵 **threads** read shards,
> ⚡ **asyncio** enriches over the network, and ⚙ **processes** count co-occurrence —
> engineered so every correctness risk becomes a *loud* failure, not a silently-wrong model.

Models: 🧵 threads · ⚡ asyncio · ⚙ processes.
Already known (not re-taught): I/O vs CPU, the GIL, threads/async/processes, `run_in_executor`,
and *"faster is a measurement, not an assumption"* (see [`learning-records/0001`](../learning-records/0001-prior-knowledge.md)).

---

## The stack

**Principle:** stdlib concurrency primitives are the point — third-party deps are added only
where the stdlib genuinely can't do the job (the network stage), and kept to a minimum.

| Piece | What it's for | Std/3rd-party | First used |
|---|---|---|---|
| **Python 3.12+** (CPython) | the whole project | stdlib | Phase 0 |
| **`concurrent.futures`** — `ThreadPoolExecutor` | parallel shard reads (disk I/O) | stdlib | Phase 1 🧵 |
| **`concurrent.futures`** — `ProcessPoolExecutor` | CPU-bound co-occurrence counting | stdlib | Phase 2 ⚙ |
| **`threading`** — `Lock` | the race demo + lock fix (before partition→merge) | stdlib | Phase 2 🧵 |
| **`multiprocessing`** | pool internals, start methods, `shared_memory` (stretch) | stdlib | Phase 2 / 7 ⚙ |
| **`asyncio`** — `Queue`, `Semaphore`, `Event`, `gather` | the conductor: backpressure, bounded concurrency, cancellation | stdlib | Phase 3 ⚡ |
| **`aiohttp`** | async HTTP client for movie enrichment | **3rd-party** | Phase 3 ⚡ |
| **`pandas`** — `read_csv(chunksize=...)` | stream the big CSV in bounded chunks | 3rd-party | Phase 1 |
| **`pyarrow` / Parquet** | enrichment store + model/ledger snapshots (columnar, atomic-writable) | 3rd-party | Phase 4 |
| **`signal`** | Ctrl-C handling, `SIG_IGN` in workers, Windows fallback | stdlib | Phase 5 |
| **`logging`** | skip-and-log bad records; structured run logs | stdlib | Phase 4 |
| **`time` / `random`** | retry backoff with jitter | stdlib | Phase 4 |
| **`pytest`** | test the race fix, resume correctness, boundary carry-over | 3rd-party (dev) | Phases 2/4 |
| **MovieLens 32M** | the input dataset (`ratings.csv` ≈ 900 MB, `movies.csv`) | data | Phase 0 |
| **TMDB or OMDb API** | source of movie metadata for enrichment (needs a free API key) | external | Phase 3 |
| **Git + GitHub** | ship the project (new repo, *outside* OneDrive) | tooling | Phase 6 |

*Alternatives considered:* `httpx` instead of `aiohttp` (either works); **SQLite** instead of
Parquet for the enrichment store (fine — keyed upserts are natural in SQL). Defaults above are
the recommended starting picks; swappable as you go.

---

## Phase 0 — Setup & the Memory Wall  *(foundation)*
- **Lesson:** 1 — the overnight-batch problem; get MovieLens 32M; watch a naive `read_csv` blow up RAM / crawl.
- **Skill won:** Frame the problem; *feel* why bounded memory is non-negotiable before any concurrency.
- **Model:** none yet — this is the motivating pain.
- **Win:** MovieLens downloaded; a reproduced "memory wall" you can point at.

## Phase 1 — Bounded-Memory Streaming & Partition-by-Key  🧵
- **Lessons:** 2 (streaming reads; streaming groupby with **boundary carry-over**),
  3 (why offset-sharding **silently under-counts**; **range-shard on user boundaries**;
  the **monotonicity guard**; many shards read in parallel by a **thread pool**).
- **Skill won:** Stream data larger than RAM at flat memory; partition by key so aggregation is *correct*;
  turn a silent correctness bug into a loud crash.
- **Model:** 🧵 threads (parallel disk reads).
- **ADR:** [0004](adr/0004-partition-by-user-range-shard.md).
- **Win:** `prepare_data.py` produces user-boundary shards; a threaded reader streams them.
- **→ Checkpoint A** *(retrieval):* where does offset-sharding lose pairs, and what guard catches it?

## Phase 2 — The Recommender & the Aggregation Race  ⚙🧵
- **Lesson:** 4 — co-occurrence is **O(pairs)** not O(ratings) → the memory wall *again*; **per-user pair cap**;
  *demonstrate a race* with a shared counter + threads, then **partition→merge** as the lock-free fix.
- **Skill won:** Reason about shared mutable state; produce a race on purpose; kill it two ways
  (lock vs. *don't share*) and know why the second is better here.
- **Model:** ⚙ processes (CPU pair-counting) + the 🧵 threads race demo.
- **ADR:** [0003](adr/0003-cooccurrence-bounding-partition-merge.md).
- **Win:** A working item-item co-occurrence model from one shard; a reproducible race + fix.
- **→ Checkpoint B** *(interleave):* race fix (B) vs. the under-count bug (A) — which is over- vs under-counting, and why.

## Phase 3 — The Network Stage & Backpressure  ⚡
- **Lessons:** 5 (`asyncio` + `aiohttp` enrichment of ~87k movies; **`Semaphore`** bounded concurrency;
  *why asyncio earns its place on the network and not on disk*),
  6 (wire concurrent stages under one **asyncio conductor**; bounded queue → **backpressure**).
- **Skill won:** Drive thousands of network waits concurrently without exhausting sockets;
  cap in-flight work; make a slow stage throttle a fast one via a bounded queue.
- **Model:** ⚡ asyncio (real network I/O — the model you specifically wanted to use honestly).
- **ADR:** [0001](adr/0001-asyncio-role-network-enrichment.md).
- **Win:** Cold-run enrichment: ~5h serial collapses to minutes — measured.
- **→ Checkpoint C** *(retrieval):* what does the Semaphore protect against, and what does the queue's *fullness* signal?

## Phase 4 — Production Resilience: Retries, Strictness, Exactly-Once Resume  ⚡⚙
- **Lessons:** 7 (retries/backoff/timeouts; **transient vs terminal** failure; **incremental batch**;
  strict-on-transient → **loud abort**, no partial output),
  8 (additive counts aren't idempotent → the **double-count bug**; **exactly-once** via
  **atomic (model+ledger) snapshot**; checkpoint **cadence K**).
- **Skill won:** Make flaky I/O survivable; decide strict vs. eventual completeness;
  achieve exactly-once aggregation across crashes via atomic publish.
- **ADRs:** [0002](adr/0002-strict-completeness-incremental-batch.md), [0005](adr/0005-checkpoint-resume-atomic-snapshot.md).
- **Win:** Kill the job mid-run; resume re-does ~nothing; counts stay exact.
- **→ Checkpoint D** *(interleave):* the two checkpoints (enrichment keyed-upsert vs. counts snapshot+ledger) —
  which idempotency story is which, and why they stay separate.

## Phase 5 — Graceful Shutdown  🧵⚡⚙
- **Lesson:** 9 — **asymmetric drain** (cancel enrichment, drain count shards); **two-stage Ctrl-C**;
  **workers ignore SIGINT**; the **Windows signal** gotcha.
- **Skill won:** Stop an event loop *and* a process pool *and* checkpoint, in the right order,
  on Windows, without corrupting state.
- **ADR:** [0006](adr/0006-graceful-shutdown-asymmetric-drain.md).
- **Win:** Ctrl-C drains cleanly, snapshots, exits with a meaningful code; second Ctrl-C aborts.

## Phase 6 — Assemble, Measure & Ship  🧵⚡⚙
- **Lesson:** 10 — full end-to-end run on 1GB+; prove **flat bounded memory**; write the README
  linking the ADRs; ship to a new GitHub repo (outside OneDrive — see [`NOTES.md`](../NOTES.md)).
- **Skill won:** Integrate all three models into one batch; *measure* the memory/time claims; communicate the design.
- **Win:** A shipped, documented, resumable overnight recommender batch.

## Phase 7 — Stretch  *(optional, post-ship)*
- Matrix-factorization recommender (beyond dumb co-occurrence); `multiprocessing.shared_memory` / mmap
  to dodge the pickling tax at scale. Only after Phase 6 ships.

---

## Coverage — your explicit goals → phases

| Goal | Phase(s) |
|---|---|
| multiprocessing | 2, 4, 5, 6 |
| threading | 1, 2 (race), 5, 6 |
| asyncio | 3, 4, 5, 6 |
| batch processing (bounded memory, incremental) | 1, 4, 6 |
| "something easy" recommender | 2 (+ 7 stretch) |
| Queues & backpressure *(stated skill target)* | 3 |
| Shared state & locks *(stated)* | 2 |
| Cancellation & graceful shutdown *(stated)* | 4–5 |
| Rate limiting / retries *(stated)* | 3–4 |

## How we'll work
- Lessons get built **phase by phase, on demand** — not all at once — at your pace.
- **Spaced-retrieval checkpoints (A–D)** sit between phases: short recall/interleaving quizzes,
  no new material — spacing for long-term retention, not fluency.
- Each lesson: short, Tufte-clean, links the shared stylesheet, cites a primary source,
  links the relevant ADR + [glossary](glossary.md), ends with a quiz + "ask your teacher."

**Next step:** Phase 0 → Lesson 1 (the memory wall).
