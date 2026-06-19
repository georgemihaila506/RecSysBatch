# Prior knowledge carried from RSSDispatcher (Phase 1)

Established across the RSSDispatcher project (a separate workspace). This sets the
floor for RecSysBatch — do NOT re-teach these; build on them.

**Owns (demonstrated, not just covered):**
- I/O-bound vs CPU-bound classification → correct model choice, cold, multiple times.
- The GIL: one thread of Python bytecode at a time; released on I/O. Threads help waiting, not computing.
- Threads for I/O (`ThreadPoolExecutor`), measured ~7x on feed fetching.
- Coroutines (`asyncio`): event loop, cooperative scheduling, the blocking-call footgun (a non-`await` call freezes the loop). Needs async-native libs.
- Processes for CPU (`ProcessPoolExecutor`): separate interpreters escape the GIL; the pickling tax; spawn + `if __name__=="__main__"`; top-level picklable workers.
- The bridge: `loop.run_in_executor(pool, fn, ...)` to run CPU work off the event loop.
- **Wisdom:** concurrency has fixed overhead; whether parallel beats serial is a *measurement*, not an assumption (discovered by catching a demo behave inconsistently).

**Has NOT yet learned (this project's targets):**
- Bounded-memory / chunked streaming over data larger than RAM.
- Queues & backpressure between pipeline stages.
- Shared mutable state + locks, and the partition→merge alternative (races never bit them yet — they only used independent tasks).
- Cancellation / graceful shutdown / checkpoint-resume.
- Retries/backoff/timeouts for flaky I/O.
- Nuance: disk I/O is a threads job, not an asyncio job.
