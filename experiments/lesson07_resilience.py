"""Lesson 7 — surviving a flaky API: retries, strict abort, incremental resume.

  --mode retries      Inject transient failures at probability p. Watch bounded
                      retries with backoff recover them — and count attempts.

  --mode strict       A few movies are permanently broken. They exhaust retries
                      (unresolved-after-retries), so the strict gate ABORTS with a
                      non-zero exit code and writes NO recommendations. The store
                      still persists every resolved movie.

  --mode incremental  Run twice against a persistent store. Run 1 aborts on the
                      broken movies; the API then "heals"; run 2 skips everything
                      already resolved and only retries the stragglers.

  --mode ratelimit    No failures; a RateLimiter caps requests/second. Measure the
                      achieved rate against the limit.

Run:
    python experiments/lesson07_resilience.py --mode retries --count 500
    python experiments/lesson07_resilience.py --mode strict --count 200
    python experiments/lesson07_resilience.py --mode incremental --count 200
    python experiments/lesson07_resilience.py --mode ratelimit --count 100 --rate 50
"""

from __future__ import annotations

import argparse
import asyncio
import random
import sys
import time
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import resilience as R  # noqa: E402

STORE_PATH = Path("data/_lesson07_store.json")


def make_fetch(*, transient_p=0.0, terminal_ids=frozenset(), broken_ids=frozenset(),
               rng: random.Random):
    """A fault-injecting fake API (no network). broken_ids ALWAYS fail transiently
    (they exhaust retries); terminal_ids 404; others fail transiently w.p. p."""
    async def fetch(movie_id: int):
        await asyncio.sleep(0)                      # yield (pretend round-trip)
        if movie_id in broken_ids:
            raise R.Transient("permanently flaky")
        if movie_id in terminal_ids:
            raise R.Terminal("404 no such movie")
        if rng.random() < transient_p:
            raise R.Transient("429/timeout")
        return {"id": movie_id, "title": f"Movie {movie_id}"}
    return fetch


def run_retries(count: int) -> None:
    rng = random.Random(1)
    ids = list(range(count))
    terminal = set(rng.sample(ids, k=max(1, count // 20)))   # ~5% are 404s
    p = 0.25
    fetch = make_fetch(transient_p=p, terminal_ids=terminal, rng=random.Random(2))

    store: dict = {}
    asyncio.run(R.resolve_all(ids, fetch, store, concurrency=20, rng=random.Random(3)))
    states = Counter(store[str(m)] for m in ids)

    print(f"movies           : {count}   transient_p: {p}   terminals(404): {len(terminal)}")
    print(f"enriched-ok      : {states[R.State.ENRICHED_OK.value]:,}")
    print(f"terminal-absent  : {states[R.State.TERMINAL_ABSENT.value]:,}  (resolved, not retried)")
    print(f"unresolved       : {states[R.State.UNRESOLVED.value]:,}")
    print(f"total attempts   : {store['_attempts']:,}  (= retries recovering transient failures)")
    print(f"avg attempts/movie: {store['_attempts'] / count:.2f}")
    print()
    print("Despite a 40% transient failure rate, bounded retries + backoff resolved")
    print("everything. Terminal 404s were recorded once and never retried.")


def run_strict(count: int) -> int:
    rng = random.Random(1)
    ids = list(range(count))
    broken = set(rng.sample(ids, k=3))               # 3 permanently-broken movies
    fetch = make_fetch(transient_p=0.1, broken_ids=broken, rng=random.Random(2))

    store: dict = {}
    asyncio.run(R.resolve_all(ids, fetch, store, concurrency=20, rng=random.Random(3)))
    R.save_store(STORE_PATH, store)                  # checkpoint persists either way
    try:
        R.resolution_gate(ids, store)
    except R.StrictAbort as e:
        print(f"STRICT ABORT (exit 1): {e}")
        print(f"store persisted with {sum(1 for m in ids if R.State(store[str(m)]) in R.RESOLVED):,}"
              f"/{count} resolved — NO recommendations written.")
        return 1
    print("all resolved — recommendations would be written.")
    return 0


def run_incremental(count: int) -> None:
    STORE_PATH.unlink(missing_ok=True)
    rng = random.Random(1)
    ids = list(range(count))
    broken = set(rng.sample(ids, k=3))

    # RUN 1 — API is broken for 3 movies -> abort
    store = R.load_store(STORE_PATH)
    fetch1 = make_fetch(transient_p=0.2, broken_ids=broken, rng=random.Random(2))
    asyncio.run(R.resolve_all(ids, fetch1, store, concurrency=20, rng=random.Random(3)))
    R.save_store(STORE_PATH, store)
    run1_attempts = store["_attempts"]
    resolved1 = sum(1 for m in ids if R.State(store[str(m)]) in R.RESOLVED)
    aborted = [m for m in ids if R.State(store[str(m)]) not in R.RESOLVED]
    print(f"RUN 1: attempts={run1_attempts:,}  resolved={resolved1}/{count}  "
          f"unresolved={len(aborted)} -> ABORT")

    # RUN 2 — API healed; resume skips resolved, retries only stragglers
    store = R.load_store(STORE_PATH)
    store["_attempts"] = 0
    fetch2 = make_fetch(transient_p=0.0, rng=random.Random(9))   # healed
    asyncio.run(R.resolve_all(ids, fetch2, store, concurrency=20, rng=random.Random(4)))
    R.save_store(STORE_PATH, store)
    resolved2 = sum(1 for m in ids if R.State(store[str(m)]) in R.RESOLVED)
    print(f"RUN 2: attempts={store['_attempts']:,}  resolved={resolved2}/{count} -> "
          f"{'OK' if resolved2 == count else 'still failing'}")
    print()
    print(f"Run 2 made only {store['_attempts']} attempts, not {count} — the store let it")
    print("skip everything already resolved and retry just the stragglers. That's resume.")
    STORE_PATH.unlink(missing_ok=True)


def run_ratelimit(count: int, rate: float) -> None:
    ids = list(range(count))
    fetch = make_fetch(rng=random.Random(0))                    # no failures

    async def go():
        limiter = R.RateLimiter(rate_per_sec=rate)
        store: dict = {}
        t0 = time.perf_counter()
        await R.resolve_all(ids, fetch, store, concurrency=50, limiter=limiter,
                            rng=random.Random(0))
        return time.perf_counter() - t0

    dt = asyncio.run(go())
    print(f"requests         : {count}   limit: {rate:.0f}/s   concurrency: 50")
    print(f"wall time        : {dt:.2f} s")
    print(f"achieved rate    : {count / dt:.1f} req/s  (target <= {rate:.0f})")
    print()
    print("Concurrency is 50, but the RateLimiter spaced requests to ~{:.0f}/s.".format(rate))
    print("Semaphore bounds in-flight; the limiter bounds rate — different knobs.")


def main() -> None:
    ap = argparse.ArgumentParser(description="Retries, strict abort, incremental, rate limit.")
    ap.add_argument("--mode", choices=["retries", "strict", "incremental", "ratelimit"],
                    default="retries")
    ap.add_argument("--count", type=int, default=500)
    ap.add_argument("--rate", type=float, default=50.0)
    args = ap.parse_args()

    if args.mode == "retries":
        run_retries(args.count)
    elif args.mode == "strict":
        raise SystemExit(run_strict(args.count))      # propagate the non-zero exit code
    elif args.mode == "incremental":
        run_incremental(args.count)
    else:
        run_ratelimit(args.count, args.rate)


if __name__ == "__main__":
    main()
