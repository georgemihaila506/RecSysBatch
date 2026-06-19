"""Lesson 9 — a real Ctrl-C, drained gracefully and asymmetrically.

A mini pipeline runs two stages concurrently: slow CANCELLABLE enrichment coroutines
and short UN-cancellable count-shard futures (run_in_executor). On the first Ctrl-C
the conductor performs the asymmetric drain; a final snapshot makes resume re-do ~0.

  --mode auto         Self-raises SIGINT after a short delay (so it can't hang in
                      CI) and shows the full drain + exit code 130.

  --mode interactive  You press Ctrl-C yourself. Press once for the graceful drain;
                      press again during the drain to see the hard-abort escalation.

Run:
    python experiments/lesson09_shutdown.py --mode auto
    python experiments/lesson09_shutdown.py --mode interactive
"""

from __future__ import annotations

import argparse
import asyncio
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import shutdown as S  # noqa: E402

ENRICH_TASKS = 200
COUNT_SHARDS = 4


async def enrich_one(i: int, progress: dict) -> None:
    """Slow, cancellable 'network' work. Cancellation is cheap (resume refetches)."""
    try:
        await asyncio.sleep(5.0)            # a long round-trip
        progress["enriched"] += 1
    except asyncio.CancelledError:
        progress["cancelled"] += 1
        raise


def count_shard_blocking(shard_id: int) -> int:
    """Short CPU-ish work that, once started, runs to completion (no cancellation).
    In the real pipeline this is a ProcessPool worker with SIG_IGN installed."""
    time.sleep(2.0)                         # still in flight at Ctrl-C; the drain waits for it
    return shard_id


async def run_pipeline(auto_trigger_after: float | None) -> int:
    loop = asyncio.get_running_loop()
    shutdown_evt = asyncio.Event()
    state = {"hard": False}
    progress = {"enriched": 0, "cancelled": 0, "counted": 0}

    method = S.install_sigint(loop, shutdown_evt, state)
    print(f"signal install   : {method}")

    if auto_trigger_after is not None:
        # self-raise SIGINT from a timer thread so the demo can't hang
        def fire():
            time.sleep(auto_trigger_after)
            signal.raise_signal(signal.SIGINT)
        threading.Thread(target=fire, daemon=True).start()
        print(f"(auto) will raise SIGINT in {auto_trigger_after:.1f}s — simulating Ctrl-C\n")

    # start both stages concurrently
    pool = ThreadPoolExecutor(max_workers=4)      # real pipeline: ProcessPool(initializer=worker_ignores_sigint)
    enrich = [asyncio.create_task(enrich_one(i, progress)) for i in range(ENRICH_TASKS)]
    counts = [loop.run_in_executor(pool, count_shard_blocking, s) for s in range(COUNT_SHARDS)]

    all_work = asyncio.gather(*enrich, *counts, return_exceptions=True)
    await asyncio.wait({asyncio.create_task(shutdown_evt.wait()), all_work},
                       return_when=asyncio.FIRST_COMPLETED)

    if not shutdown_evt.is_set():
        await all_work
        print("finished normally — no interruption.")
        pool.shutdown(wait=True)
        return S.EXIT_OK

    # ---- FIRST Ctrl-C: asymmetric drain ----
    t0 = time.perf_counter()
    print(">>> Ctrl-C: starting asymmetric drain")
    print("    1) stop scheduling new work")

    print("    2) CANCEL in-flight enrichment (cheap; resume refetches)")
    for t in enrich:
        t.cancel()
    await asyncio.gather(*enrich, return_exceptions=True)

    print("    3) LET count shards finish (short; un-cancellable; clean partial writes)")
    done = await asyncio.gather(*counts, return_exceptions=True)
    progress["counted"] = sum(1 for d in done if isinstance(d, int))

    print("    4) write FINAL atomic snapshot (model + ledger)  [ADR-0005]")
    # (here: just simulated; real pipeline calls checkpoint.write_snapshot)

    print("    5) pool.shutdown(wait=True)")
    pool.shutdown(wait=True)

    if state["hard"]:
        print(">>> second Ctrl-C seen during drain → would hard-abort (exit 1)")
    print(f"\ndrain complete in {time.perf_counter() - t0:.2f}s")
    print(f"enrichment       : {progress['cancelled']} cancelled, {progress['enriched']} done")
    print(f"count shards      : {progress['counted']}/{COUNT_SHARDS} finished cleanly")
    print(f"exit code         : {S.EXIT_INTERRUPTED}  (interrupted-but-resumable)")
    return S.EXIT_HARD_ABORT if state["hard"] else S.EXIT_INTERRUPTED


def main() -> None:
    ap = argparse.ArgumentParser(description="Graceful two-stage Ctrl-C with asymmetric drain.")
    ap.add_argument("--mode", choices=["auto", "interactive"], default="auto")
    ap.add_argument("--after", type=float, default=1.0, help="auto mode: seconds before SIGINT")
    args = ap.parse_args()

    trigger = args.after if args.mode == "auto" else None
    if args.mode == "interactive":
        print("Press Ctrl-C once for the graceful drain; again to hard-abort.\n")
    code = asyncio.run(run_pipeline(trigger))
    sys.exit(code)


if __name__ == "__main__":
    main()
