"""Lesson 6 — the conductor: a bounded queue is backpressure.

A fast reader feeds a slow enricher. Connect them with an asyncio.Queue.

  --mode unbounded  maxsize=0. The fast producer races ahead and the queue grows
                    to hold the ENTIRE input in memory — the memory wall again,
                    just relocated into a buffer.

  --mode bounded    maxsize=K. When the queue is full, `await q.put()` BLOCKS, so
                    the producer is forced down to the consumer's pace. Queue depth
                    stays <= K, memory is flat, and the slow stage sets the tempo.

Run:
    python experiments/lesson06_backpressure.py --mode unbounded --items 2000
    python experiments/lesson06_backpressure.py --mode bounded --items 2000 --maxsize 50

Note: the slow stage is simulated with a short BUSY-WAIT (not asyncio.sleep). On
Windows the Proactor loop fires concurrent sleep timers early, which would distort
the timing; a busy-wait burns real wall-clock identically on every OS, so the
backpressure numbers are honest and portable.
"""

from __future__ import annotations

import argparse
import asyncio
import time

DONE = object()  # sentinel: no more items are coming


def busy_wait(seconds: float) -> None:
    """Burn `seconds` of real wall time (stand-in for a slow stage's work)."""
    end = time.perf_counter() + seconds
    while time.perf_counter() < end:
        pass


async def producer(q: asyncio.Queue, n: int, stats: dict) -> None:
    """Fast stage. It has no work of its own — it puts as fast as it can. The ONLY
    thing that ever slows it is a full queue: `await q.put()` suspends until the
    consumer frees a slot. Timing that suspension measures the backpressure."""
    blocked = 0.0
    for i in range(n):
        t0 = time.perf_counter()
        await q.put(i)                        # suspends here when the queue is full
        blocked += time.perf_counter() - t0
        stats["max_qsize"] = max(stats["max_qsize"], q.qsize())
    await q.put(DONE)
    stats["producer_blocked_s"] = blocked


async def consumer(q: asyncio.Queue, delay: float, stats: dict) -> None:
    """Slow stage: each item takes `delay` (a stand-in for a network round-trip)."""
    while True:
        item = await q.get()
        stats["max_qsize"] = max(stats["max_qsize"], q.qsize())
        if item is DONE:
            q.task_done()
            break
        busy_wait(delay)                      # slow stage: real, portable wall time
        stats["consumed"] += 1
        q.task_done()


async def run(maxsize: int, items: int, consume_delay: float) -> dict:
    q: asyncio.Queue = asyncio.Queue(maxsize=maxsize)
    stats = {"consumed": 0, "max_qsize": 0, "producer_blocked_s": 0.0}
    t0 = time.perf_counter()
    await asyncio.gather(
        producer(q, items, stats),
        consumer(q, consume_delay, stats),
    )
    stats["wall_s"] = time.perf_counter() - t0
    return stats


def main() -> None:
    ap = argparse.ArgumentParser(description="Bounded queue = backpressure.")
    ap.add_argument("--mode", choices=["unbounded", "bounded"], default="bounded")
    ap.add_argument("--items", type=int, default=2000)
    ap.add_argument("--maxsize", type=int, default=50, help="bounded mode: queue capacity K")
    ap.add_argument("--consume-delay", type=float, default=0.002, help="slow stage per-item (s)")
    args = ap.parse_args()

    maxsize = 0 if args.mode == "unbounded" else args.maxsize
    s = asyncio.run(run(maxsize, args.items, args.consume_delay))

    print(f"mode             : {args.mode}   items: {args.items}")
    print(f"queue capacity   : {'UNBOUNDED' if maxsize == 0 else maxsize}")
    print(f"max queue depth  : {s['max_qsize']:,}   <-- peak items buffered in memory")
    print(f"producer blocked : {s['producer_blocked_s']:.2f} s   <-- time spent pushed back")
    print(f"wall time        : {s['wall_s']:.2f} s   consumed: {s['consumed']:,}")
    print()
    if maxsize == 0:
        print(f"UNBOUNDED: the fast producer ran ahead and the queue swelled to "
              f"{s['max_qsize']:,} items — that buffer IS the memory wall, hidden in a queue.")
    else:
        print(f"BOUNDED: queue depth never exceeded {maxsize}. The producer spent "
              f"{s['producer_blocked_s']:.2f}s BLOCKED on put() — backpressure pulling it")
        print("to the slow stage's pace. Memory is flat; the slow stage sets the tempo.")


if __name__ == "__main__":
    main()
