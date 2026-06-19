"""Lesson 5 — one thread, thousands of network waits, bounded by a Semaphore.

  --mode serial-vs-async  Enrich N movies serially (sum of every wait) vs.
                          concurrently on one event loop. Watch hours collapse to
                          seconds — then extrapolate to all ~87k movies.

  --mode semaphore        Sweep the concurrency cap (1, 5, 20, 100, 500). See wall
                          time fall, then flatten — and understand why "uncapped"
                          is the wrong answer, not the fastest one.

  --mode real             Real HTTP via aiohttp against httpbin's delay endpoint
                          (no API key needed) to prove the concurrency is genuine
                          network I/O, not just asyncio.sleep. Needs: pip install
                          aiohttp, and a network connection.

Run:
    python experiments/lesson05_async.py --mode serial-vs-async --count 200
    python experiments/lesson05_async.py --mode semaphore --count 500
    python experiments/lesson05_async.py --mode real --count 50 --concurrency 20
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import enrich  # noqa: E402


# --------------------------------------------------------------------------- #
# mode: serial-vs-async
# --------------------------------------------------------------------------- #
async def _serial(ids):
    out = []
    for m in ids:
        out.append(await enrich.mock_fetch(m))   # await one, fully, before the next
    return out


def run_serial_vs_async(count: int, concurrency: int) -> None:
    ids = list(range(count))

    t0 = time.perf_counter()
    asyncio.run(_serial(ids))
    t_serial = time.perf_counter() - t0

    t0 = time.perf_counter()
    asyncio.run(enrich.enrich_all(ids, enrich.mock_fetch, concurrency))
    t_async = time.perf_counter() - t0

    print(f"movies           : {count}   concurrency: {concurrency}")
    print(f"serial (await 1) : {t_serial:,.2f} s")
    print(f"concurrent       : {t_async:,.2f} s   speedup: {t_serial / t_async:.1f}x")
    print()
    per = t_serial / count
    full_serial_h = per * 87_000 / 3600
    full_async_m = (t_async / count) * 87_000 / 60
    print(f"~per movie       : {per * 1000:,.0f} ms")
    print(f"all 87k SERIAL   : ~{full_serial_h:,.1f} hours")
    print(f"all 87k CONCURRENT (this concurrency): ~{full_async_m:,.1f} minutes")
    print("Same one thread. The win is overlapping WAITS, not using more cores.")


# --------------------------------------------------------------------------- #
# mode: semaphore — the cap matters
# --------------------------------------------------------------------------- #
def run_semaphore(count: int) -> None:
    ids = list(range(count))
    print(f"movies           : {count}")
    print(f"{'concurrency':>12} | {'wall time':>10} | note")
    print("-" * 44)
    for c in (1, 5, 20, 100, 500):
        t0 = time.perf_counter()
        asyncio.run(enrich.enrich_all(ids, enrich.mock_fetch, c))
        dt = time.perf_counter() - t0
        note = "= serial" if c == 1 else ("diminishing / risky" if c >= 100 else "")
        print(f"{c:>12} | {dt:>8.2f} s | {note}")
    print()
    print("Higher cap -> more overlap -> faster, until you saturate. But uncapped")
    print("means thousands of simultaneous sockets: a real API answers with 429s or")
    print("a ban. The Semaphore is your in-flight LIMIT, not a throttle to maximize.")


# --------------------------------------------------------------------------- #
# mode: real — genuine network I/O via aiohttp (no API key)
# --------------------------------------------------------------------------- #
async def _real(count: int, concurrency: int, delay: float) -> tuple[int, float]:
    try:
        import aiohttp
    except ImportError:
        raise SystemExit("real mode needs aiohttp:  pip install aiohttp")

    sem = asyncio.Semaphore(concurrency)
    ok = 0

    async with aiohttp.ClientSession() as session:
        async def one(i: int):
            nonlocal ok
            async with sem:
                # httpbin sleeps `delay` seconds server-side — a real slow round-trip
                async with session.get(f"https://httpbin.org/delay/{delay}") as r:
                    await r.read()
                    if r.status == 200:
                        ok += 1

        t0 = time.perf_counter()
        await asyncio.gather(*(one(i) for i in range(count)))
        return ok, time.perf_counter() - t0


def run_real(count: int, concurrency: int, delay: float) -> None:
    ok, dt = asyncio.run(_real(count, concurrency, delay))
    print(f"real HTTP via aiohttp -> httpbin/delay/{delay}")
    print(f"requests         : {count}   concurrency: {concurrency}")
    print(f"succeeded        : {ok}/{count}")
    print(f"wall time        : {dt:,.2f} s   (serial would be ~{count * delay:,.0f}s)")
    print("Genuine network I/O, overlapped on one event loop. This is asyncio's job.")


def main() -> None:
    ap = argparse.ArgumentParser(description="Async enrichment & bounded concurrency.")
    ap.add_argument("--mode", choices=["serial-vs-async", "semaphore", "real"],
                    default="serial-vs-async")
    ap.add_argument("--count", type=int, default=200)
    ap.add_argument("--concurrency", type=int, default=20)
    ap.add_argument("--delay", type=float, default=0.3, help="real mode: httpbin server delay (s)")
    args = ap.parse_args()

    if args.mode == "serial-vs-async":
        run_serial_vs_async(args.count, args.concurrency)
    elif args.mode == "semaphore":
        run_semaphore(args.count)
    else:
        run_real(args.count, args.concurrency, args.delay)


if __name__ == "__main__":
    main()
