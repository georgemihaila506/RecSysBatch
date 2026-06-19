"""Lesson 2 — streaming at flat memory, and the boundary carry-over trap.

Two things to feel here:

  --mode peak       Stream ratings.csv in chunks and compute a global aggregate
                    at FLAT memory. Compare the peak to Lesson 1's rising line.

  --mode carryover  Process the file PER USER while streaming. Show that the
                    naive "groupby each chunk independently" SPLITS any user
                    whose rows straddle a chunk boundary — and that boundary
                    carry-over fixes it.

Run:
    python experiments/lesson02_streaming.py data/raw/ml-32m/ratings.csv --mode peak
    python experiments/lesson02_streaming.py data/raw/ml-32m/ratings.csv --mode carryover --rows 2000000

MovieLens ratings.csv is sorted by userId ascending, so a user's rows are
contiguous but can span a chunk edge. That contiguity is the assumption Lesson 3
will GUARD (the monotonicity check). Here we just exploit it.
"""

from __future__ import annotations

import argparse
import threading
import time
from pathlib import Path
from typing import Iterator

import pandas as pd
import psutil  # measurement only


class PeakMemoryWatcher:
    """Poll RSS on a background thread; keep the max. (Same idea as Lesson 1.)"""

    def __init__(self, interval_s: float = 0.05) -> None:
        self._proc = psutil.Process()
        self._interval = interval_s
        self._peak = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        while not self._stop.is_set():
            self._peak = max(self._peak, self._proc.memory_info().rss)
            time.sleep(self._interval)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join()

    @property
    def peak_mb(self) -> float:
        return self._peak / (1024 * 1024)


# --------------------------------------------------------------------------- #
# mode: peak — global aggregate, flat memory
# --------------------------------------------------------------------------- #
def streaming_mean(path: Path, chunksize: int, rows: int | None) -> tuple[float, int]:
    """Mean rating over the whole file, holding only ONE chunk at a time."""
    total = 0.0
    count = 0
    seen = 0
    for chunk in pd.read_csv(path, chunksize=chunksize):
        if rows is not None and seen >= rows:
            break
        total += chunk["rating"].sum()
        count += len(chunk)
        seen += len(chunk)
    return total / count, count


# --------------------------------------------------------------------------- #
# mode: carryover — per-user streaming, correct vs. naive
# --------------------------------------------------------------------------- #
def iter_users_naive(path: Path, chunksize: int, rows: int | None) -> Iterator[tuple[int, int]]:
    """BUG: treats each chunk as self-contained. A user split across a chunk
    boundary is emitted twice, each time as a *partial* user."""
    seen = 0
    for chunk in pd.read_csv(path, chunksize=chunksize):
        if rows is not None and seen >= rows:
            break
        seen += len(chunk)
        for uid, grp in chunk.groupby("userId", sort=False):
            yield int(uid), len(grp)


def iter_users_carryover(path: Path, chunksize: int, rows: int | None) -> Iterator[tuple[int, int]]:
    """Correct: hold back the trailing (possibly-incomplete) last user and
    prepend their rows to the next chunk. Each user is yielded ONCE, complete.

    Memory is bounded by the largest single user, not the whole file."""
    carry: pd.DataFrame | None = None
    seen = 0
    for chunk in pd.read_csv(path, chunksize=chunksize):
        if rows is not None and seen >= rows:
            break
        seen += len(chunk)
        if carry is not None:
            chunk = pd.concat([carry, chunk], ignore_index=True)
        last_user = chunk["userId"].iloc[-1]
        is_last = chunk["userId"] == last_user
        carry = chunk[is_last]            # might still continue into next chunk
        complete = chunk[~is_last]
        for uid, grp in complete.groupby("userId", sort=False):
            yield int(uid), len(grp)
    if carry is not None and len(carry):  # EOF: the final user is complete
        for uid, grp in carry.groupby("userId", sort=False):
            yield int(uid), len(grp)


def report_carryover(path: Path, chunksize: int, rows: int | None) -> None:
    # naive: how many users get emitted more than once?
    emissions: dict[int, int] = {}
    for uid, _ in iter_users_naive(path, chunksize, rows):
        emissions[uid] = emissions.get(uid, 0) + 1
    split_users = sum(1 for n in emissions.values() if n > 1)

    # carry-over: every user emitted exactly once
    once = sum(1 for _ in iter_users_carryover(path, chunksize, rows))

    print(f"chunksize        : {chunksize:,} rows")
    print(f"distinct users   : {len(emissions):,}")
    print(f"NAIVE split users: {split_users:,}   <-- silently mis-counted at every boundary")
    print(f"CARRY-OVER users : {once:,}   (each emitted exactly once, complete)")
    if split_users:
        print()
        print(f"Smaller chunks => more boundaries => more splits. The bug scales the")
        print(f"WRONG way: it gets worse exactly when you shrink chunks to save memory.")


def main() -> None:
    ap = argparse.ArgumentParser(description="Streaming & boundary carry-over.")
    ap.add_argument("ratings_csv", type=Path)
    ap.add_argument("--mode", choices=["peak", "carryover"], default="peak")
    ap.add_argument("--chunksize", type=int, default=500_000)
    ap.add_argument("--rows", type=int, default=None, help="cap rows scanned")
    args = ap.parse_args()

    if not args.ratings_csv.exists():
        raise SystemExit(f"not found: {args.ratings_csv} — see Lesson 1 'Get the data'")

    if args.mode == "peak":
        t0 = time.perf_counter()
        with PeakMemoryWatcher() as w:
            mean, n = streaming_mean(args.ratings_csv, args.chunksize, args.rows)
        print(f"rows scanned : {n:,}")
        print(f"mean rating  : {mean:.4f}")
        print(f"peak memory  : {w.peak_mb:,.0f} MB   <-- compare to Lesson 1's rising line")
        print(f"wall time    : {time.perf_counter() - t0:,.1f} s")
        print()
        print("Now change --chunksize (100k, 500k, 2M) and re-run. Peak barely moves,")
        print("and it does NOT grow with total rows. That flat line is the whole point.")
    else:
        report_carryover(args.ratings_csv, args.chunksize, args.rows)


if __name__ == "__main__":
    main()
