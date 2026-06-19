"""Lesson 1 — feel the memory wall.

Load MovieLens `ratings.csv` the *naive* way (whole file into a DataFrame) and
report PEAK resident memory. The point is not the absolute number on your laptop
— it's the SHAPE of the curve: peak memory grows with the size of the input.
Double the file (replicate shards) and the peak roughly doubles. That is the wall
every later phase is built to avoid.

Run:
    python experiments/lesson01_memory_wall.py path/to/ratings.csv
    python experiments/lesson01_memory_wall.py path/to/ratings.csv --rows 8000000

Measurement-only dependency: psutil (`pip install psutil`). It is NOT a runtime
dependency of the pipeline — it's here so we MEASURE instead of assume.
"""

from __future__ import annotations

import argparse
import threading
import time
from pathlib import Path

import psutil  # measurement only — not a pipeline dependency


class PeakMemoryWatcher:
    """Poll our own resident set size on a background thread; keep the max.

    Why a poller and not one reading at the end? Peak memory during a naive
    `read_csv` happens *mid-parse* (pandas builds temporary buffers, then the
    final columns). A single reading after the load undersells the true peak.
    """

    def __init__(self, interval_s: float = 0.05) -> None:
        self._proc = psutil.Process()
        self._interval = interval_s
        self._peak_bytes = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        while not self._stop.is_set():
            rss = self._proc.memory_info().rss
            if rss > self._peak_bytes:
                self._peak_bytes = rss
            time.sleep(self._interval)

    def __enter__(self) -> "PeakMemoryWatcher":
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        self._thread.join()

    @property
    def peak_mb(self) -> float:
        return self._peak_bytes / (1024 * 1024)


def naive_load(path: Path, rows: int | None) -> int:
    """The wall, on purpose: pull the whole file into one DataFrame."""
    import pandas as pd  # imported late so startup memory is honest

    df = pd.read_csv(path, nrows=rows)
    # Touch the data so nothing is lazy: a trivial whole-column aggregate.
    _ = df["rating"].mean()
    return len(df)


def main() -> None:
    ap = argparse.ArgumentParser(description="Feel the memory wall.")
    ap.add_argument("ratings_csv", type=Path, help="path to MovieLens ratings.csv")
    ap.add_argument("--rows", type=int, default=None,
                    help="cap rows (use to sweep: try 4M, 8M, 16M, all)")
    args = ap.parse_args()

    if not args.ratings_csv.exists():
        raise SystemExit(f"not found: {args.ratings_csv} — see Lesson 1 'Get the data'")

    file_mb = args.ratings_csv.stat().st_size / (1024 * 1024)
    print(f"file on disk : {file_mb:,.0f} MB")
    print(f"rows         : {'ALL' if args.rows is None else f'{args.rows:,}'}")

    t0 = time.perf_counter()
    with PeakMemoryWatcher() as watcher:
        n = naive_load(args.ratings_csv, args.rows)
    elapsed = time.perf_counter() - t0

    print(f"rows loaded  : {n:,}")
    print(f"peak memory  : {watcher.peak_mb:,.0f} MB   <-- the wall")
    print(f"wall time    : {elapsed:,.1f} s")
    print()
    print("Now sweep --rows (4M, 8M, 16M, all) and plot peak vs rows.")
    print("Peak grows with input. That is the curve every later phase flattens.")


if __name__ == "__main__":
    main()
