"""Lesson 3 — how you cut the file decides whether the answer is correct.

  --mode undercount  Shard a sample two ways: OFFSET (cut every M rows, blind)
                     vs RANGE (cut on user boundaries). Count co-occurrence pairs
                     per shard and sum. Offset SILENTLY UNDER-COUNTS, because a
                     user split across two shards loses their cross-shard pairs.

  --mode guard       Feed deliberately out-of-order data to prepare_data.shard
                     and watch the monotonicity guard abort LOUD instead of
                     producing silently-wrong shards.

  --mode threadread  Read the shards in --out with a ThreadPoolExecutor (threads'
                     first real job: parallel disk I/O) and compare to serial.
                     "Faster is a measurement" — so we measure, we don't assume.

Run:
    python experiments/lesson03_sharding.py data/raw/ml-32m/ratings.csv --mode undercount --rows 2000000
    python experiments/lesson03_sharding.py data/raw/ml-32m/ratings.csv --mode guard
    python experiments/lesson03_sharding.py data/raw/ml-32m/ratings.csv --mode threadread --out data/shards
"""

from __future__ import annotations

import argparse
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from math import comb
from pathlib import Path

import numpy as np
import pandas as pd

# make the project-root prepare_data importable
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import prepare_data  # noqa: E402


# --------------------------------------------------------------------------- #
# co-occurrence metric: total unordered item pairs, summed over users
# a user who rated n distinct movies contributes C(n, 2) pairs
# --------------------------------------------------------------------------- #
def total_pairs(df: pd.DataFrame) -> int:
    per_user = df.groupby("userId")["movieId"].nunique()
    return int(sum(comb(int(n), 2) for n in per_user.values))


def offset_shards(df: pd.DataFrame, shard_rows: int):
    """Blind cut every shard_rows rows — ignores user identity."""
    for start in range(0, len(df), shard_rows):
        yield df.iloc[start:start + shard_rows]


def range_shards(df: pd.DataFrame, shard_rows: int):
    """Cut on user boundaries — each shard holds only complete users."""
    users = df["userId"].values
    n = len(df)
    start = 0
    while start < n:
        end = min(start + shard_rows, n)
        if end < n:
            end = int(np.searchsorted(users, users[end - 1], side="right"))
        yield df.iloc[start:end]
        start = end


def run_undercount(path: Path, rows: int | None, shard_rows: int) -> None:
    df = pd.read_csv(path, nrows=rows)
    truth = total_pairs(df)                                   # the whole, correct answer
    rng = sum(total_pairs(s) for s in range_shards(df, shard_rows))
    off = sum(total_pairs(s) for s in offset_shards(df, shard_rows))

    print(f"rows sampled     : {len(df):,}   shard size: {shard_rows:,} rows")
    print(f"ground truth     : {truth:,} pairs")
    print(f"RANGE-sharded sum: {rng:,} pairs   (match: {rng == truth})")
    print(f"OFFSET-sharded sum: {off:,} pairs  (deficit: {truth - off:,}  "
          f"= {100 * (truth - off) / truth:.2f}% LOST, silently)")
    print()
    print("The lost pairs are exactly the cross-shard pairs of every split user:")
    print("split a user's n movies into n1 | n2  ->  you keep C(n1,2)+C(n2,2),")
    print("you lose n1*n2.  No error is raised. The model is just quietly wrong.")


def run_guard(path: Path) -> None:
    # build a tiny OUT-OF-ORDER file: user 3 appears after user 5
    bad = pd.DataFrame({
        "userId":    [1, 1, 2, 5, 5, 3, 3],   # <-- 3 after 5: not non-decreasing
        "movieId":   [10, 11, 10, 12, 13, 10, 14],
        "rating":    [4.0] * 7,
        "timestamp": [0] * 7,
    })
    tmp = Path(path).with_name("_lesson03_out_of_order.csv")
    bad.to_csv(tmp, index=False)
    out = tmp.with_name("_lesson03_guard_shards")
    try:
        prepare_data.shard(tmp, out, target_rows=3, chunksize=4)
        print("NO GUARD FIRED — that would be a bug. (Did the guard get removed?)")
    except prepare_data.MonotonicityError as e:
        print("guard fired (correct):")
        print(f"  {e}")
        print()
        print("Without this, the out-of-order user would be scattered across shards")
        print("and silently under-counted. The guard converts that into a crash.")
    finally:
        tmp.unlink(missing_ok=True)


def _read_rows(p: Path) -> int:
    return len(pd.read_csv(p))


def run_threadread(out_dir: Path, workers: int) -> None:
    shards = sorted(out_dir.glob("shard_*.csv"))
    if not shards:
        raise SystemExit(f"no shards in {out_dir} — run prepare_data.py first")

    t0 = time.perf_counter()
    serial = sum(_read_rows(p) for p in shards)
    t_serial = time.perf_counter() - t0

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        threaded = sum(pool.map(_read_rows, shards))
    t_threaded = time.perf_counter() - t0

    print(f"shards           : {len(shards)}   rows: {serial:,}")
    print(f"serial read      : {t_serial:,.2f} s")
    print(f"threaded ({workers:>2}w)  : {t_threaded:,.2f} s   speedup: {t_serial / t_threaded:.2f}x")
    print()
    print("Threads overlap the I/O WAIT of many shard reads — the textbook")
    print("threads-for-disk-I/O case. The speedup depends on your disk and how")
    print("much time is parse (GIL-bound) vs wait. Measure it; don't assume it.")


def main() -> None:
    ap = argparse.ArgumentParser(description="Range-shard vs offset, the guard, and threaded reads.")
    ap.add_argument("ratings_csv", type=Path)
    ap.add_argument("--mode", choices=["undercount", "guard", "threadread"], default="undercount")
    ap.add_argument("--rows", type=int, default=2_000_000)
    ap.add_argument("--shard-rows", type=int, default=200_000)
    ap.add_argument("--out", type=Path, default=Path("data/shards"))
    ap.add_argument("--workers", type=int, default=8)
    args = ap.parse_args()

    if args.mode == "undercount":
        run_undercount(args.ratings_csv, args.rows, args.shard_rows)
    elif args.mode == "guard":
        run_guard(args.ratings_csv)
    else:
        run_threadread(args.out, args.workers)


if __name__ == "__main__":
    main()
