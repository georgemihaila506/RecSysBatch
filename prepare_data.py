"""prepare_data.py — one-time range-sharding of MovieLens ratings.csv by userId.

Cuts the sorted `ratings.csv` into many shards where every boundary falls
*between* users, so each shard is **independently whole**: a user's rows never
span two shards. That is the read-side precondition for correct partition->merge
co-occurrence (ADR-0003), and it is ADR-0004 made real.

Three guarantees:
  1. Whole users   — each shard holds only complete users (cut on user boundaries).
  2. Loud, not silent — a monotonicity guard aborts if userId ever decreases,
     turning a catastrophic silent under-count into an immediate crash.
  3. Bounded memory — streams in read_csv chunks; the buffer holds ~one shard,
     never the whole file.

Built ONCE as data prep; the nightly batch consumes shards, it does not rebuild
them (the dataset is static — ADR-0004).

Usage:
    python prepare_data.py data/raw/ml-32m/ratings.csv --out data/shards
    python prepare_data.py data/raw/ml-32m/ratings.csv --out data/shards --target-rows 1000000
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import numpy as np
import pandas as pd


class MonotonicityError(RuntimeError):
    """ratings.csv was not sorted by userId — refuse to shard silently-wrong."""


def _write_shard(df: pd.DataFrame, out_dir: Path, idx: int) -> int:
    df.to_csv(out_dir / f"shard_{idx:04d}.csv", index=False)
    return len(df)


def shard(ratings_csv: Path, out_dir: Path, target_rows: int, chunksize: int) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    buffer: pd.DataFrame | None = None
    global_last_user = -1
    shard_idx = 0
    total_rows = 0

    for chunk in pd.read_csv(ratings_csv, chunksize=chunksize):
        # --- monotonicity guard (ADR-0004): enforce sort order, don't hope for it
        if (chunk["userId"].diff() < 0).any() or int(chunk["userId"].iloc[0]) < global_last_user:
            raise MonotonicityError(
                "userId is not non-decreasing — ratings.csv must be sorted by userId. "
                "Aborting rather than silently under-counting cross-shard pairs."
            )
        global_last_user = int(chunk["userId"].iloc[-1])
        total_rows += len(chunk)

        buffer = chunk if buffer is None else pd.concat([buffer, chunk], ignore_index=True)

        # --- flush full shards, cutting ONLY on a user boundary ---
        while len(buffer) >= target_rows:
            users = buffer["userId"].values
            cut_user = users[target_rows - 1]
            # searchsorted: index just past the last row of cut_user (users is sorted)
            end = int(np.searchsorted(users, cut_user, side="right"))
            if end >= len(buffer):
                break  # cut_user may continue into the next chunk — wait for more
            _write_shard(buffer.iloc[:end], out_dir, shard_idx)
            shard_idx += 1
            buffer = buffer.iloc[end:].reset_index(drop=True)

    # EOF: whatever remains is, by definition, complete users
    if buffer is not None and len(buffer):
        _write_shard(buffer, out_dir, shard_idx)
        shard_idx += 1

    return {"shards": shard_idx, "rows": total_rows, "out": str(out_dir)}


def main() -> None:
    ap = argparse.ArgumentParser(description="Range-shard MovieLens ratings by userId.")
    ap.add_argument("ratings_csv", type=Path)
    ap.add_argument("--out", type=Path, default=Path("data/shards"))
    ap.add_argument("--target-rows", type=int, default=1_000_000,
                    help="approx rows per shard; the actual cut lands on a user boundary")
    ap.add_argument("--chunksize", type=int, default=500_000)
    args = ap.parse_args()

    if not args.ratings_csv.exists():
        raise SystemExit(f"not found: {args.ratings_csv} — see Lesson 1 'Get the data'")

    t0 = time.perf_counter()
    info = shard(args.ratings_csv, args.out, args.target_rows, args.chunksize)
    dt = time.perf_counter() - t0
    print(f"wrote {info['shards']} shards ({info['rows']:,} rows) to {info['out']}  in {dt:,.1f}s")
    print("each shard holds only complete users — safe to count pairs per shard and sum.")


if __name__ == "__main__":
    main()
