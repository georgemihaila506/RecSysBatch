"""Lesson 4 — the O(pairs) wall, a real data race, and two ways to kill it.

  --mode scale      Show co-occurrence is O(pairs), not O(ratings): ratings vs
                    uncapped pairs vs capped pairs on a sample. Watch the per-user
                    cap tame the worst user's quadratic blow-up.

  --mode race       Many threads incrementing a SHARED counter dict. The
                    read-modify-write is not atomic, so updates are LOST — the
                    GIL does not save you. Then fix it two ways: a Lock (correct,
                    serialized) and partition->merge (correct, lock-free).

  --mode processes  Count pairs across real shards with a ProcessPoolExecutor
                    (CPU-bound work escaping the GIL). Separate processes share no
                    memory, so a race is impossible BY CONSTRUCTION — partition->
                    merge isn't a choice there, it's forced.

Run:
    python experiments/lesson04_race.py data/raw/ml-32m/ratings.csv --mode scale --rows 2000000
    python experiments/lesson04_race.py data/raw/ml-32m/ratings.csv --mode race
    python experiments/lesson04_race.py data/raw/ml-32m/ratings.csv --mode processes --out data/shards
"""

from __future__ import annotations

import argparse
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor, as_completed
from functools import partial
from math import comb
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import recommender  # noqa: E402


# --------------------------------------------------------------------------- #
# mode: scale — O(pairs) not O(ratings)
# --------------------------------------------------------------------------- #
def run_scale(path: Path, rows: int | None, cap: int) -> None:
    df = pd.read_csv(path, nrows=rows)
    per_user = df.groupby("userId")["movieId"].nunique()
    ratings = int(per_user.sum())
    uncapped = int(sum(comb(int(n), 2) for n in per_user.values))
    capped = int(sum(comb(min(int(n), cap), 2) for n in per_user.values))
    worst = int(per_user.max())

    print(f"users            : {len(per_user):,}")
    print(f"ratings (O(n))   : {ratings:,}")
    print(f"pairs UNcapped   : {uncapped:,}   <-- O(pairs): grows ~quadratically")
    print(f"pairs CAPPED@{cap:<4}: {capped:,}   ({100 * capped / uncapped:.1f}% of uncapped)")
    print(f"worst user       : {worst:,} ratings -> {comb(worst, 2):,} pairs alone")
    print(f"  capped to {cap}  -> {comb(min(worst, cap), 2):,} pairs")
    print()
    print("The full 87k x 87k matrix would be ~7.6B cells. The cap bounds the pairs")
    print("ANY ONE user contributes; ADR-0003 notes the distinct-pair SET is still a")
    print("residual risk (mitigation: top-K per movie / threshold T, deferred).")


# --------------------------------------------------------------------------- #
# mode: race — shared counter, lost updates, two fixes
# --------------------------------------------------------------------------- #
N_THREADS = 8
INCREMENTS = 100_000
N_KEYS = 8


def _unsafe(shared: dict, widen: bool) -> None:
    for i in range(INCREMENTS):
        k = i % N_KEYS
        tmp = shared[k]            # READ
        if widen:
            time.sleep(0)          # widen the window: force a switch point
        shared[k] = tmp + 1        # ...MODIFY-WRITE — another thread may have written between


def _locked(shared: dict, lock: threading.Lock) -> None:
    for i in range(INCREMENTS):
        k = i % N_KEYS
        with lock:                 # make read-modify-write atomic
            shared[k] += 1


def _partition() -> dict:
    local = {k: 0 for k in range(N_KEYS)}  # each thread owns its own dict
    for i in range(INCREMENTS):
        local[i % N_KEYS] += 1
    return local                   # nothing shared -> nothing to race


def run_race() -> None:
    expected = N_THREADS * INCREMENTS
    print(f"expected total   : {expected:,}   ({N_THREADS} threads x {INCREMENTS:,})")
    print()

    # 1) UNSAFE shared counter (window widened so the ever-present hazard is visible)
    old = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    shared = {k: 0 for k in range(N_KEYS)}
    threads = [threading.Thread(target=_unsafe, args=(shared, True)) for _ in range(N_THREADS)]
    t0 = time.perf_counter()
    for t in threads: t.start()
    for t in threads: t.join()
    sys.setswitchinterval(old)
    got = sum(shared.values())
    print(f"UNSAFE shared    : {got:,}   LOST {expected - got:,} updates "
          f"({100 * (expected - got) / expected:.1f}%)   [{time.perf_counter() - t0:.2f}s]")

    # 2) LOCK — correct, but serializes the hot section
    shared = {k: 0 for k in range(N_KEYS)}
    lock = threading.Lock()
    threads = [threading.Thread(target=_locked, args=(shared, lock)) for _ in range(N_THREADS)]
    t0 = time.perf_counter()
    for t in threads: t.start()
    for t in threads: t.join()
    print(f"LOCK             : {sum(shared.values()):,}   correct   "
          f"[{time.perf_counter() - t0:.2f}s]  (every increment serialized)")

    # 3) PARTITION -> MERGE — correct AND lock-free
    results: list[dict] = [None] * N_THREADS
    def worker(idx): results[idx] = _partition()
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(N_THREADS)]
    t0 = time.perf_counter()
    for t in threads: t.start()
    for t in threads: t.join()
    merged = {k: sum(r[k] for r in results) for k in range(N_KEYS)}
    print(f"PARTITION->MERGE : {sum(merged.values()):,}   correct   "
          f"[{time.perf_counter() - t0:.2f}s]  (no lock; each thread its own dict)")
    print()
    print("The GIL serializes BYTECODES, not your logical read-modify-write. It can")
    print("switch threads between the READ and the WRITE, so updates are lost. The")
    print("widen flag just makes the always-present hazard reliably visible.")


# --------------------------------------------------------------------------- #
# mode: processes — CPU pair-counting, no shared memory => no race possible
# --------------------------------------------------------------------------- #
def run_processes(out_dir: Path, cap: int, limit_shards: int | None, workers: int | None,
                  skip_serial: bool) -> None:
    shards = sorted(out_dir.glob("shard_*.csv"))
    if not shards:
        raise SystemExit(f"no shards in {out_dir} — run prepare_data.py first")
    total = len(shards)
    if limit_shards is not None:
        shards = shards[:limit_shards]

    count = partial(recommender.count_shard, cap=cap)
    print(f"shards used      : {len(shards)} of {total}   cap: {cap}   "
          f"workers: {workers or 'cpu_count'}")
    print("(O(pairs) counting is pure-Python and heavy; this is a DEMO on a subset.")
    print(" raise --limit-shards for more. Ctrl-C is safe — no shared state to corrupt.)")
    print()

    t_serial = None
    if not skip_serial:
        t0 = time.perf_counter()
        serial = Counter()
        for i, s in enumerate(shards, 1):
            serial.update(count(s))
            print(f"  serial  [{i}/{len(shards)}] {s.name}  "
                  f"{time.perf_counter() - t0:,.0f}s elapsed, {len(serial):,} pairs so far")
        t_serial = time.perf_counter() - t0
        print(f"serial count     : {t_serial:,.1f} s  ({len(serial):,} distinct pairs)")

    t0 = time.perf_counter()
    partials = []
    with ProcessPoolExecutor(max_workers=workers) as ex:
        futures = {ex.submit(count, s): s for s in shards}
        for done, fut in enumerate(as_completed(futures), 1):
            partials.append(fut.result())
            print(f"  parallel [{done}/{len(shards)}] {futures[fut].name} done  "
                  f"{time.perf_counter() - t0:,.0f}s elapsed")
    model = recommender.merge(partials)
    t_proc = time.perf_counter() - t0
    print(f"process pool     : {t_proc:,.1f} s  ({len(model):,} distinct pairs)")
    if t_serial is not None:
        print(f"speedup          : {t_serial / t_proc:.2f}x   "
              f"identical result: {model == serial}  (merge is order-independent)")
    print()
    print("Processes share no memory, so the shared-counter race CANNOT happen here.")
    print("Each worker returns a partial dict; we sum them. partition->merge isn't a")
    print("choice with processes — it's the only option, and that's the clean design.")
    print(f"NOTE: {len(model):,} distinct pairs is the ADR-0003 residual risk made real —")
    print("the cap bounds pairs PER USER, not the size of the union. Watch this grow.")


def main() -> None:
    ap = argparse.ArgumentParser(description="O(pairs), the race, and the two fixes.")
    ap.add_argument("ratings_csv", type=Path)
    ap.add_argument("--mode", choices=["scale", "race", "processes"], default="race")
    ap.add_argument("--rows", type=int, default=2_000_000)
    ap.add_argument("--cap", type=int, default=recommender.DEFAULT_CAP)
    ap.add_argument("--out", type=Path, default=Path("data/shards"))
    ap.add_argument("--limit-shards", type=int, default=4,
                    help="processes mode: count only the first N shards (default 4, a demo). "
                         "Pass a big number for the full run.")
    ap.add_argument("--workers", type=int, default=None,
                    help="processes mode: max worker processes (default os.cpu_count()). "
                         "Lower it if memory is tight — each worker holds a shard + counter.")
    ap.add_argument("--skip-serial", action="store_true",
                    help="processes mode: skip the single-threaded baseline (it does the "
                         "whole count a second time — skip it for large runs).")
    args = ap.parse_args()

    if args.mode == "scale":
        run_scale(args.ratings_csv, args.rows, args.cap)
    elif args.mode == "race":
        run_race()
    else:
        run_processes(args.out, args.cap, args.limit_shards, args.workers, args.skip_serial)


if __name__ == "__main__":
    main()
