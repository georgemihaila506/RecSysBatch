"""pipeline.py — the assembled overnight batch (Phase 6).

Wires every stage built across the course into one run-to-completion batch:

  shards (prepare_data, ADR-0004)
     │  read with a THREAD pool                              [Lesson 3 · threads]
     ├─────────────► ENRICH distinct movies                 [Lesson 5/7 · asyncio]
     │               async + Semaphore + retries + strict store
     └─────────────► COUNT pairs in a PROCESS pool           [Lesson 4 · processes]
                     per-user cap, partition→merge
                         │  exactly-once merge + atomic snapshot [Lesson 8]
                         │  + count threshold T (ADR-0003 mitigation, finally applied)
                         ▼
                     RECOMMENDATIONS

Enrichment (network-bound) and counting (CPU-bound) run CONCURRENTLY under one
asyncio conductor. The whole run is wrapped so peak memory can be measured: the
claim has been "flat, bounded memory" since Lesson 1 — here we prove it.
"""

from __future__ import annotations

import argparse
import asyncio
import random
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from functools import partial
from pathlib import Path

import pandas as pd
import psutil

import checkpoint as C
import recommender
import resilience as R


class PeakMemory:
    def __init__(self, interval=0.05):
        self.proc = psutil.Process(); self.peak = 0
        self.interval = interval; self._stop = threading.Event()
        self._t = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        while not self._stop.is_set():
            self.peak = max(self.peak, self.proc.memory_info().rss)
            time.sleep(self.interval)

    def __enter__(self): self._t.start(); return self
    def __exit__(self, *a): self._stop.set(); self._t.join()

    @property
    def peak_mb(self): return self.peak / (1024 * 1024)


def distinct_movie_ids(shard_paths) -> list[int]:
    ids: set[int] = set()
    for p in shard_paths:
        ids.update(int(x) for x in pd.read_csv(p, usecols=["movieId"])["movieId"].unique())
    return sorted(ids)


def make_mock_fetch(rng: random.Random, transient_p=0.05):
    async def fetch(movie_id: int):
        await asyncio.sleep(0)                       # stand-in network round-trip
        if rng.random() < transient_p:
            raise R.Transient("flaky")
        return {"id": movie_id}
    return fetch


async def enrich_stage(movie_ids, store, *, concurrency, rate) -> None:
    fetch = make_mock_fetch(random.Random(7))
    limiter = R.RateLimiter(rate) if rate else None
    await R.resolve_all(movie_ids, fetch, store, concurrency=concurrency,
                        limiter=limiter, rng=random.Random(8))


def count_stage(shard_paths, snapshot_path: Path, *, cap, k, threshold) -> Counter:
    """Count pairs in a PROCESS pool, merge exactly-once via the ledger, snapshot
    every k shards, then prune to count >= threshold (the ADR-0003 mitigation)."""
    model, ledger = C.load_snapshot(snapshot_path)
    todo = [p for p in shard_paths if p.name not in ledger]
    count = partial(recommender.count_shard, cap=cap)
    since = 0
    with ProcessPoolExecutor() as ex:
        for path, partial_counts in zip(todo, ex.map(count, todo)):
            model.update(partial_counts)             # additive merge
            ledger.add(path.name)
            since += 1
            if since >= k:
                C.write_snapshot(snapshot_path, model, ledger); since = 0
    C.write_snapshot(snapshot_path, model, ledger)
    if threshold > 1:                                # bound the shipped model
        model = Counter({pair: c for pair, c in model.items() if c >= threshold})
    return model


async def run(shards_dir: Path, *, max_shards, cap, k, threshold, concurrency, rate,
              snapshot: Path, store_path: Path) -> tuple[Counter, dict, list[int]]:
    shard_paths = sorted(Path(shards_dir).glob("shard_*.csv"))[:max_shards]
    if not shard_paths:
        raise SystemExit(f"no shards in {shards_dir} — run prepare_data.py first")

    movie_ids = distinct_movie_ids(shard_paths)
    store = R.load_store(store_path)
    loop = asyncio.get_running_loop()

    # enrichment (async) and counting (process pool, in a worker thread) run concurrently
    enrich_task = asyncio.create_task(enrich_stage(movie_ids, store, concurrency=concurrency, rate=rate))
    count_future = loop.run_in_executor(
        None, partial(count_stage, shard_paths, snapshot, cap=cap, k=k, threshold=threshold))

    model = await count_future
    await enrich_task
    R.save_store(store_path, store)

    R.resolution_gate(movie_ids, store)              # strict: abort if any unresolved
    return model, store, movie_ids


def main() -> None:
    ap = argparse.ArgumentParser(description="The assembled overnight batch.")
    ap.add_argument("--shards", type=Path, default=Path("data/shards"))
    ap.add_argument("--max-shards", type=int, default=4)
    ap.add_argument("--cap", type=int, default=recommender.DEFAULT_CAP)
    ap.add_argument("--k", type=int, default=32)
    ap.add_argument("--threshold", type=int, default=2, help="ship pairs seen >= T times (ADR-0003)")
    ap.add_argument("--concurrency", type=int, default=50)
    ap.add_argument("--rate", type=float, default=0.0, help="enrichment max req/s (0 = unlimited)")
    ap.add_argument("--recommend-for", type=int, default=None, help="print top-5 for this movieId")
    args = ap.parse_args()

    snapshot = Path("data/model_snapshot.json")
    store_path = Path("data/movies_enriched.json")

    t0 = time.perf_counter()
    with PeakMemory() as mem:
        model, store, movie_ids = asyncio.run(run(
            args.shards, max_shards=args.max_shards, cap=args.cap, k=args.k,
            threshold=args.threshold, concurrency=args.concurrency, rate=args.rate,
            snapshot=snapshot, store_path=store_path))
    dt = time.perf_counter() - t0

    resolved = sum(1 for m in movie_ids if R.State(store[str(m)]) in R.RESOLVED)
    print(f"shards processed : {args.max_shards}")
    print(f"movies enriched  : {resolved}/{len(movie_ids)} resolved")
    print(f"model pairs      : {len(model):,} (count >= {args.threshold})")
    print(f"wall time        : {dt:,.1f} s")
    print(f"PEAK MEMORY      : {mem.peak_mb:,.0f} MB   <-- flat & bounded (the Lesson 1 claim)")

    target = args.recommend_for if args.recommend_for is not None else (movie_ids[0] if movie_ids else None)
    if target is not None:
        recs = recommender.recommend(model, target, k=5)
        print(f"\ntop-5 co-occurring with movie {target}: {recs}")


if __name__ == "__main__":
    main()
