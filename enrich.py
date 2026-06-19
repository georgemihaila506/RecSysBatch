"""enrich.py — the network-bound stage: fetch movie metadata concurrently.

This is asyncio's honest job (ADR-0001). In a local-disk batch there is nothing
to await — disk reads go to threads, CPU work goes to processes. So we add a real
network stage: enrich each unique movie (~87k in MovieLens 32M) with metadata from
a public API. Thousands of slow round-trips awaited concurrently on ONE thread is
exactly what asyncio is for.

Two fetch backends:
  * mock_fetch   — simulates a network round-trip with asyncio.sleep (no key, no
                   network). Teaches the mechanics; the mission allows simulated
                   latency for teaching.
  * aiohttp_fetch (in the experiment) — a real HTTP GET, to prove genuine
                   concurrent network I/O.

The Semaphore is the load-bearing primitive: it BOUNDS in-flight requests. Firing
87k requests at once exhausts sockets and gets you rate-limited/banned — uncapped
concurrency is a bug, not a feature.
"""

from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass


@dataclass
class Movie:
    movie_id: int
    title: str | None = None
    ok: bool = False
    error: str | None = None


async def mock_fetch(movie_id: int, mean: float = 0.30, jitter: float = 0.15) -> Movie:
    """Pretend to call a slow API: await a randomized delay, then return metadata.
    `await` yields the event loop during the 'wait', so other fetches overlap."""
    await asyncio.sleep(max(0.02, random.gauss(mean, jitter)))
    return Movie(movie_id, title=f"Movie {movie_id}", ok=True)


async def enrich_all(movie_ids, fetch, concurrency: int) -> list[Movie]:
    """Enrich every movie id concurrently, but never more than `concurrency` at
    once. One event loop, many awaits; the Semaphore caps the in-flight count."""
    sem = asyncio.Semaphore(concurrency)

    async def one(mid: int) -> Movie:
        async with sem:                 # block here when `concurrency` are in flight
            return await fetch(mid)

    tasks = [asyncio.create_task(one(m)) for m in movie_ids]
    return await asyncio.gather(*tasks)
