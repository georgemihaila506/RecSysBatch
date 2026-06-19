"""resilience.py — make the flaky network stage survivable (ADR-0002).

A real API over ~87k movies will time out, return 429/5xx, and 404. This module
turns that chaos into a small, legible state machine:

    unknown ──► enriched-ok            (success)
            ──► terminal-absent        (404 / dead mapping: resolved, never retried)
            ──► unresolved-after-retries (transient failures exhausted: BLOCKS the build)

Rules (ADR-0002):
  * Transient failures (429, timeout, 5xx, reset) → retry, bounded: 5 attempts,
    exponential backoff with jitter.
  * Terminal failures (404) → record as terminal-absent, count as RESOLVED, no retry.
  * Strict completeness on RESOLUTION: every movie must be resolved (ok OR absent)
    before the recommender builds. Any unresolved-after-retries → ABORT LOUD, no
    partial output. "Failed loudly at 9am, yesterday's model still serves" beats
    "silently wrong recommendations at 9am."

The enrichment STORE is the incremental state AND the resume checkpoint: resolved
movies are skipped next run; only stragglers are retried.
"""

from __future__ import annotations

import asyncio
import json
import random
from enum import Enum
from pathlib import Path


class State(str, Enum):
    UNKNOWN = "unknown"
    ENRICHED_OK = "enriched-ok"
    TERMINAL_ABSENT = "terminal-absent"
    UNRESOLVED = "unresolved-after-retries"


RESOLVED = frozenset({State.ENRICHED_OK, State.TERMINAL_ABSENT})


class Transient(Exception):
    """Retriable: 429 / timeout / 5xx / connection reset."""


class Terminal(Exception):
    """Not retriable: 404 / confirmed-dead mapping."""


class StrictAbort(Exception):
    """Raised when movies remain unresolved after retries — block the build."""


async def fetch_with_retries(fetch, movie_id, *, max_attempts=5, base=0.05, cap=1.0,
                             rng: random.Random | None = None) -> tuple[State, int]:
    """Resolve ONE movie to a terminal state. Returns (state, attempts_used)."""
    rng = rng or random
    for attempt in range(1, max_attempts + 1):
        try:
            await fetch(movie_id)
            return State.ENRICHED_OK, attempt
        except Terminal:
            return State.TERMINAL_ABSENT, attempt        # resolved; never retry
        except Transient:
            if attempt == max_attempts:
                return State.UNRESOLVED, attempt          # give up -> blocks build
            # exponential backoff with full jitter
            delay = min(cap, base * 2 ** (attempt - 1)) * (0.5 + rng.random())
            await asyncio.sleep(delay)
    return State.UNRESOLVED, max_attempts


class RateLimiter:
    """Cap the request RATE (not concurrency) by spacing acquisitions at least
    `1/rate` apart. The wait happens under a lock, so only one coroutine sleeps at
    a time — a separate knob from the Semaphore (concurrency) and queue (buffering)."""

    def __init__(self, rate_per_sec: float) -> None:
        self.min_interval = 1.0 / rate_per_sec
        self._next = 0.0
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        async with self._lock:
            now = asyncio.get_event_loop().time()
            wait = self._next - now
            if wait > 0:
                await asyncio.sleep(wait)
            self._next = max(now, self._next) + self.min_interval


async def resolve_all(movie_ids, fetch, store: dict, *, concurrency: int,
                      limiter: RateLimiter | None = None,
                      rng: random.Random | None = None) -> dict:
    """Resolve every movie, skipping any already RESOLVED in the store (incremental).
    Mutates and returns the store (state machine = the checkpoint)."""
    sem = asyncio.Semaphore(concurrency)
    store["_attempts"] = store.get("_attempts", 0)

    async def one(mid: int):
        if State(store.get(str(mid), State.UNKNOWN)) in RESOLVED:
            return mid, State(store[str(mid)]), 0       # incremental skip
        async with sem:
            if limiter is not None:
                await limiter.acquire()
            state, attempts = await fetch_with_retries(fetch, mid, rng=rng)
        return mid, state, attempts

    results = await asyncio.gather(*(one(m) for m in movie_ids))
    for mid, state, attempts in results:
        store[str(mid)] = state.value
        store["_attempts"] += attempts
    return store


def resolution_gate(movie_ids, store: dict) -> None:
    """Strict completeness: raise StrictAbort if any movie is not resolved."""
    pending = [m for m in movie_ids if State(store.get(str(m), State.UNKNOWN)) not in RESOLVED]
    if pending:
        raise StrictAbort(
            f"{len(pending)} movie(s) unresolved after retries (e.g. {pending[:5]}). "
            f"Aborting: no recommendations built on a hole. Resume to retry stragglers."
        )


def load_store(path: Path) -> dict:
    return json.loads(path.read_text()) if path.exists() else {}


def save_store(path: Path, store: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(store))   # real pipeline: parquet/SQLite; JSON here for clarity
