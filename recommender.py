"""recommender.py — the deliberately-dumb item-item co-occurrence model.

For every pair of movies a user rated, increment cooccur[(X, Y)]. "People who
rated X also rated Y." That's the whole model (ADR-0003) — kept dumb on purpose so
the focus stays on concurrency, not ML.

Two design facts that drive everything:
  * Co-occurrence is O(pairs), not O(ratings): a user with r movies makes C(r, 2)
    pairs, so a power-user with 5,000 ratings makes ~12.5M pairs. Unbounded, this
    re-creates the memory wall. We bound it with a PER-USER PAIR CAP.
  * Partial counts merge by ADDITION, which is associative + commutative — so
    partitions can be counted independently and summed in any order, with no
    shared state and no lock (the merge half of ADR-0003).
"""

from __future__ import annotations

import random
from collections import Counter
from itertools import combinations
from pathlib import Path

import pandas as pd

DEFAULT_CAP = 200  # max ratings per user considered; caps pairs at C(CAP, 2)


def capped_movie_ids(movie_ids, cap: int, rng: random.Random) -> list[int]:
    """Bound a single user's contribution: if they rated more than `cap` movies,
    sample `cap` of them. This tames the quadratic blow-up at the source."""
    ids = [int(x) for x in movie_ids]   # plain ints (pandas yields numpy int64)
    if len(ids) > cap:
        ids = rng.sample(ids, cap)
    return sorted(ids)  # sort so each unordered pair is keyed once, as (a, b) a<b


def count_user(movie_ids, cap: int, rng: random.Random, into: Counter) -> None:
    for a, b in combinations(capped_movie_ids(movie_ids, cap, rng), 2):
        into[(a, b)] += 1


def count_shard(path, cap: int = DEFAULT_CAP, seed: int = 0) -> Counter:
    """Count co-occurrence pairs for ONE shard into a PARTIAL count dict.

    A shard holds only complete users (ADR-0004), so per-user grouping here is
    correct — no cross-shard straddle. Returns a partial Counter to be merged."""
    rng = random.Random(seed)
    counter: Counter = Counter()
    df = pd.read_csv(path)
    for _uid, grp in df.groupby("userId", sort=False):
        count_user(grp["movieId"].values, cap, rng, counter)
    return counter


def merge(partials) -> Counter:
    """Element-wise add of partial count dicts. Order-independent: integer
    addition is associative + commutative, so no lock and no shared state."""
    total: Counter = Counter()
    for c in partials:
        total.update(c)  # Counter.update ADDS counts (not dict.update's overwrite)
    return total


def recommend(cooccur: Counter, movie: int, k: int = 5) -> list[tuple[int, int]]:
    """Top-k movies that co-occur most with `movie`. (O(pairs) scan — fine for a
    teaching-scale model; a real system would build a neighbour index.)"""
    scores: Counter = Counter()
    for (a, b), c in cooccur.items():
        if a == movie:
            scores[b] += c
        elif b == movie:
            scores[a] += c
    return scores.most_common(k)
