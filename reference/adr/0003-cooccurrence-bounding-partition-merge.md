# ADR 0003 — Co-occurrence bounding via per-user pair cap + partition-then-merge

- **Status:** Accepted, with one residual risk noted
- **Date:** 2026-06-18
- **Deciders:** George (learner), grilling session

## Context

The "easy" recommender is item-item co-occurrence: for every pair of movies rated by the
same user, increment `cooccur[X][Y]`. This is the project's central concurrency exercise
(shared mutable state, race demo, lock vs. partition-merge — mission lines 21, 36).

Scale trap: co-occurrence is **O(pairs)**, not O(ratings). A user with `r` ratings makes
`r²/2` pairs; power-users (thousands of ratings) each generate tens of millions of pairs.
The full 87k×87k matrix is ~7.6B cells — violates the bounded-memory mission.

## Decision

**Bound compute with a per-user pair cap (option i):** users with more than `N` ratings
have their pairs sampled/skipped down to `N`. This caps the pairs *any single user* can
contribute, taming the quadratic blow-up at the source. `N` is a tunable knob (start ~200).

**Aggregate via partition-then-merge, no lock:** each worker processes a partition of
users into a *partial* `cooccur` count dict. Merge = element-wise **addition** of partial
dicts. Because integer addition is associative + commutative, the merge is order-independent
and needs no shared state. The lock is only introduced *pedagogically* — to demonstrate the
race on a naively-shared counter — then discarded in favour of this merge.

## Consequences

- Clean merge story; the partition-merge alternative is provably lock-free here.
- The cap slightly biases against power-users; acceptable for a teaching recommender.

## Residual risk (accepted, with a mitigation on standby)

The per-user cap bounds **compute** (pairs per user) but **not the total distinct-pair set**
across all users. Even capped, the union of pairs over ~200k users can be a very large
sparse matrix — memory could still grow with the *diversity* of pairs, not just their count.

**Mitigation if the merged matrix is too big:** add a bound at *write* time —
**top-K neighbours per movie** (a bounded heap per movie) and/or **count threshold T**
(drop pairs seen < T times). These reduce the matrix to what a real item-item recommender
ships. Deferred until measurement shows it's needed (don't pre-optimize).

## Alternatives rejected

- **Top-K per movie as the primary bound (ii)** — bounds memory directly but has a merge
  trap (naively merging two top-K lists loses counts); more code than needed up front.
- **Count threshold T (iii)** — chicken-and-egg: T can't be chosen until after counting.
