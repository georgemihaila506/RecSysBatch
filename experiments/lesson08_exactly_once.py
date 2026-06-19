"""Lesson 8 — exactly-once aggregation across a crash.

Each shard contributes the same shared pair (0,1) once, plus a unique pair. So the
TRUTH for pair (0,1) is exactly `n_shards`. Any deviation is a counting bug.

  --mode doublecount  Naive resume: snapshot the MODEL only, no ledger. Crash, then
                      resume — with no record of which shards were merged, resume
                      re-merges shards already in the snapshot. (0,1) OVER-counts.

  --mode exactlyonce  Snapshot (model + ledger) atomically. Crash, then resume —
                      the ledger makes resume skip merged shards. (0,1) is exact,
                      and only the uncommitted (<= K) shards are re-done.

  --mode atomic       Show why the RENAME matters: a non-atomic write that crashes
                      midway corrupts the live snapshot; the atomic temp+rename
                      leaves the previous good snapshot intact.

Run:
    python experiments/lesson08_exactly_once.py --mode doublecount --shards 100 --crash-after 40
    python experiments/lesson08_exactly_once.py --mode exactlyonce --shards 100 --crash-after 40 --k 32
    python experiments/lesson08_exactly_once.py --mode atomic
"""

from __future__ import annotations

import argparse
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import checkpoint as C  # noqa: E402

SNAP = Path("data/_lesson08_snapshot.json")
SHARED = (0, 1)


def count_fn(shard_id: int) -> Counter:
    """Deterministic: every shard adds the shared pair once + a unique pair."""
    return Counter({SHARED: 1, (shard_id, shard_id): 1})


def truth(n_shards: int) -> int:
    return n_shards   # (0,1) appears exactly once per shard


def run_doublecount(n: int, crash_after: int, k: int) -> None:
    SNAP.unlink(missing_ok=True)
    shards = list(range(n))

    # NAIVE: a model-only snapshot, no ledger. We snapshot every k merges.
    model = Counter()
    merged = 0
    for s in shards:
        model.update(count_fn(s))
        merged += 1
        if merged % k == 0:
            SNAP.write_text(_dump_model_only(model))    # model only — no ledger!
        if merged == crash_after:
            break                                        # crash here

    # last model-only snapshot held the first (crash_after // k * k) shards
    committed = (crash_after // k) * k
    snap_model = _load_model_only(SNAP)

    # RESUME naively: no ledger, so we don't know we already did shards 0..committed-1.
    # A naive resume re-runs ALL shards on top of the snapshot.
    resumed = snap_model.copy()
    for s in shards:
        resumed.update(count_fn(s))

    print(f"shards           : {n}   crash after: {crash_after}   k: {k}")
    print(f"truth for (0,1)  : {truth(n)}")
    print(f"naive resume (0,1): {resumed[SHARED]}   OVER by {resumed[SHARED] - truth(n)}")
    print()
    print(f"The snapshot already contained {committed} shards, but with no ledger the")
    print(f"resume re-merged them on top — additive counts are NOT idempotent, so the")
    print(f"shared pair was double-counted. Silent over-count (Phase 1 was under-count).")
    SNAP.unlink(missing_ok=True)


def run_exactlyonce(n: int, crash_after: int, k: int) -> None:
    SNAP.unlink(missing_ok=True)
    shards = list(range(n))

    # RUN 1: crash mid-way (after `crash_after` merges this run)
    try:
        C.merge_with_resume(shards, count_fn, SNAP, k=k, crash_after=crash_after)
    except C.SimulatedCrash as e:
        _, ledger = C.load_snapshot(SNAP)
        print(f"RUN 1: {e}")
        print(f"       committed ledger has {len(ledger)} shards "
              f"(<= last multiple of k); uncommitted merges were in memory only.")

    # RUN 2: resume — skips ledgered shards, re-does only the uncommitted ones
    _, ledger_before = C.load_snapshot(SNAP)
    model, ledger = C.merge_with_resume(shards, count_fn, SNAP, k=k)
    redone = n - len(ledger_before) - (n - len(ledger))  # informational
    print(f"RUN 2: resumed from {len(ledger_before)} ledgered shards; "
          f"re-did only the {n - len(ledger_before)} not in the ledger.")
    print()
    print(f"shards           : {n}   crash after: {crash_after}   k: {k}")
    print(f"truth for (0,1)  : {truth(n)}")
    print(f"exactly-once (0,1): {model[SHARED]}   {'EXACT' if model[SHARED] == truth(n) else 'WRONG'}")
    print(f"final ledger size : {len(ledger)} (all shards, each merged once)")
    SNAP.unlink(missing_ok=True)


def run_atomic() -> None:
    SNAP.unlink(missing_ok=True)
    model_a = Counter({SHARED: 5, (7, 7): 1})
    ledger_a = {0, 1, 2, 3, 4}

    # 1) establish a good snapshot A (atomically)
    C.write_snapshot(SNAP, model_a, ledger_a)
    m, l = C.load_snapshot(SNAP)
    print(f"good snapshot A  : (0,1)={m[SHARED]}, ledger={sorted(l)}")

    # 2) NON-ATOMIC update that crashes midway -> live file corrupted
    try:
        C.write_nonatomic(SNAP, Counter({SHARED: 99}), {0, 1, 2}, crash_midway=True)
    except C.SimulatedCrash as e:
        print(f"non-atomic crash : {e}")
    try:
        C.load_snapshot(SNAP)
        print("  load: OK (unexpected)")
    except Exception as ex:
        print(f"  load now FAILS : {type(ex).__name__} — snapshot A was destroyed.")

    # 3) restore A, then ATOMIC update that crashes before the rename -> A survives
    C.write_snapshot(SNAP, model_a, ledger_a)
    try:
        C.write_snapshot(SNAP, Counter({SHARED: 99}), {0, 1, 2}, crash_before_replace=True)
    except C.SimulatedCrash as e:
        print(f"atomic crash     : {e}")
    m, l = C.load_snapshot(SNAP)
    print(f"  load still A   : (0,1)={m[SHARED]}, ledger={sorted(l)} — intact, no half-write.")
    print()
    print("Non-atomic write can leave a corrupt half-file. Temp+fsync+rename means a")
    print("crash leaves the OLD snapshot or the NEW one — never a broken in-between.")
    SNAP.unlink(missing_ok=True)


# --- tiny helpers for the deliberately-flawed naive model-only snapshot ---
def _dump_model_only(model: Counter) -> str:
    import json
    return json.dumps({C._key(k): v for k, v in model.items()})


def _load_model_only(path: Path) -> Counter:
    import json
    if not path.exists():
        return Counter()
    return Counter({C._unkey(k): v for k, v in json.loads(path.read_text()).items()})


def main() -> None:
    ap = argparse.ArgumentParser(description="Exactly-once resume & the double-count bug.")
    ap.add_argument("--mode", choices=["doublecount", "exactlyonce", "atomic"],
                    default="exactlyonce")
    ap.add_argument("--shards", type=int, default=100)
    ap.add_argument("--crash-after", type=int, default=40)
    ap.add_argument("--k", type=int, default=32)
    args = ap.parse_args()

    if args.mode == "doublecount":
        run_doublecount(args.shards, args.crash_after, args.k)
    elif args.mode == "exactlyonce":
        run_exactlyonce(args.shards, args.crash_after, args.k)
    else:
        run_atomic()


if __name__ == "__main__":
    main()
