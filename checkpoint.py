"""checkpoint.py — exactly-once resume for the additive co-occurrence model (ADR-0005).

Co-occurrence counts are ADDITIVE, hence NOT idempotent: merging a shard twice
double-counts it (a silent over-count — the inverse of Phase 1's under-count). To
survive crashes with exactly-once aggregation we keep, together in one snapshot:

  * the model   — the merged co-occurrence counts so far, AND
  * the ledger  — the set of shard-ids already merged into that model.

The snapshot is published with an ATOMIC RENAME: write a temp file, fsync, then
os.replace() it over the live file. A crash leaves either the old snapshot or the
new one — never a half-merged file. On resume we load the snapshot and re-process
only shards NOT in its ledger (the shard-id is the idempotency token; the rename is
the commit point). Snapshots are taken every K shards, so a crash re-does at most K.
"""

from __future__ import annotations

import json
import os
from collections import Counter
from pathlib import Path


class SimulatedCrash(Exception):
    """Injected to model a process dying at a precise instant."""


def _key(pair: tuple[int, int]) -> str:
    return f"{pair[0]},{pair[1]}"


def _unkey(s: str) -> tuple[int, int]:
    a, b = s.split(",")
    return int(a), int(b)


def load_snapshot(path: Path) -> tuple[Counter, set]:
    if not path.exists():
        return Counter(), set()
    d = json.loads(path.read_text())
    model = Counter({_unkey(k): v for k, v in d["model"].items()})
    return model, set(d["ledger"])


def write_snapshot(path: Path, model: Counter, ledger: set, *,
                   crash_before_replace: bool = False) -> None:
    """Atomically publish (model + ledger). Temp + fsync + atomic rename."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w") as f:
        json.dump({"ledger": sorted(ledger),
                   "model": {_key(k): v for k, v in model.items()}}, f)
        f.flush()
        os.fsync(f.fileno())
    if crash_before_replace:
        raise SimulatedCrash("died after writing temp, before atomic rename")
    os.replace(tmp, path)            # atomic on Windows and POSIX: the commit point


def write_nonatomic(path: Path, model: Counter, ledger: set, *,
                    crash_midway: bool = False) -> None:
    """The WRONG way: write directly into the live file. A crash midway leaves a
    truncated, corrupt snapshot — the failure mode the atomic rename prevents."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as f:
        f.write('{"ledger": ' + json.dumps(sorted(ledger)) + ', "model": {')
        if crash_midway:
            raise SimulatedCrash("died mid-write: the live file is now half-written")
        f.write(",".join(f'"{_key(k)}": {v}' for k, v in model.items()))
        f.write("}}")


def merge_with_resume(shard_ids, count_fn, snapshot_path: Path, *,
                      k: int = 32, crash_after: int | None = None) -> tuple[Counter, set]:
    """Merge shards into the model exactly once, checkpointing every k shards.
    Resumes from the snapshot's ledger; optionally crashes after N new merges."""
    model, ledger = load_snapshot(snapshot_path)
    todo = [s for s in shard_ids if s not in ledger]    # resume = all_shards − ledger
    since_ckpt = 0
    merged_this_run = 0
    for shard in todo:
        model.update(count_fn(shard))                   # additive merge
        ledger.add(shard)
        since_ckpt += 1
        merged_this_run += 1
        if crash_after is not None and merged_this_run == crash_after:
            # crash BEFORE the next checkpoint: these merges are in memory, uncommitted
            raise SimulatedCrash(f"crashed after merging {merged_this_run} shards this run")
        if since_ckpt >= k:
            write_snapshot(snapshot_path, model, ledger)
            since_ckpt = 0
    write_snapshot(snapshot_path, model, ledger)         # final snapshot
    return model, ledger
