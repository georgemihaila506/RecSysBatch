# Architecture Decision Records — RecSysBatch

Each ADR records one design decision: its context, the decision, the consequences, and the
alternatives rejected. Produced during the June 2026 design grilling. See
[`../architecture.md`](../architecture.md) for how they fit together and
[`../glossary.md`](../glossary.md) for terms.

| # | Decision | Status |
|---|---|---|
| [0001](0001-asyncio-role-network-enrichment.md) | asyncio earns its place via a real network-enrichment stage | Accepted |
| [0002](0002-strict-completeness-incremental-batch.md) | Incremental batch with strict-on-transient completeness | Accepted |
| [0003](0003-cooccurrence-bounding-partition-merge.md) | Co-occurrence bounding via per-user pair cap + partition→merge | Accepted |
| [0004](0004-partition-by-user-range-shard.md) | Partition by userId via boundary-aligned range-sharding | Accepted |
| [0005](0005-checkpoint-resume-atomic-snapshot.md) | Resume via incremental merge + atomic (model+ledger) snapshot | Accepted |
| [0006](0006-graceful-shutdown-asymmetric-drain.md) | Graceful shutdown: asymmetric drain + two-stage Ctrl-C | Accepted |
