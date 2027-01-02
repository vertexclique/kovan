# autospec

Specular checks of the kovan crates, one directory a crate. Each holds what the check of
that crate produced: the code analysis, the TLA+ model and its configurations, the trace
harness and the recorded traces, the reproductions of what it confirmed, and the reports.
Start at a directory's `summary.md`.

| Directory | Crate |
|---|---|
| `kovan/` | `kovan`, the core (reclamation, guards, thread IDs, the first use) |
| `kovan-map/` | `kovan-map`, the chained `HashMap` and the `HopscotchMap` (writes, conditional operations, resizes, walks) |
| `kovan-stm/` | `kovan-stm`, the software transactional memory (variables, transactions, the commit) |
| `kovan-queue/` | `kovan-queue`: the bounded and the unbounded queue, the disruptor |
| `kovan-channel/` | `kovan-channel`, the channels (unbounded, bounded, rendezvous, `after` and `tick`), their wait lists and `select!` |
| `kovan-mvcc/` | `kovan-mvcc` (transactions: commit, rollback, the Serializable validation, the lock table, collection, external apply) |
