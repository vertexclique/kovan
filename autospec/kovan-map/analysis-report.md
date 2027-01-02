# Analysis report: kovan-map at db65b61

Phase 1 (code analysis) of the Specular run on this crate. The handoff is `modeling-brief.md`; this
file is the audit trail.

## Scope

All library code of `kovan-map/`: the chained `HashMap`, the `HopscotchMap`, the shims `sync.rs` and
`maybe_send.rs`. Of the core crate `kovan/` only what the maps rely on was read again (`Atomic::load`,
the birth and era arithmetic, retire, the drain points).

Category B (concurrent / lock-free): the code is atomic operations on shared words.

## What was read

| File | Lines | Read |
|------|-------|------|
| `kovan-map/src/lib.rs` | 91 | all |
| `kovan-map/src/sync.rs` | 52 | all |
| `kovan-map/src/maybe_send.rs` | 18 | all |
| `kovan-map/src/hashmap.rs` | 538 | all |
| `kovan-map/src/hashmap/node.rs` | 106 | all |
| `kovan-map/src/hashmap/walk.rs` | 208 | all |
| `kovan-map/src/hashmap/conditional.rs` | 390 | all |
| `kovan-map/src/hashmap/resize.rs` | 225 | all |
| `kovan-map/src/hashmap/table.rs` | 289 | all |
| `kovan-map/src/hashmap/iter.rs` | 329 | all |
| `kovan-map/src/hashmap/std_traits.rs` | 121 | all |
| `kovan-map/src/hopscotch.rs` | 575 | all |
| `kovan-map/src/hopscotch/table.rs` | 740 | all |
| `kovan-map/src/hopscotch/displace.rs` | 299 | all |
| `kovan-map/src/hopscotch/conditional.rs` | 385 | all |
| `kovan-map/src/hopscotch/resize.rs` | 230 | all |
| `kovan-map/src/hopscotch/iter.rs` | 389 | all |
| `kovan-map/src/hopscotch/std_traits.rs` | 117 | all |
| `kovan-map/src/hopscotch/pause.rs` | 77 | all (test-only stops) |
| `kovan-map/tests/*.rs`, `src/**/tests*` | | names and the parts on conditional writes, displacement, shrink and unwinding |
| `kovan/src/{atomic,guard,slot,reclaim,retired}.rs` | | the paths the maps call |

## Bug archaeology

- Commits that touch `kovan-map/`: 21, all subjects read, the fixes in depth: c1fb3d0 (#13, the chained map
  shrinks and resizes), 6d1d641 (#14, two entries in one hopscotch slot), c74747b (#16, the table proxy
  born too late), 6e40c5c (#17), 0f88841 (#24, release 0.1.21, every race known then in both maps),
  37adc87 (#25, release 0.1.22, the conditional writes), 6a0dd86 (#28, the threshold after a failed
  shrink), 2c45b0e (#41, release 0.2.1, bounds and a clone that panics in a resize), 4f5bb27 (#43),
  c1a6d10 (#49, release 0.2.4).
- `docs/REGRESSIONS.md`: R13, R14 and R15 are about the maps. R13 (a clone that panics during a resize)
  is the class of D-2 and D-7.
- Pull request #24 lists two known limits: more than 32 keys with one hash double the hopscotch table
  without end (D-8), and a walk of the chained map can yield a key once more when it is removed and
  inserted again meanwhile (documented on `iter`).
- GitHub issues: 4 in all (#50, #26, #23, #12); #12 (eviction and `force_remove`) is the one on this crate.
- `kovan-map` at `db65b61` and in 0.2.6 are the same files, so nothing found here comes from pull request
  #53.
- The repository's own models `proofs/tla/chained` (47 configurations) and `proofs/tla/hopscotch` (69) were read
  for what they leave out: a node's birth against the guard's era, user code under a guard or the latch,
  the latch taken before `pin()`, the first look of the hopscotch claims without a guard, the variance of the
  type.

## Findings

Thirteen suspected defects, D-1 to D-13, in the brief's ledger. Two of them were also found, by reading,
by the proof-coverage audit of this repository: D-2 is its F-7, D-13 its F-4. For each, the mechanism that
could have compensated and why it does not:

- D-1: `protect_load` raises the slot's era at every load, but the path has no load between the retire and
  the allocation. The node is not in the thread's own batch, so nothing else holds it. A chain whose snipped
  node had a successor loads again (`walk.rs:91`) and is safe. `insert`, `insert_if_absent`, `replace_if` and
  `compute` do not read the node after linking it. The hopscotch map clones the answer of `get_or_insert`
  after the link too (`hopscotch.rs:374`), but there no retire lies between an attempt's `pin()` and its
  allocation, so the new entry's birth is not ahead of the guard and kovan protects it.
- D-2: `landed` is called after the closure and nothing counts on unwind. The next resize sets the count
  right. The hopscotch map counts first (`hopscotch.rs:354-374`).
- D-3: no other field mentions `K` or `V`. `HopscotchMap` holds an `Atomic<Table<K, V>>`, which is invariant.
- D-4, D-5: the remove path gives the guard back first and retires after
  (`hopscotch/conditional.rs:339-342`), so the rule is known in the code; the claim, the replace, the resize and
  the clear do not follow it. On D-4 the second look under the guard is reached only after the first look missed.
  The retires under a guard or the latch (the replace, the clear, the old table) run a destructor only when a
  race inside kovan left something in the thread's cache: found by review, not reproduced.
- D-6: a destructor that inserts or removes does not wait (the new table is published), so only `clear` hangs.
- D-7: `Undo` is built after `pin()`. A resize that a write asks for runs after that write's own `pin()`, and the
  thread has an ID by then, so the resize path needs the ID to be lost in between; `clear` as a thread's first
  call reaches it directly.
- D-8: none. 32 equal hashes fit.
- D-9: a request that finds the current capacity equal to its target does nothing; any other difference is
  carried out. The content is right in every case.
- D-10: the insert goes on when the closure returns.
- D-11: kovan's `load` is sequentially consistent whatever order is named, so the reader's side is as strong as it
  can be. The claim's compare-exchange continues the release sequence of the store that freed the slot, so an
  insert that takes the slot hides nothing. A compute stores once more, plainly, after its claim, and has not
  acquired what the claim read: a lookup that reads that store learns of the compute's thread only. The memory
  models of x86-64, ARMv8, RISC-V and POWER forbid the outcome; the language's does not.
- D-12: a capacity that large cannot be allocated in any case; the result is a small map instead of a panic.
- D-13: none. The clear holds every home guard, so no writer meets the state; readers take no guard.

Checked and found right by reasoning (the models check them again): the snip and the step to the successor
without a reload; the check against the first node of a run of deleted nodes; freeze order and thaw order;
counts kept in the table a write landed in; answers of reads in a replaced table; the lookup's second look; the
order "bit, then link" of an insert and "link, bit and stamp, then unlink" of a move; the guards a resize keeps.
