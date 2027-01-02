# Analysis report: kovan core at 8eba37a

Phase 1 (code analysis) of the Specular run on this repository. The handoff is
`modeling-brief.md`; this file is the audit trail.

## Scope

The core crate `kovan/`, centred on the code pull request #53 changes (`slot.rs`, the comment in
`lib.rs`) and on the reclamation code that uses the slot table: ID claim and release, the
reservation of slot 0 (pin, load, drop), retire (scan and insert), traversal and free, the thread
exit and what runs after it. The other five crates of the workspace are not analysed here.

Category B (concurrent / lock-free): the code is atomic operations on shared words.

## What was read

| File | Lines | Read |
|------|-------|------|
| `kovan/src/slot.rs` | 866 | all |
| `kovan/src/guard.rs` | 2,223 | 83-342 and 423-736 in full; 1400-1650 and 1792-1971 in full; the code lines (comments left out) of 343-422, 940-981, 1139-1400, 1650-1792, 1985-2030, 2156-2223 |
| `kovan/src/reclaim.rs` | 394 | the code lines |
| `kovan/src/retired.rs` | 209 | the code lines |
| `kovan/src/lib.rs` | 199 | 1-80 |

Not read: `guard.rs:737-939` and `982-1138` (the helping slow path, left out of the model, see
the brief's 3.2), `atom.rs`, `atomic.rs`, `node.rs`, `recycle*`.

## Bug archaeology

- Commits touching `kovan/src`: 39. With a fix-like subject: 14, all listed and their subjects
  read; the ones on the table and the exit are b476d0b (this pull request), bc19d4a (0.2.5, the
  leave's era tag), c1a6d10 (0.2.4, reservations end with the outermost guard), 2c45b0e (0.2.1),
  b9a446c and 5ce18c2 (values retired by a thread that never pinned). Commits touching
  `slot.rs`: 18.
- The project's ledger of past defects (`docs/REGRESSIONS.md`, 18 entries): R1, R2, R16 and R17
  read in full. R17 is this pull request's own defect (the first use ran off a small stack).
  R1 and R2 are the two defects of code that runs after a thread's exit.
- GitHub issues: 4 in all (#50, #26, #23, #12), none on the core's correctness (a CI budget, a
  dependency on `std`, a queue drainer, map eviction); 0 read in depth, 0 referenced.
- Open pull requests: #53 (this one) and #44 (benchmarks).
- Hand-written TLA+ models exist (`proofs/tla/firstuse`, `proofs/tla/reclaim`). They were not
  read: the model built from this analysis is meant to be independent of them.

## Findings

Five suspected defects, none in the lines the pull request changes; all are in `guard.rs`, which
the pull request does not touch (`git diff 7355dc8..8eba37a -- kovan/src/guard.rs` is empty), so
they are in 0.2.6 too. Details and line references: the brief's Scenario 1 and 2 and its ledger.

- D-1, D-2, D-3: three paths on which a `Guard` exists while the thread's slot is inactive.
- D-4, D-5: handle state raised before an ID claim that can panic.

Each was checked for a compensating mechanism before it was recorded:

- D-1: nothing lowers `pin_count` but a guard's drop and the exit; no guard exists after the
  panic. The first load through a later guard does publish an era (`guard.rs:402`), but on a slot
  whose list word is still `INVPTR`, which a scan skips before it reads the era.
- D-2: the exit resets `cached_epoch` (`guard.rs:1870`) so that "a later pin ... must allocate a
  tid and enter before any load is protected"; a load through a guard made before the exit is
  not a pin.
- D-3: `unpin` saturates at 0 for a guard that outlived its handle (`guard.rs:443`), which covers
  the count at 0, not the count at 1 of another section.
- D-4, D-5: no unwind guard around either call.

Not a defect, checked: a claim that misses an ID released during its pass takes a fresh one
(`slot.rs:789-803`); the table grows by one ID, which is then recycled. At the maximum this turns
into the documented panic.

## For the first-use code (the pull request)

No suspected defect. The contracts it has to keep are the brief's Scenario 3, and the model
checks them: one table, a page whole when published, a page published before its first ID is
visible to a scan, IDs unique.
