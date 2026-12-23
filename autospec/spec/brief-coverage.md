# Brief coverage

Where each entry of `../modeling-brief.md` shows up in the spec. The "enabled in" column is
read from the configuration files, not from memory.

## Scenarios (brief, section 2)

| Scenario | Configurations | Notes |
|---|---|---|
| 1. A guard without a reservation | `MC_hunt_guard_exhaustion`, `MC_hunt_guard_exhaustion_free` (D-1); `MC_hunt_guard_exit`, `MC_hunt_guard_exit_free` (D-2); `MC_hunt_guard_exit_late`, `MC_hunt_guard_exit_late_free` (D-3) | Each defect has one configuration for the state (a guard held with no active slot) and one for the consequence (a free under that guard). |
| 2. State raised before a claim that can panic | `MC_hunt_guard_exhaustion` (the pin count, D-1); `MC_hunt_exit_exhaustion` (the exit, D-5) | D-4 (`in_reclaim` left set by a flush) is not in the model: `in_reclaim` is left out (brief, 3.2). It is confirmed by reproduction only. |
| 3. First use, the table and its pages (the code the pull request changes) | `MC_hunt_firstuse` (three threads), `MC_hunt_firstuse_scan` (two threads, a scan beside a page build), `MC`; the seven `MC_seeded_*`; every trace of `../traces` | The page is written group by group as the code writes it. A scan beside three threads' first use is too large to search to its end in ten minutes; `MC_sim` samples it. |
| 4. An ID handed from an exited thread to a new one, under a retire in flight | `MC_sim_handover` (random walks) | Three threads are needed and their exhaustive search does not end in ten minutes, so this scenario is sampled, not searched to its end. The two-thread case (an ID taken again by a section after its thread's exit) is exhaustive in `MC_hunt_exit`, without a retire. |
| 5. The order of an exit, and sections that run during it | `MC_hunt_exit`, `MC`, `MC_hunt_exit_exhaustion`, `MC_hunt_id_stale` | `MC_hunt_exit` has sections after the exit and no retire; `MC` has an exit that submits a batch and no section after it. Both together (a section after the exit beside a retire) are sampled by `MC_sim` only. A section that a destructor starts while the exit frees a batch is not modeled: destructors that call kovan are left out (brief, 3.2). |

`MC_sim` runs random walks over three threads with every operation, sections after the exit
included, and larger limits, for depth and width the exhaustive runs do not reach. Random
walks find violations; they do not show that there is none.

One finding came from a configuration that was expected to pass: an early version of
`MC_hunt_exit` had as many IDs as threads and violated `NoPanic` (D-6, entry 6 of
`../confirmed-bugs.md`). `MC_hunt_id_stale` is the small configuration kept for it, and
`MC_hunt_exit` now has spare IDs.

## Invariants (brief, section 5)

| Invariant | Defined in | Targets | Enabled in |
|---|---|---|---|
| TableOne | `base.tla` | Scenario 3 | baseline, exit, exit_exhaustion, firstuse, firstuse_scan, guard_exhaustion, guard_exhaustion_free, guard_exit, guard_exit_free, id_stale, sim, sim_handover, the seven seeded |
| TableZeroUntilPublished | `base.tla` | Scenario 3 (added: the table is made of zero bytes) | baseline, exit, exit_exhaustion, firstuse, firstuse_scan, guard_exhaustion, guard_exhaustion_free, guard_exit, id_stale, sim, sim_handover, the seven seeded |
| PageWholeWhenPublished | `base.tla` | Scenario 3 | baseline, exit, exit_exhaustion, firstuse, firstuse_scan, guard_exhaustion, guard_exhaustion_free, guard_exit, guard_exit_free, id_stale, sim, sim_handover, the seven seeded |
| PageBeforeId | `base.tla` | Scenario 3, scans | baseline, exit, exit_exhaustion, firstuse, firstuse_scan, guard_exhaustion, guard_exhaustion_free, guard_exit, guard_exit_free, id_stale, sim, sim_handover, the seven seeded |
| IdUnique | `base.tla` | Scenarios 3, 4 | baseline, exit, exit_exhaustion, firstuse, firstuse_scan, guard_exhaustion, guard_exhaustion_free, guard_exit, guard_exit_free, id_stale, sim, sim_handover, the seven seeded |
| SlotOwnerOnly | `base.tla` | Scenarios 4, 5 | baseline, exit, exit_exhaustion, firstuse, firstuse_scan, guard_exhaustion, guard_exhaustion_free, guard_exit, guard_exit_free, id_stale, sim, sim_handover, the seven seeded |
| GuardImpliesActive | `base.tla` | Scenario 1 | baseline, exit, exit_exhaustion, firstuse, firstuse_scan, guard_exhaustion, guard_exit, id_stale, sim, sim_handover, the seven seeded |
| NoFreeUnderGuard | `base.tla` | Scenarios 1, 4 | baseline, exit, exit_exhaustion, firstuse, firstuse_scan, guard_exhaustion, guard_exhaustion_free, guard_exit, guard_exit_free, id_stale, sim, sim_handover, the seven seeded |
| PostExitGuardActive | `base.tla` | Scenario 1, D-3 alone (added) | guard_exit_late |
| NoFreeUnderPostExitGuard | `base.tla` | Scenario 1, D-3 alone (added) | guard_exit_late_free |
| FreedOnce | `base.tla` | Scenario 4 | baseline, exit, exit_exhaustion, firstuse, firstuse_scan, guard_exhaustion, guard_exhaustion_free, guard_exit, guard_exit_free, id_stale, sim, sim_handover, the seven seeded |
| NoLoss | `base.tla` | Scenario 4 | baseline, exit, exit_exhaustion, firstuse, firstuse_scan, guard_exhaustion, guard_exhaustion_free, guard_exit, guard_exit_free, id_stale, sim, sim_handover, the seven seeded |
| IdBack | `base.tla` | Scenario 1 (D-2) | baseline, exit, exit_exhaustion, firstuse, firstuse_scan, guard_exhaustion, guard_exhaustion_free, guard_exit, id_stale, sim, sim_handover, the seven seeded |
| NoAbort | `base.tla` | Scenario 2 (D-5) (added) | baseline, exit, exit_exhaustion, firstuse, firstuse_scan, guard_exhaustion, guard_exit, guard_exit_free, id_stale, sim, sim_handover, the seven seeded |
| NoPanic | `base.tla` | guard: the configuration hands out fewer IDs than it has (added) | baseline, exit, firstuse, firstuse_scan, guard_exit, guard_exit_free, id_stale, sim, the seven seeded |

`Trace.cfg` enables the same safety invariants on every state of a validated trace, except
the two at-rest ones (`NoLoss`, `IdBack`) and the two for D-3.

No liveness property (brief, section 5): the progress questions of this code are in the
helping path, which is out of scope.

## Model-checkable questions (brief, section 6.1)

| Question | Expected | Configuration | Reachable in it |
|---|---|---|---|
| MC-1: a guard held while its slot is inactive | violation (D-1, D-2, D-3) | the six `MC_hunt_guard_*` | yes: one ID for two threads (D-1); `GuardPastExit = TRUE` (D-2, D-3) |
| MC-2: a scan reaches an ID whose page is not published, or a page that is not whole | holds | `MC_hunt_firstuse_scan`, `MC`, `MC_hunt_firstuse` | yes: a retirer's scan (`ScanReadMax`, `ScanFirst`) runs while the other thread builds the second page and claims its ID; a slot reached through a page that is not published sets `nullDeref` |
| MC-3: two live threads hold one ID | holds | `MC_hunt_firstuse`, `MC_hunt_exit` | yes: three threads claim fresh and released IDs at once, with words of two bits; `MC_seeded_claim_stale` and `MC_seeded_fresh_store` show the invariant catches a double claim |
| MC-4: across an ID handover a node is lost or a batch freed under the new owner | no violation in random walks; not searched to its end | `MC_sim_handover`, `MC_sim` | yes, in walks: one retirer, two IDs on one page, three threads |
| MC-5: a section a destructor starts during an exit meets another owner of the ID | not checked | none | no: destructors that call kovan are not modeled. `SlotOwnerOnly` and `IdUnique` are checked for sections that start after the exit (`MC_hunt_exit`). |

## Checks of the checks

A passing invariant says something only if it can fail. Each invariant of the first use is
run against the first-use configuration with one defect planted in the model (`Seeded`,
`kovan_firstuse.tla`); each has to be violated:

| Configuration | Defect planted | Has to violate |
|---|---|---|
| `MC_seeded_table_store` | the table is published by a plain store | TableOne |
| `MC_seeded_page_store` | a page is published by a plain store | PageWholeWhenPublished |
| `MC_seeded_no_zero` | a group's bytes are not zeroed | PageWholeWhenPublished |
| `MC_seeded_short_page` | the last group of a page is not written | PageWholeWhenPublished |
| `MC_seeded_id_before_page` | an ID is handed out before its page is published | PageBeforeId |
| `MC_seeded_claim_stale` | a released ID is taken without the fetch_and's check | IdUnique |
| `MC_seeded_fresh_store` | `next_tid` is stored, not compare-exchanged | IdUnique |

`TableZeroUntilPublished` has no seeded defect: in the model a table that is built is zero
bytes by definition (nothing writes to a private table), so the invariant only says that
no ID or page exists before a table is published. That the real table is zero bytes is
checked on the real bytes in every trace (`TableBuild`, `nonzero`), and a trace with that
observation changed is refused (`tamper.py`, `table-not-zero`).

The guard and exit invariants have their checks in the confirmed defects: the
`MC_hunt_guard_*`, `MC_hunt_exit_exhaustion` and `MC_hunt_id_stale` configurations are
expected to violate them, and do.

## Changes from the brief, made while writing the spec

- The page's bytes: the brief left them out. They are what the pull request changes, so the
  model has them at the grain of what a write does to a group (word pairs, help-state words,
  the bytes between), and the trace harness reads the real bytes.
- Thread roles (`Retirers` in `MC.tla`) and per-thread operation limits bound the search;
  every step inside an operation is unbounded.
- `SlotsPerPage` and `WordBits` are small in the model-checking configurations (1 or 2);
  the traces are validated with the code's values (128 and 64).

## Not covered

- The helping slow path, helper slots and escalation (unreachable with fewer than 16 epoch
  advances inside one load or pin; the trace harness refuses a run that enters them).
- Memory orderings: the model is sequentially consistent.
- `in_reclaim`, destructors that call kovan, the `recycle` feature, a retire after the exit
  is over.
- The crates other than `kovan` (map, channel, queue, stm, mvcc).
