# Brief coverage

Where each entry of `../modeling-brief.md` shows up in the spec. The brief was written for the
code before the fixes (`8eba37a`); the model follows the code with them (`20b660f`), and keeps
what the code did before as switches (`Seeded`, `kovan_state.tla`). What each configuration
checks is read from the configuration files, not from memory.

## Scenarios (brief, section 2)

| Scenario | The code as it is | What the code did before | Notes |
|---|---|---|---|
| 1. A guard without a reservation | `MC_hunt_guard_exhaustion`, `MC_hunt_guard_exhaustion_free` (D-1); `MC_hunt_guard_exit`, `MC_hunt_guard_exit_retire` (D-2, D-3); `MC_hunt_guard_exit_late` (D-3); `MC_hunt_exit_forgotten`, `MC_hunt_exit_forgotten_free` (D-8) | `MC_seeded_pin_count_kept`, `MC_seeded_exit_ends_section`, `MC_seeded_exit_ends_section_late`, `MC_seeded_exit_drops_kept`, and the same four with `_free` | Each defect has one configuration for the state (a guard held with no active slot, or on a slot of a released ID) and one for the consequence (a free under that guard). |
| 2. State raised before a claim that can panic | `MC_hunt_guard_exhaustion` (the pin count); `MC_noid`, `MC_noid_late` (a retire, a flush and an exit without an ID, D-4, D-5); `MC_hunt_exit_exhaustion` (D-5); `MC_hunt_exit_noid_late` (D-7) | `MC_seeded_retire_claim_panics`, `MC_seeded_flush_claim_panics`, `MC_seeded_exit_claim_panics`, `MC_seeded_exit_stays_owed` | |
| 3. First use, the table and its pages | `MC_hunt_firstuse` (three threads), `MC_hunt_firstuse_scan` (two threads, a scan beside a page build); every trace of `../traces` | the seven `MC_seeded_*` of the first use | The page is written group by group as the code writes it. A scan beside three threads' first use is sampled by the walks. The other configurations start with the table and its pages built (`Built`). |
| 4. An ID handed from an exited thread to a new one, under a retire in flight | `MC_sim_handover`, `MC_sim`, `MC_sim_noid` (random walks); two threads: `MC_hunt_guard_exhaustion`, `MC_noid`, `MC_noid_late`, `MC_hunt_exit_noid_late` | | With three threads the exhaustive search does not end in ten minutes, so that case is sampled. With two threads and one ID, the ID one gives back is the one the other takes, beside its retires: searched to the end. |
| 5. The order of an exit, and sections that run during it | `MC_hunt_exit`, `MC`, `MC_hunt_guard_exit_retire`, `MC_hunt_exit_forgotten`, `MC_owed_exit`, `MC_owed_exit_beside` (D-9) | `MC_seeded_exit_inside`, `MC_seeded_exit_inside_id` | A destructor that the exit runs calls kovan (`DtorNodes`, `DtorLen`): it may pin, load, retire and flush, and keep a guard. |
| The claim once every ID was handed out (not in the brief: D-6) | `MC_hunt_id_stale`, `MC_hunt_id_shared`, `MC_hunt_id_apart`; `MC_hunt_id_words` for what is left of it | `MC_seeded_one_pass_claim` | |

`MC_sim` runs random walks over three threads with every operation, sections after the exit
and destructors that call kovan included, and larger limits, for depth and width the
exhaustive runs do not reach. Random walks find violations; they do not show that there is
none.

D-6 came from a configuration that was expected to pass: an early version of `MC_hunt_exit`
had as many IDs as threads and violated `NoPanic`. `MC_hunt_id_stale` is the small
configuration kept for it.

## Invariants (brief, section 5)

All are defined in `base.tla`. "Every" is every configuration but the seven that look for one
consequence of a defect and check that alone (`MC_seeded_*_free`, `MC_seeded_*_id`,
`MC_seeded_exit_ends_section_late`), and four that leave an invariant out by name in their
header, since it would stop the search at an earlier state than the one looked for.

| Invariant | Targets | Checked in | Shown to fail by |
|---|---|---|---|
| TableOne | Scenario 3 | every | `MC_seeded_table_store` |
| TableZeroUntilPublished | Scenario 3 (added: the table is made of zero bytes) | every | none, see below |
| PageWholeWhenPublished | Scenario 3 | every | `MC_seeded_page_store`, `MC_seeded_no_zero`, `MC_seeded_short_page` |
| PageBeforeId | Scenario 3, scans | every | `MC_seeded_id_before_page` |
| IdUnique | Scenarios 3, 4 | every | `MC_seeded_claim_stale`, `MC_seeded_fresh_store` |
| NoIdMissed | D-6 (added): a claim that found no ID was right | every | `MC_hunt_id_words` |
| SlotOwnerOnly | Scenarios 4, 5; D-8 | every | `MC_seeded_exit_drops_kept` |
| GuardImpliesActive | Scenario 1 | every | `MC_seeded_pin_count_kept`, `MC_seeded_exit_ends_section` |
| NoFreeUnderGuard | Scenarios 1, 4 | every | `MC_seeded_pin_count_kept_free`, `MC_seeded_exit_ends_section_free`, `MC_seeded_exit_drops_kept_free`, `MC_seeded_noid_frees` |
| PostExitGuardActive | Scenario 1, D-3 alone (added): a part of GuardImpliesActive | `MC_seeded_exit_ends_section_late` | the same |
| NoFreeUnderPostExitGuard | Scenario 1, D-3 alone (added): a part of NoFreeUnderGuard | `MC_seeded_exit_ends_section_late_free` | the same |
| FreedOnce | Scenario 4 | every | `MC_seeded_insert_uncounted` |
| NoLoss | Scenario 4; D-7 | every | `MC_seeded_exit_stays_owed`, `MC_seeded_noid_exit_skips` |
| FlushEmpties | Scenario 2, D-4 (added) | every | `MC_seeded_flush_claim_panics` |
| BirthNotAhead | the births of a thread with no ID (added) | every | `MC_seeded_noid_birth_ahead` |
| BirthFollows | the births of a thread with no ID (added) | every | `MC_seeded_noid_stale_birth` |
| ExitOutside | D-9 (added): the exit never starts inside a reclamation of its handle | every | `MC_seeded_exit_inside` |
| AdvanceHasId | D-9 (added): the consequence | every | `MC_seeded_exit_inside_id` |
| OwesNothing | the exit that is put off (added) | every | `MC_seeded_owed_exit_forgotten` |
| IdBack | Scenarios 1, 5 (D-2, D-8) | every | `MC_seeded_exit_drops_kept_id` |
| NoAbort | Scenario 2, D-5 (added) | every | `MC_seeded_exit_claim_panics` |
| NoPanic | D-6 (added) | the configurations with an ID for every thread | `MC_seeded_one_pass_claim` |
| OnlyPinPanics | D-4, D-5 (added) | those with fewer IDs than threads | `MC_seeded_retire_claim_panics` |

`Trace.cfg` enables the same invariants on every state of a validated trace, except the two
for D-3 alone and two that a trace may violate: `NoPanic` (the scenario `no_id` panics on
purpose) and `NoIdMissed` (what is left of D-6 is a behaviour of the code).

No liveness property (brief, section 5): the progress questions of this code are in the
helping path, which is out of scope.

## Model-checkable questions (brief, section 6.1)

| Question | Found | Configuration | Reachable in it |
|---|---|---|---|
| MC-1: a guard held while its slot is inactive | the code before: yes (D-1, D-2, D-3, D-8); the code as it is: no | `MC_hunt_guard_*`, `MC_hunt_exit_forgotten*`, `MC_noid*` | yes: one ID for two threads (D-1); `GuardPastExit = TRUE` (D-2, D-3); a destructor that keeps a guard (D-8) |
| MC-2: a scan reaches an ID whose page is not published, or a page that is not whole | no | `MC_hunt_firstuse_scan`, `MC_hunt_firstuse` | yes: a retirer's scan (`ScanReadMax`, `ScanFirst`) runs while the other thread builds the second page and claims its ID; a slot reached through a page that is not published sets `nullDeref` |
| MC-3: two live threads hold one ID | no | `MC_hunt_firstuse`, `MC_hunt_exit`, `MC_hunt_id_*` | yes: three threads claim fresh and released IDs at once; `MC_seeded_claim_stale` and `MC_seeded_fresh_store` show the invariant catches a double claim |
| MC-4: across an ID handover a node is lost or a batch freed under the new owner | no with two threads; no in random walks with three | `MC_noid`, `MC_noid_late`, `MC_hunt_guard_exhaustion`; `MC_sim_handover`, `MC_sim`, `MC_sim_noid` | yes: the one ID goes from a thread to the other beside its retires |
| MC-5: a section a destructor starts during an exit meets another owner of the ID | the code before: yes (D-8); the code as it is: no | `MC_hunt_exit_forgotten`, `MC_hunt_exit_forgotten_free` | yes: the destructor pins during the exit and may keep its guard; the other thread claims an ID |

## Checks of the checks

A passing invariant says something only if it can fail. Each `MC_seeded_*` configuration is
a passing one with one defect in the model, and has to violate the invariant named:

| Configuration | The passing one | Defect | Has to violate |
|---|---|---|---|
| `MC_seeded_pin_count_kept` | `MC_hunt_guard_exhaustion` | D-1: a pin that finds no ID leaves the pin count at 1 | GuardImpliesActive |
| `MC_seeded_pin_count_kept_free` | `MC_hunt_guard_exhaustion_free` | D-1, the consequence | NoFreeUnderGuard |
| `MC_seeded_exit_ends_section` | `MC_hunt_guard_exit` | D-2: the exit ends the section of a live guard | GuardImpliesActive |
| `MC_seeded_exit_ends_section_free` | `MC_hunt_guard_exit` | D-2, the consequence | NoFreeUnderGuard |
| `MC_seeded_exit_ends_section_late` | `MC_hunt_guard_exit_late` | D-3: the drop of a guard from before the exit ends a later section | PostExitGuardActive |
| `MC_seeded_exit_ends_section_late_free` | `MC_hunt_guard_exit` | D-3, the consequence | NoFreeUnderPostExitGuard |
| `MC_seeded_retire_claim_panics` | `MC_noid` | D-4: a retire with no ID panics | OnlyPinPanics |
| `MC_seeded_flush_claim_panics` | `MC_noid` | D-4: a flush with no ID panics and leaves later flushes doing nothing | FlushEmpties |
| `MC_seeded_exit_claim_panics` | `MC_hunt_exit_exhaustion` | D-5: an exit with no ID panics | NoAbort |
| `MC_seeded_one_pass_claim` | `MC_hunt_id_stale` | D-6: a claim gives up after one pass | NoPanic |
| `MC_seeded_exit_stays_owed` | `MC_hunt_exit_noid_late` | D-7: the exit leaves the handle marked as owing an exit | NoLoss |
| `MC_seeded_exit_drops_kept` | `MC_hunt_exit_forgotten` | D-8: the exit gives the ID back under a guard its destructor keeps | SlotOwnerOnly |
| `MC_seeded_exit_drops_kept_id` | `MC_hunt_exit_forgotten` | D-8, a consequence: the kept guard's drop takes an ID to leave a slot, and nothing gives it back | IdBack |
| `MC_seeded_exit_drops_kept_free` | `MC_hunt_exit_forgotten_free` | D-8, the consequence | NoFreeUnderGuard |
| `MC_seeded_exit_inside` | `MC_owed_exit` | D-9: the exit runs inside a flush or a retire of its thread | ExitOutside |
| `MC_seeded_exit_inside_id` | `MC_owed_exit`, a second thread added | D-9, the consequence: the flush goes on in the slots of an ID given back | AdvanceHasId |
| `MC_seeded_noid_exit_skips` | `MC_noid` | the exit of a thread with no ID does not place its batch | NoLoss |
| `MC_seeded_noid_frees` | `MC_noid` | the batch of a thread with no ID is freed and never placed in a slot | NoFreeUnderGuard |
| `MC_seeded_noid_stale_birth` | `MC_noid` | the births of a thread with no ID keep the epoch it first read | BirthFollows |
| `MC_seeded_noid_birth_ahead` | `MC_noid` | they take the epoch an advance would have made | BirthNotAhead |
| `MC_seeded_owed_exit_forgotten` | `MC_owed_exit` | the exit that a drop inside a reclamation put off never runs | OwesNothing |
| `MC_seeded_insert_uncounted` | `MC` | a node put in a live slot is not counted | FreedOnce |
| `MC_seeded_table_store` | `MC_hunt_firstuse` | the table is published by a plain store | TableOne |
| `MC_seeded_page_store` | `MC_hunt_firstuse` | a page is published by a plain store | PageWholeWhenPublished |
| `MC_seeded_no_zero` | `MC_hunt_firstuse` | a group's bytes are not zeroed | PageWholeWhenPublished |
| `MC_seeded_short_page` | `MC_hunt_firstuse` | the last group of a page is not written | PageWholeWhenPublished |
| `MC_seeded_id_before_page` | `MC_hunt_firstuse` | an ID is handed out before its page is published | PageBeforeId |
| `MC_seeded_claim_stale` | `MC_hunt_firstuse` | a released ID is taken without the fetch_and's check | IdUnique |
| `MC_seeded_fresh_store` | `MC_hunt_firstuse` | `next_tid` is stored, not compare-exchanged | IdUnique |

`TableZeroUntilPublished` has no seeded defect: in the model a table that is built is zero
bytes by definition (nothing writes to a private table), so the invariant only says that
no ID or page exists before a table is published. That the real table is zero bytes is
checked on the real bytes in every trace (`TableBuild`, `nonzero`), and a trace with that
observation changed is refused (`tamper.py`, `table-not-zero`).

## How the search is made smaller

- **Private steps first** (`LocalFirst`, `Private`, `MC.tla`). A step that commutes with every
  step of every other thread, and whose delay no invariant can see, is taken as soon as its
  thread is at it. The configurations with `.full` in `RESULTS.txt` search every interleaving
  instead, and find the same.
- **What an ended operation read** is overwritten with `DEAD` (`Forget`, `MC.tla`), so that
  states that differ in nothing else are one. No step reads it again. That was checked with
  other values in `DEAD`'s place. With a typed model value, which TLC refuses to compare with a
  number, a string, a set or a sequence, thirteen of the searches above end without an error
  (`BirthFollows` left out: it asks who claimed an ID last also where no claim was made). With
  `NULL`, `INV` or `EMPTY`, the model values a step compares a field with,
  `MC_hunt_exit_exhaustion` and `MC_hunt_id_stale` reach the same states. `Forget` is no step of
  the code, so `counterexamples/` leaves it out.
- **Limits.** Before its exit a thread starts each kind of operation a given number of times at
  most; from its exit on, a given number of operations of any kind (`PostLimit`). Every step
  inside an operation is unbounded.
- **Roles** (`Retirers`, `Givers`, `Late`, `MC.tla`): the threads that retire and flush, those
  that leave the retire of what they replaced to another, those that go on after their exit.
  Threads of one role are interchangeable (`Symm`).
- **Two hunts for the consequence of a defect** (`MC_seeded_exit_ends_section_late_free`,
  `MC_seeded_exit_inside_id`) also fix the order in which the threads run their operations, by a
  constraint (`RetirersLast`, `OthersInside`). A violation found that way is a behaviour of the
  model; had they found none, it would have said nothing.
- `SlotsPerPage`, `WordBits`, `RetireFreq` and `EpochFreq` are small (1 or 2); the traces are
  validated with the code's values (128, 64, 64 and 128).

## Changes from the brief

- The page's bytes: the brief left them out. The model has them at the grain of what a write
  does to a group (word pairs, help-state words, the bytes between), and the trace harness
  reads the real bytes.
- `in_reclaim`, destructors that call kovan and a retire after the exit is over: the brief left
  them out (3.2). The fixes rest on them, so the model has them.

## Not covered

- The helping slow path, helper slots and escalation (unreachable with fewer than 16 epoch
  advances inside one load or pin; the trace harness refuses a run that enters them).
- Memory orderings: the model is sequentially consistent.
- The `recycle` feature; a destructor that panics.
- A destructor that calls kovan inside the handle that a retire after the exit makes for itself
  (`retire_after_exit`).
- The crates other than `kovan` (map, channel, queue, stm, mvcc).
