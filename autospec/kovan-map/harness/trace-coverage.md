Real coverage: 87/87 (100%)

## Actions

| Model | Action | Status | Driven and observed by | Reason |
|---|---|---|---|---|
| chained | WaitForResize | covered | `WaitForResize`, 6 times: clear, clone_panic, grow, late_write, shrink | |
| chained | FindTable | covered | `FindTable`, 1,098 times: churn, clear, clone_panic, conditional, grow, held, iterate, iterate_grow, late_grow, late_read, late_write, shrink | |
| chained | FindHead | covered | `FindHead`, 1,098 times: churn, clear, clone_panic, conditional, grow, held, iterate, iterate_grow, late_grow, late_read, late_write, shrink | |
| chained | FindNext | covered | `FindNext`, 786 times: churn, clear, clone_panic, conditional, grow, held, iterate, iterate_grow, late_read, late_write, shrink | |
| chained | FindSnip | covered | `FindSnip`, 250 times: conditional, held, shrink | |
| chained | FindRetire | covered | `FindRetire`, 4 times: conditional, held | |
| chained | Link | covered | `Link`, 640 times: churn, clear, clone_panic, conditional, grow, held, iterate, iterate_grow, late_grow, late_read, late_write, shrink | |
| chained | ReadOwn | covered | `ReadOwn`, 5 times: conditional, iterate | |
| chained | CountIn | covered | `CountIn`, 634 times: churn, clear, clone_panic, conditional, grow, held, iterate, iterate_grow, late_grow, late_read, late_write, shrink | |
| chained | MarkReplace | covered | `MarkReplace`, 22 times: churn, clear, clone_panic, conditional, grow, iterate_grow, late_write | |
| chained | MarkRemove | covered | `MarkRemove`, 70 times: churn, clear, clone_panic, conditional, held, iterate, late_read, late_write, shrink | |
| chained | CountOut | covered | `CountOut`, 97 times: churn, clear, clone_panic, conditional, grow, held, iterate, iterate_grow, late_read, late_write, shrink | |
| chained | Unlink | covered | `Unlink`, 123 times: churn, clear, clone_panic, conditional, grow, held, iterate, iterate_grow, late_read, late_write, shrink | |
| chained | UnlinkRetire | covered | `UnlinkRetire`, 118 times: churn, clear, clone_panic, conditional, grow, iterate, iterate_grow, late_read, late_write, shrink | |
| chained | HoldTake | covered | `HoldTake`, 55 times: churn, clone_panic, conditional, grow, held, iterate, iterate_grow, late_write, shrink | |
| chained | HeldRefuse | covered | `HeldRefuse`, 13 times: churn, conditional, grow, held, iterate, iterate_grow, shrink | |
| chained | HeldRemove | covered | `HeldWrite`, 30 times: churn, conditional, grow, iterate, iterate_grow, shrink | |
| chained | HeldReplace | covered | `HeldWrite`, 6 times: clone_panic, iterate, late_write | |
| chained | HeldLink | covered | `HeldWrite`, 2 times: grow, iterate | |
| chained | LookTable | covered | `LookTable`, 212 times: churn, clear, clone_panic, conditional, grow, held, iterate, iterate_grow, late_grow, late_read, late_write, shrink | |
| chained | LookHead | covered | `LookHead`, 212 times: churn, clear, clone_panic, conditional, grow, held, iterate, iterate_grow, late_grow, late_read, late_write, shrink | |
| chained | LookNext | covered | `LookNext`, 216 times: churn, clear, clone_panic, conditional, grow, held, iterate, iterate_grow, late_grow, late_read, late_write, shrink | |
| chained | LookCheck | covered | `Check`, 7 times: churn, held, late_read, late_write | |
| chained | IterTable | covered | `IterTable`, 32 times: churn, clear, clone_panic, conditional, grow, held, iterate, iterate_grow, late_grow, late_read, late_write, shrink | |
| chained | IterHead | covered | `IterHead`, 2,561 times: churn, clear, clone_panic, conditional, grow, held, iterate, iterate_grow, late_grow, late_read, late_write, shrink | |
| chained | IterNext | covered | `IterNext`, 657 times: churn, clear, clone_panic, conditional, grow, held, iterate, iterate_grow, late_grow, late_read, late_write, shrink | |
| chained | IterCheck | covered | `Check`, 3 times: held, late_read | |
| chained | ResizeLatch | covered | `ResizeLatch`, 25 times: clone_panic, grow, iterate_grow, late_grow, late_write, shrink | |
| chained | ClearLatch | covered | `ClearLatch`, 2 times: clear | |
| chained | ResizeTable | covered | `ResizeTable`, 18 times: clear, clone_panic, grow, iterate_grow, late_grow, late_write, shrink | |
| chained | FreezeLoad | covered | `FreezeLoad`, 2,246 times: clear, clone_panic, grow, iterate_grow, late_grow, late_write, shrink | |
| chained | FreezeCas | covered | `FreezeCas`, 2,246 times: clear, clone_panic, grow, iterate_grow, late_grow, late_write, shrink | |
| chained | Publish | covered | `Publish`, 16 times: clear, clone_panic, grow, iterate_grow, late_grow, late_write, shrink | |
| chained | TableRetire | covered | `TableRetire`, 16 times: clear, clone_panic, grow, iterate_grow, late_grow, late_write, shrink | |
| chained | Unlatch | covered | `Unlatch`, 18 times: clear, clone_panic, grow, iterate_grow, late_grow, late_write, shrink | |
| chained | UndoStep | covered | `Thaw`, 168 times: clone_panic | |
| chained | CloneFirst | excluded | | a suggested fix (`Fixed`), not in the code |
| chained | Revalidate | excluded | | a planted defect (`Seeded`) |
| chained | RetireEarly | excluded | | a planted defect (`Seeded`) |
| hopscotch | WriteWait | covered | `WriteWait`, 1,309 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | HomeTable | covered | `HomeTable`, 1,309 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | HomeLatch | covered | `HomeLatch`, 1,309 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | HomeCtl | covered | `GuardLoad`, 1,307 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | HomeCas | covered | `GuardCas`, 1,248 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | HomeScan | covered | `HomeScan`, 1,239 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | HomeRelease | covered | `Release`, 1,230 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | HeldRefuse | covered | `Release`, 9 times: churn, grow, iterate, iterate_grow, shrink | |
| hopscotch | HeldReplace | covered | `HeldReplace`, 43 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, late_move, late_write, reserved, shrink_fails | |
| hopscotch | ReplaceRetire | covered | `Retire`, 43 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, late_move, late_write, reserved, shrink_fails | |
| hopscotch | HeldUnlink | covered | `HeldUnlink`, 99 times: churn, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, late_read, late_write, shrink, shrink_fails | |
| hopscotch | CountOut | covered | `CountOut`, 99 times: churn, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, late_read, late_write, shrink, shrink_fails | |
| hopscotch | UnlinkRetire | covered | `Retire`, 99 times: churn, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, late_read, late_write, shrink, shrink_fails | |
| hopscotch | PlaceLook | covered | `Look`, 3,046 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | PlaceBit | covered | `PlaceBit`, 1,080 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | PlaceCas | covered | `PlaceCas`, 1,080 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | PlaceBack | covered | `PlaceBack`, 10 times: displace, displace_two, grow, reserved | |
| hopscotch | CountIn | covered | `CountIn`, 1,066 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | ReadOwn | covered | `ReadOwn`, 3 times: conditional | |
| hopscotch | ReservedFill | covered | `ReservedFill`, 6 times: clear, displace, grow, late_read, reserved | |
| hopscotch | ReservedDrop | covered | `ReservedDrop`, 4 times: clear, grow, iterate, shrink | |
| hopscotch | Probe | covered | `Look`, 56 times: displace, displace_two, iterate_moved, late_move, late_read, reserved | |
| hopscotch | MoveLoad | covered | `MoveLoad`, 44 times: displace, displace_two, iterate_moved, late_move, late_read, reserved | |
| hopscotch | MoveCtl | covered | `GuardLoad`, 24 times: displace, displace_two, iterate_moved, late_move, late_read, reserved | |
| hopscotch | MoveGuard | covered | `GuardCas`, 22 times: displace, displace_two, iterate_moved, late_move, late_read, reserved | |
| hopscotch | MoveSame | covered | `MoveSame`, 21 times: displace, displace_two, iterate_moved, late_move, late_read, reserved | |
| hopscotch | MoveLink | covered | `MoveLink`, 20 times: displace, displace_two, iterate_moved, late_move, late_read, reserved | |
| hopscotch | MoveStamp | covered | `MoveStamp`, 17 times: displace, displace_two, iterate_moved, late_move, late_read, reserved | |
| hopscotch | MoveFree | covered | `MoveFree`, 17 times: displace, displace_two, iterate_moved, late_move, late_read, reserved | |
| hopscotch | MoveRelease | covered | `Release`, 21 times: displace, displace_two, iterate_moved, late_move, late_read, reserved | |
| hopscotch | LookTable | covered | `LookTable`, 394 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | LookCtl | covered | `LookCtl`, 405 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | LookSlot | covered | `LookSlot`, 528 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | LookHit | covered | `LookHit`, 249 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | LookAgain | covered | `LookAgain`, 72 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_moved, late_read, late_write, shrink, shrink_fails | |
| hopscotch | IterTable | covered | `IterTable`, 44 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | IterSlot | covered | `IterSlot`, 5,120 times: churn, clear, clone_panic, conditional, displace, displace_two, grow, iterate, iterate_grow, iterate_moved, late_clear, late_grow, late_move, late_read, late_write, reserved, shrink, shrink_fails | |
| hopscotch | ResizeLatch | covered | `ResizeLatch`, 22 times: clone_panic, grow, iterate_grow, late_grow, late_write, shrink, shrink_fails | |
| hopscotch | ClearLatch | covered | `ClearLatch`, 3 times: clear, late_clear | |
| hopscotch | ResizeTable | covered | `ResizeTable`, 21 times: clear, clone_panic, grow, iterate_grow, late_clear, late_grow, late_write, shrink, shrink_fails | |
| hopscotch | HoldHome | covered | `HoldHome`, 2,112 times: clear, clone_panic, grow, iterate_grow, late_clear, late_grow, late_write, shrink, shrink_fails | |
| hopscotch | Copy | covered | `Copy`, `CopyPanic`, 18 times: clone_panic, grow, iterate_grow, late_grow, late_write, shrink, shrink_fails | |
| hopscotch | Publish | covered | `Publish`, 14 times: clone_panic, grow, iterate_grow, late_grow, late_write, shrink | |
| hopscotch | TableRetire | covered | `TableRetire`, 14 times: clone_panic, grow, iterate_grow, late_grow, late_write, shrink | |
| hopscotch | FailedShrink | covered | `FailedShrink`, 2 times: shrink_fails | |
| hopscotch | GiveHome | covered | `GiveHome`, 832 times: clear, clone_panic, late_clear, shrink_fails | |
| hopscotch | Unlatch | covered | `Unlatch`, 21 times: clear, clone_panic, grow, iterate_grow, late_clear, late_grow, late_write, shrink, shrink_fails | |
| hopscotch | ClearSlot | covered | `ClearSlot`, 288 times: clear, late_clear | |
| hopscotch | ClearRetire | covered | `Retire`, 18 times: clear, late_clear | |
| hopscotch | ClearBits | covered | `ClearBits`, 192 times: clear, late_clear | |
| hopscotch | ClearCount | covered | `ClearCount`, 3 times: clear, late_clear | |
| hopscotch | CountLate | excluded | | a planted defect (`Seeded`) |
| hopscotch | RetireEarly | excluded | | a planted defect (`Seeded`) |

## Unobservable Fields

| Field | Why no event shows it |
|---|---|
| `gh` (`abs`, `saw`, `bad`, `did`, `err` and the walks' records) | Ghost state of the invariants. It is computed from the matched steps and checked after each of them. |
| `pc`, and the parts of `loc` that only name the next step | Bookkeeping of the model. An event names the step itself. |
| The epoch a node is born in (D-1) | It is inside kovan, which has no hooks. `EpochMoves` is off in both `Trace.cfg`. |
| The moment kovan frees a node or a table | Also inside kovan. It shows only as an address that comes up again, which `Fresh` checks. |
| The tries of a wait: for the latch, and a resizer's for a held link or a held home | No field: the model waits in one step. The try that passes is recorded, the ones before it are not. |
| Memory order | A reading of the clock is a full fence, and both models have one order of all steps. |

## Bug-Relevant Paths

Scenario numbers are those of `../modeling-brief.md`, section 2. A name is a scenario of `README.md`; its
traces are `../traces/<map>/<name>-*.json`.

| Scenario or ledger row | Trace that reaches the trigger path | Reason if none |
|---|---|---|
| 1. A table replaced while writes, reads and walks run | Both maps: `late_write` (an append, a mark, an unlink, a hold and a walk each find a frozen link; a freeze loses its link to a write; hopscotch writes find the old home held for good), `grow`, `shrink`, `clear` (steps of others while the latch is held), `clone_panic` (the undo beside others). Hopscotch: `shrink_fails` | |
| 2. Conditional operations | `conditional`, `churn`, `iterate`: races of every kind of write on one key. Chained: `held` (a held link that others meet) | |
| 3. What a guard protects | `late_read`: chained, a lookup and a walk read nodes that were removed and retired since they loaded them; hopscotch, a lookup reads such an entry. `late_write`: hopscotch, two lookups go on in a retired table. `iterate_grow`: a walk does | |
| 4. Displacement and the lookups beside it | `late_read` (a lookup starts over because its key moved; one meets a reserved slot), `late_move` (the entry to move was written, the slot to move it to was taken), `displace`, `displace_two`, `iterate_moved`, `reserved` | |
| 5. User code inside a critical section | `clone_panic` (a clone in a resize's copy), `held`, `reserved`, `late_read`, `late_write` (a closure that runs with a link, a home or a slot held) | |
| 6. Iteration during mutation | `iterate`, `iterate_grow` (a walk whose table is replaced), `iterate_moved` (an entry met twice), `late_read` (chained: a walk whose place in the chain is gone), `clear` | |
| 7. The map's size | `grow`, `shrink`, `shrink_fails`, `late_grow` | |
| D-1 | none | It needs a retire that moves the epoch, which kovan does inside and no hook shows. `../repro/` has it. |
| D-2 | none | `CountExact`, which the trace check has on, would refuse the trace. `../repro/` has it. |
| D-8 | none | The insert does not end, so there is no trace of it. |
| D-9 | both maps: `late_grow` (the last of its three resizes replaces 256 buckets by 128) | |
| D-10 | `reserved`: the insert comes back to the reserved slot until the closure is done | |
| D-13 | `late_clear`: a `get` of key 65 answers none, and the walk after it yields the key | |
