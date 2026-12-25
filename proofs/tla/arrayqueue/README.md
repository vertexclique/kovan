# The array queue (`ArrayQueue.tla`)

One family of [kovan's TLA+ models](../README.md), which says how to run them.

## What is transcribed from the code

`kovan_queue::ArrayQueue` (`kovan-queue/src/array_queue.rs`) at the grain of its atomic steps:
the head and the tail position, and each slot's stamp and value.

- A position names a slot (the position modulo the capacity) and a lap; one lap of positions is
  twice the capacity, and a position at the end of the ring jumps to the next lap (`next_lap`).
- A push loads the tail and its slot's stamp. A stamp equal to the tail is a free slot: the push
  claims it by a compare-and-swap of the tail, writes the value and stores the stamp "occupied"
  (the position plus one). A stamp one lap back and occupied means the queue may be full: the
  push loads the head (behind a fence) and hands the value back if the head is one lap behind
  the tail, else starts over.
- A pop loads the head and its slot's stamp. A stamp "occupied" for the head is a value: the pop
  claims it by a compare-and-swap of the head, takes the value and stores the stamp "free for
  the next lap". A stamp equal to the head means the queue may be empty: the pop loads the tail
  and answers `None` if it equals the head, else starts over.
- `is_empty` loads the head, then the tail. `is_full` loads the tail, then the head.
- The drop of the queue pops until a pop answers `None`.

What is left out or folded, and why it changes nothing:

- A value is the number of the push that wrote it (the n-th claim of the tail): the code never
  compares values, so which push a pop's value came from is all there is to say about it.
- A fence and the load behind it are one step. Steps are sequentially consistent: the memory
  orders are not modelled here.
- Positions are counted modulo `Mod` (32 or 64 in the configurations, `usize::MAX + 1` in the
  code), and every configuration starts close enough to it to cross the wrap. No run pushes a
  whole turn of the positions during one call (half of `usize::MAX + 1` pushes: 2^63, or 2^31
  where `usize` has 32 bits), after which a thread that slept through it would find the
  position it knew: an assumption of `MC_ArrayQueue.tla`, not checked.
- The capacity is a power of two, as `new` makes it (`slots_for`, `utils.rs`); the rounding
  is arithmetic with tests of its own (the unit tests of `utils.rs`, and
  `kovan-queue/tests/disruptor_sizes.rs` for a size no power of two holds).
- The back-off between two tries is no step.

## Properties

- `SlotExclusive`: no two threads are about to access one slot's value at once (every access
  writes: a pop moves the value out).
- `ValueOfPosition`: the pop that claimed the n-th position takes what the push that claimed it
  wrote, so no value is torn, returned twice or out of order.
- `NeverOverFull`: the queue never holds more than its capacity.
- `PositionsInOrder`: head and tail are the positions of the claims made, across the wrap.
- `NothingLost`: with no operation running, the slots hold exactly the values pushed and not
  popped, each with the stamp that lets it be popped, and every other slot can be pushed to.
- `EmptyTruthful`, `FullTruthful`: a pop answers `None`, and a push hands its value back, only
  if the queue was empty, or full, at some moment of the call.
- `IsEmptyTruthful`, `IsFullTruthful`: `is_empty` and `is_full` answer what was the case at
  some moment of the call.
- `DropTakesAll`: the drop takes every value.
- `OpsFinish` (`AQ_live`, under weak fairness of every thread): every operation and the drop
  come to their end.

## Configurations

| configuration | scenario | result |
|---|---|---|
| `AQ_cap1` | capacity 1, three threads that push and pop, six operations each | pass |
| `AQ_cap2` | capacity 2, three threads that push and pop, five operations each | pass |
| `AQ_cap4` | capacity 4, two threads push six values each, one pops six times | pass |
| `AQ_four` | capacity 2, four threads, three operations each | pass |
| `AQ_weak` | capacity 1, `compare_exchange_weak` fails at any time although the value matches | pass |
| `AQ_is_empty` | `is_empty` beside two threads that push and pop | pass |
| `AQ_is_full` | `is_full` beside two threads that push and pop | pass |
| `AQ_live` | capacity 1, three threads, three operations each, weak fairness | `OpsFinish` holds |
| `AQ_mut_is_full_head_first` | 0.2.6: `is_full` loads the head before the tail | `IsFullTruthful` broken |
| `AQ_mut_old_lap` | a lap of one capacity, the scheme the code had before: with capacity 1 an occupied slot's stamp is the stamp of a slot free for the next lap | `NeverOverFull` broken |
| `AQ_mut_full_no_recheck` | a push answers "full" from the stamp alone | `FullTruthful` broken |
| `AQ_mut_empty_no_recheck` | a pop answers "empty" from the stamp alone | `EmptyTruthful` broken |
| `AQ_mut_tail_store` | the tail claimed by a plain store | `SlotExclusive` broken |
| `AQ_mut_head_store` | the head claimed by a plain store | `SlotExclusive` broken |
| `AQ_mut_stamp_first` | a push stores the stamp before it writes the value | `SlotExclusive` broken |
| `AQ_mut_stamp_first_value` | the same | `ValueOfPosition` broken |
| `AQ_mut_free_first` | a pop frees the slot before it takes the value | `SlotExclusive` broken |
| `AQ_mut_free_first_lost` | the same | `NothingLost` broken |
| `AQ_mut_no_jump` | a position that goes on by one at the end of the ring | `PositionsInOrder` broken |
| `AQ_mut_is_empty_order` | `is_empty` loads the tail before the head | `IsEmptyTruthful` broken |
| `AQ_mut_drop_one` | a drop that pops once | `DropTakesAll` broken |
| `AQ_mut_free_same_lap` | a pop frees its slot for the lap it is in, weak fairness | `OpsFinish` broken |

Every property has a mutation that breaks it, so none is a check that could never fail.

## Finding, and the fix

- **`is_full` answering "full" for a queue that never was** (`AQ_mut_is_full_head_first`).
  `is_full` loaded the head, then the tail, and compared them: a pop and a push between the two
  loads make the tail one lap ahead of the head that was read, in a queue that held one value
  less than its capacity throughout. Found by the Specular check of the queue
  (`autospec/kovan-queue`, D-1), present in 0.2.6. Fix: the tail first. The head only grows and
  the tail is never more than a lap ahead of it, so a tail one lap ahead of a head read after
  it had not moved when that head was read. `kovan-queue/tests/shuttle_array_queue.rs` holds
  the code to it.

## Code map

Lines of `kovan-queue/src/array_queue.rs`.

| action | lines |
|---|---|
| `Init` | 78-95 (`new`) |
| `PushLoadTail` | 108, 146 |
| `PushLoadStamp` | 113, 115, 132, 143 |
| `PushCas` | 116-125 |
| `PushValue` | 126-128 |
| `PushStamp` | 129-130 |
| `PushLoadHead` | 137-142 |
| `PopLoadHead` | 153, 190 |
| `PopLoadStamp` | 158, 160, 178, 187 |
| `PopCas` | 161-170 |
| `PopValue` | 171 |
| `PopStamp` | 174-176 |
| `PopLoadTail` | 181-186 |
| `IsEmptyFirst`, `IsEmptySecond` | 201, 202-203 |
| `IsFullFirst`, `IsFullSecond` | 216, 217-219 |
| `MCDrop` | 240-250 (and `Drain`, 226-230, when a destructor panics) |

This model began as the one the Specular check of the queue built from the code
(`autospec/kovan-queue/spec/array_queue.tla`, which stays as the record of the revision it
checked); here it follows the code as it is.

## TLC results

The run recorded in `tlc-run.txt` (8 workers for a passing configuration, one for a
violation, at low priority on a 16-core machine shared with other work): 22 of 22
configurations match `EXPECTED.txt`, in 406 s of TLC time. The largest are `AQ_four`
(12,198,618 distinct states, 213 s), `AQ_cap2` (4,294,720, 45 s), `AQ_cap1` (3,313,286, 40 s),
`AQ_cap4` (1,501,307, 16 s) and `AQ_weak` (1,251,464, 17 s). Each of the 14 mutations leaves
its counterexample in `<name>_counterexample.txt`.
