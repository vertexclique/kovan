# Analysis report: kovan-queue at db65b61

Phase 1 (code analysis) of the Specular check of this crate. The handoff is
`modeling-brief.md`; this file is the audit trail.

## Scope

The library code of `kovan-queue/`: `ArrayQueue`, `SegQueue`, the disruptor and `utils`.
Category B (concurrent / lock-free). kovan's own reclamation is not analysed again: it is
taken as its documented contract (`kovan/src/atomic.rs`, `retired.rs`, `atom.rs`), and it was
checked under `autospec/kovan/`.

## What was read

| File | Lines | Read |
|------|-------|------|
| `kovan-queue/src/array_queue.rs` | 222 | all |
| `kovan-queue/src/seg_queue.rs` | 968 | all |
| `kovan-queue/src/disruptor.rs` | 864 | all |
| `kovan-queue/src/utils.rs`, `lib.rs` | 76, 66 | all |
| `kovan-queue/tests/*.rs` | 15 files | all |
| `kovan/src/atomic.rs`, `atom.rs`, `retired.rs`, `node.rs` | | the public API and its documentation |

## Bug archaeology

- Commits touching `kovan-queue`: 18, all subjects read. With a fix: `8f23270` (the segment
  queue made first in, first out), `e338638` (a walk only steps onto segments still reachable),
  `e9e75bd` (capacity 1 of `ArrayQueue`, issue #18), `2c45b0e` (0.2.1, the disruptor's sizes,
  panics and shutdown).
- `docs/REGRESSIONS.md` (18 entries, a file of the main worktree that git does not track): R5, R10
  and R11 are the disruptor's, R7 concerns the channel crate. All read.
- `CHANGELOG.md` 0.2.1 to 0.2.7: the same defects.
- GitHub issues of the repository: 4 (#50, #26, #23, #12); none names one of the findings below.
  A search for "disruptor", "is_full" and "ArrayQueue" finds pull requests #41, #44, #47, #53
  only.
- The repository's own model of `SegQueue` (`proofs/tla/segqueue`): its README was read for what it
  covers (walks are one step there, the claim and the swap of a pop are one step, `len` and
  `is_empty` are not in it). Its modules were not used for the models of this check.
- No model of `ArrayQueue` or of the disruptor exists in the repository.
- `diff -r` of the crate against the 0.2.6 tree: no difference. A defect in this crate's code
  predates this pull request.
- What no test covers: `is_full` beside other threads, a handler that panics, a barrier whose
  dependent sequencer is not its cursor, a panic inside `next`, a refused spawn in `start`, sizes
  above half the address space.

## Findings

Eleven suspected defects. Details and line references: the brief's scenarios and its ledger. Ten
came from reading the code; D-11 was found by the model checker afterwards and is added here.

- `ArrayQueue`: D-1 (`is_full` reads its two words in the wrong order).
- Disruptor, waits that never end: D-2 (a handler's panic), D-3 (a claim before a call that can
  panic), D-4 (an alert answered from the claims), D-5 (the blocking strategy sleeps on progress
  that nobody signals).
- Disruptor, other: D-6 (`start` failing half way), D-7 (memory safety rests on a safe trait), D-9
  (the blocking strategy spins while an event is being written), D-11 (without a consumer nothing
  keeps two producers apart).
- Sizes and drops: D-8 (a size that wraps to 0), D-10 (dropping a `SegQueue` needs a thread ID).

Each was checked for a compensating mechanism before it was recorded:

- D-1: nothing re-reads the head. For a thread that is the only producer, or the only consumer, the
  answer is right, because then one of the two words cannot move in the harmful direction.
- D-2: the join handles are only looked at in the producer's drop, and its result is ignored. No
  other code can see that a consumer ended.
- D-3: the drop guard of `Producer::publish` is made after `next` returned (`disruptor.rs:626-630`),
  so it does not cover a panic inside `next`. `start` itself pins on the thread that calls it, so
  the facade reaches this only when the producer moves to another thread.
- D-4: in the facade every claim is published before the drop alerts, except by D-3's path.
- D-5: the facade always makes barriers whose dependent and cursor are the same sequencer
  (`818-822`), so it is not affected. The raw types are public.
- D-6: none.
- D-7: with many producers the barrier checks every sequence against the availability record, so a
  handler never gets an unpublished event from an answer that is too high. Behind another consumer
  the record says nothing about that consumer, so there the answer does harm in both modes (found
  by the sweep of the model, after this report was first written). Publishing through the sequencer
  that the strategy was handed does harm in both modes too.
- D-8: in a build with overflow checks `next_power_of_two` panics, which is the right outcome.
- D-9: none. The spin ends when the event is published.
- D-10: the other crates' structures pin in their drops too; the project decided that `pin()` is the
  one place that panics when no ID is left.
- D-11: the facade has one `Producer`, whose `publish` takes `&mut self`, so it is not affected. In
  the raw API the write goes through an `unsafe` function that asks its caller for exclusive
  access; that a claim does not give it on such a ring is written nowhere.

## Not defects, checked

- A push or pop of `ArrayQueue` that finds its slot between another thread's claim and its stamp
  waits for that thread. The reference does the same, and the documentation promises nothing else.
- A sequence added to the gating list after publishing began is not moved to the cursor. The
  caller can set it (`Sequence::set`).
- `SegQueue::len` can answer 0 while a push that links a segment has not returned and `is_empty`
  answers false. Both are documented for a queue at rest only. The comment at `seg_queue.rs:885-886`
  describes an earlier design (a pop no longer passes a cell that no push claimed).
- `Sequencer::get_cursor` is documented as the highest published sequence; the many-producer one
  answers the highest claimed one, and the barrier corrects it. D-4 is where the difference matters.
- A producer that waits for the consumers holds a kovan guard while it waits
  (`disruptor.rs:114-125`), which keeps memory that others retire from being freed for as long.
- A value whose own drop panics while a queue is dropped leaks the values after it.
- A `Producer` dropped by its own handler's thread joins itself.
- Positions of `ArrayQueue` wrap after 2^31 pushes on a 32-bit target. The arithmetic is made for it;
  the model crosses the wrap.
- The pops of `SegQueue` never dereference the pointer that a failed `compare_exchange` returned.

## Where this crate leans on kovan's contract

Every operation of `SegQueue` but the empty answers, and `next` and `add_gating_sequences` of the
sequencers, pin. All guards of this crate are local variables of one call, so the findings about
guards kept in thread-locals (`autospec/kovan/confirmed-bugs.md`, entries 2 and 3) cannot start
here. Entry 1 (after a caught thread-ID panic a thread's later guards protect nothing) removes the
protection that `SegQueue`'s walks and the sequencers' list snapshots rest on, on that thread.
