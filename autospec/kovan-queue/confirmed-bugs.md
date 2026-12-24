# Confirmed defects: kovan-queue at db65b61 (the base of pull request #54)

Eleven defects. `kovan-queue/src` is byte for byte the same in 0.2.6, and all eleven reproduce the
same way on kovan 0.2.6 (`7355dc8`), so none comes from pull request #53 or #54. None is in the push or
pop of `ArrayQueue` or `SegQueue`, and none is in the disruptor's claim, gate and publish as
long as no call panics, every claim is published and a consumer is registered; what was checked
there is in `summary.md`. One is in `ArrayQueue::is_full`, one in the drop of `SegQueue`, one in the
sizes of `ArrayQueue` and of the ring, eight in the disruptor.

Setup of every reproduction: Amazon Linux 2023 (Linux 6.18.56-125.164.amzn2023.x86_64, AMD EPYC
7R13), rustc 1.99.1 (58cf8f9c3 2026-10-13), `--release` (no overflow checks), the crate
`autospec/kovan-queue/repro` and, for entry 1, `repro/shuttle` inside it. The tests depend on
`kovan` and `kovan-queue` by path and use only their public API; no source is changed and no delay
is added to the code under test. A test asserts what the crate documents and fails on the defect;
a control (`control_*`, or the first half of a test) does the same without the trigger and passes.
Every test was run 20 times on each of the two trees; a count such as 20/20 holds for both unless
it says otherwise, and a number in an output that differs from run to run is given as the least
and the most of all runs (`4..6`). Those are 40, and 80 for entries 2 and 4, whose tests were run
again after a change to them. Counts of all runs: `repro/results/tally.txt`; what Miri says about
entries 7 and 11: `repro/results/miri.txt`. Model-checking results: `spec/RESULTS.txt`; the
counterexamples, one line a step: `spec/counterexamples/`.

The suggested fixes fit together: with all of them the disruptor's model holds (`DR_fixed_all`,
`DR_fixed_all_chain`, `DR_live_fixed_all`, and the second part of `spec/SWEEP.txt`, but for the two
remarks under entries 4 and 5 and the events that a consumer behind a panicked one no longer
gets). Two need another one beside them: the fix of entry 9 that of entry 4, and with many
producers a way to repair entry 2 that of entry 4 or 11, as the entry says.

They are untested, but for one trial, made to see that the reproductions can serve as regression
tests: a private copy of the crate with all of them in it (for entry 2 the first way; for entry
10 a read without a guard, added to the copy of `kovan`). There every test of `repro/` passes in
20 of 20 runs. The crate's own tests pass there too, in one run each: 66 in a release and in a
debug build, 9 with the `shuttle` feature. That copy was not reviewed or measured and is not kept
here.

Prior reports, searched for every entry: the repository's 4 issues and 50 pull requests
(titles and bodies, by the terms of the entry), the regression ledger `docs/REGRESSIONS.md` (18
entries), `CHANGELOG.md`, the comments and the tests of `kovan-queue/`. Limit: review threads
were not searched. No text reports one of these eleven.

Entries 1 and 2 are also F-2 and F-3 of the proof-coverage audit made beside this check
(`docs/plans/proofs-coverage.md`, section 7), which found them by small searches and did not run the
code. What it adds in passing to F-3 (a failed spawn in `start`) is entry 6; its F-8 (destructors
that pin) covers entry 10.

Entries 3, 6 (second way) and 10 start from kovan's panic "exceeded maximum thread count
(65536)", which comes when every thread ID is in use at once. kovan means that panic to be
caught (`kovan/src/slot.rs:804-805`: "so the counter stays valid if the assert panics and is
caught by `catch_unwind`").

---

## Entry 1: ArrayQueue::is_full answers yes for a queue that was not full at any moment of the call

- **Finding ID**: D-1
- **Source**: MC (`spec/AQ_hunt_is_full.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-queue/src/array_queue.rs:201-206`

### Impact

A caller that asks `is_full` while other threads push and pop can be told "full" although the
queue had room at every moment of the call. Nothing in the queue is damaged: `push` and `pop`
do not use `is_full`, and the next call can answer right. The harm is what the caller does with
the answer: a producer that drops or redirects an item when the queue is full does so with room
in the queue.

### Trigger scenario

1. A queue of capacity 2 holds one element.
2. A thread calls `is_full` and loads the head.
3. Before it loads the tail, another thread pops and then pushes. The queue never held more than
   one element, but the tail is now one ring ahead of the head that was loaded.
4. `is_full` compares the new tail with the old head and answers yes.

How typical: any use of `is_full` beside other threads. The tail has to advance by exactly the
number of free slots between two adjacent loads. For a queue of a few slots that happens in
normal running (between once in 1,800 and once in 1.1 million calls in the measured runs); for a
large one the asking thread has to be held up between the two loads while others pass the rest of
the ring.

### Root cause

The two loads are not one moment, and this order cannot be repaired by the comparison:

```rust
let head = self.head.load(Ordering::SeqCst);
let tail = self.tail.load(Ordering::SeqCst);
// Full when tail is exactly one lap ahead of head.
tail == head.wrapping_add(self.one_lap)
```

The head only grows and the tail is never more than one ring ahead of it. With the tail loaded
first, `tail == head + one_lap` at the second load means that the queue is full at that
moment. With the head loaded first it means nothing. `is_empty` (194-198) has the order that is
right for its own question.

### Reproduction

Two crates, no source modification: `repro/shuttle/tests/test_bug1_every_schedule.rs` runs the
crate's own code (its `shuttle` feature) through every interleaving of the question with a `pop` and
a `push` of one other thread, and `repro/tests/test_bug1_is_full.rs` asks beside a real thread:

```
cd autospec/kovan-queue/repro/shuttle && cargo test --release
cd autospec/kovan-queue/repro && cargo test --release --test test_bug1_is_full
```

| Method | Reproduced |
|---|---|
| Every schedule of two threads (deterministic) | 20/20: 8 of the 55 schedules answer yes |
| Public API, real threads | 20/20 |

Observed, in every run on both trees:

```
is_full answered yes for a queue that never was full: {false: 47, true: 8}
is_full answered yes 175..110191 times in 200000000 calls
is_full answered yes for a queue that never was full
```

Expected: no yes at all. The one thread that changes the queue holds it at one element or less.

Controls, 20/20 pass:

- `ArrayQueue::is_empty`, the mirror question, is right: asked of a queue that always holds one
  element it says no in all 55 schedules and in 200 million calls. (`ArrayQueue` has no `len`.)
- `SegQueue::is_empty` is right too: no in all 91 schedules.
- `is_full` says yes for a full queue and no for one with room when nobody else is there, and
  both when the queue is full at some moments of the call.

`SegQueue::len` has the same pattern, the front read before the back: of a queue that never held
more than one element it says 2 in 16 of 91 schedules. Its documentation calls it "an
approximation in concurrent scenarios", so this is not an entry; the reason given there
(elements that come and go after the length was read) does not cover it.

In the model: `AQ_hunt_is_full` violates `IsFullTruthful` (an answer of yes with no full moment
since the call began) in 18 steps.

### Suggested fix

Load the tail first, then the head, as the reference implementation of this scheme does
(crossbeam-queue 0.3, `ArrayQueue::is_full`). In the model that order holds (`AQ_fixed_is_full`,
search complete). For callers nothing changes but the wrong yes: a yes then means that the queue
was full when the head was read. Untested but for the trial described at the top.

### Supporting evidence

- Developer intent: the comment says when a queue is full, not why the two loads may be
  compared. No test asks `is_full` beside another thread.
- Level 0 (public API). No higher level was needed.

---

## Entry 2: After an event handler panics, publish never returns once the ring is full

- **Finding ID**: D-2
- **Source**: MC (`spec/DR_hunt_handler_panic.cfg`, `spec/DR_hunt_live_handler_panic.cfg`); first
  seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-queue/src/disruptor.rs:686-710` (`run`), `:122-125` and `:212-215` (the gate),
  `:647` (the join)

### Impact

One panic in one handler stops the whole disruptor. The panicking handler's thread ends, the
sequence it had reached goes on gating the ring, and as soon as the ring is full `publish`
waits for it for good, using a whole processor. The wait looks at no alert, and the `Producer`
cannot be dropped, because the call borrows it. Handlers beside the one that
panicked get nothing more either, and neither does a consumer behind it (raw API). Only the end
of the process helps. If the ring does not fill up, the producer's drop returns and says nothing
about the panic.

### Trigger scenario

1. A disruptor with any wait strategy and one or more handlers.
2. A handler panics at an event.
3. The producer publishes as many more events as the ring has slots (1024 by default).
4. The next `publish` does not return.

How typical: a handler is the user's code, and a panic there is an ordinary way for it to fail.
No timing is needed. With `panic = "abort"` the process ends at step 2 instead.

### Root cause

`run` has nothing that acts when the handler unwinds. The thread ends, and its sequence stays
where the last whole batch left it:

```rust
self.handler.on_event(event, next_sequence as u64, next_sequence == available_sequence);
...
self.sequence.set(available_sequence);
```

The producer's gate waits for the least of the sequences in its list, and has no other way out:

```rust
while wrap_point > min_gating_sequence {
    thread::yield_now();
    min_gating_sequence = min_seq(gating_sequences);
}
```

The drop throws the panic away: `let _ = h.join();` (647). The mirror case, a panic in the
closure of `publish`, is handled and documented (604-610, entry R11 of the regression ledger):
"one claimed and never published would stop them, and once the ring wrapped, every producer".

### Reproduction

`autospec/kovan-queue/repro/tests/test_bug2_handler_panic.rs`, no source modification:

```
cd autospec/kovan-queue/repro && cargo test --release --test test_bug2_handler_panic
```

| Method | Reproduced |
|---|---|
| Public API, the ring fills up: `publish` does not return | 20/20 |
| Public API, the ring has room: nobody is told of the panic | 20/20 |

The handler panics on purpose, so no timing is needed. First test: a ring of 4 slots, two
handlers, the second panics at event 3; 100 events are published. Second test: a ring of 8 slots,
the second handler panics at event 1; 3 events, then the drop. Observed, in every run on both
trees:

```
in the next 3s the publisher used 2.94..3.01s of processor time and 0 calls returned
4..6 of 100 publishes returned, the other handler got 4..6 events
publish did not return after a handler panicked

the other handler got 3 of 3 events
a handler panicked, and neither publish nor the drop said so
```

Before those 3 seconds the test had waited 3 seconds for the publisher to end. Expected:
`publish` returns, or reports that a consumer is gone.

Control: the same with no panic returns from 100 of 100 calls and from the drop. 20/20 pass.

In the model: `DR_hunt_handler_panic` reaches a producer that waits for a consumer that has
ended (`NoDeadGate`, 21 steps); `DR_hunt_live_handler_panic` violates the
progress property (`AllDone`).

### Suggested fix

What a handler's panic should do to the pipeline is a decision for the maintainer. Four ways,
untested but for the trial of the first (see the top):

| Way | What changes for callers | What it needs |
|---|---|---|
| Stop. The consumer's end is recorded when `run` unwinds; a `publish` that has to wait looks at that and panics; the drop passes the handler's panic on | `publish` can panic (it returns nothing, so it has no other way to report; a `try_publish` could be added). The other handlers get every event published up to there, those behind the ended consumer up to where it got. Nothing is lost unseen | With many producers the fix of entry 4, because such a `publish` has claimed already |
| Skip. `run` catches the panic and goes on with the next event | The handler is called again after it panicked, with the state it left behind. The event counts as handled, for the consumers behind too. Only the panic hook is told, unless the drop passes it on | `std::panic::catch_unwind`, so it cannot be had in a build without std |
| Go on without it. The gate leaves out a consumer that has ended | The other handlers get every event, this one none any more. Nobody is told, unless the drop does | With many producers the fix of entry 11. A consumer behind the ended one has to end too. Not safe in a chain where only a later stage gates |
| Document it | A handler must not panic; one that does still hangs the producer | Nothing |

The first way is the one that fits every arrangement of consumers. It costs nothing while no
producer has to wait, because the record is read in the wait loop only. The record can be a flag
beside the value in `Sequence`, whose cache line has room for it, set by a guard in `run` that a
normal end disarms: no public item changes, and neither part needs std. The drop must not pass a
panic on while its own thread unwinds. In the model:

- Stop: `DR_fixed_handler_panic_stop`, `DR_fixed_handler_panic_stop_multi` and, in a chain where
  only the last consumer gates, `DR_fixed_handler_panic_stop_chain` hold;
  `DR_live_fixed_handler_panic_stop` shows that every call ends. Every combination of
  `spec/SWEEP.txt`, second part, has this fix.
- Skip: to the other threads the consumer looks as if the handler had returned, so the
  configurations without a fault are the check of it.
- Go on without it: holds with one producer and consumers side by side (`DR_fixed_handler_panic`),
  and with many together with the fix of entry 11 (`DR_fixed_handler_panic_multi`). Without that
  fix two producers write one slot once every consumer has ended (`DR_hunt_skip_dead_alone`). In a
  chain, the consumer behind the ended one waits for good and still gates
  (`DR_hunt_live_skip_dead_chain`), and if the ended one was the only gate, the producer writes
  what the one in front still reads (`DR_hunt_skip_dead_last_gate`).
- Storing `i64::MAX` as the ended consumer's sequence would be wrong: a consumer behind it would
  read slots that nobody published.

### Supporting evidence

- Developer intent: the panic of a publisher's closure is handled, that of a handler is
  mentioned nowhere. `kovan-queue/tests/disruptor_panic.rs` covers the closure only.
- Level 0 (public API). No higher level was needed.

---

## Entry 3: A publish that panics for want of a thread ID loses its claimed slot

- **Finding ID**: D-3
- **Source**: MC (`spec/DR_hunt_claim_panic_single.cfg`, `spec/DR_hunt_claim_panic_multi.cfg`,
  `spec/DR_hunt_live_claim_panic.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-queue/src/disruptor.rs:107-114` (one producer), `:199-204` (many)

### Impact

`publish` panics after it has claimed its sequence, and nobody ever publishes that sequence.
With the single-producer sequencer the next `publish` hands the handlers one event that nobody
wrote: the slot's old content, that is the event of one ring before, handled a second time, or
the value the factory made. With the many-producer sequencer no handler gets past the lost
sequence: later events are never handled and the producer's drop never returns. Neither
recovers.

### Trigger scenario

1. Every one of kovan's 65,536 thread IDs is in use.
2. A thread that has none calls `publish`. The sequencer claims the sequence, then loads the
   list of gating sequences; that load pins, and kovan panics.
3. The caller catches the panic. The producer goes on being used, by this thread or another.

How typical: rare. It takes 65,536 threads in kovan at once, or as many IDs kept for good, and a
caller that catches the panic and keeps the producer.

### Root cause

Both sequencers claim first and load after (107-114, and 199-204 with a `fetch_add`):

```rust
let next = self.next_sequence.get() + 1;
self.next_sequence.set(next);

let wrap_point = next - self.buffer_size as i64;
...
let gating_guard = self.gating_sequences.load();
```

`Producer::publish` makes the value that publishes on unwinding only after `next` has returned
(626-630), so it does not cover a panic inside `next`. Its own documentation says what follows:
"the consumers read every sequence in order, so one claimed and never published would stop
them".

### Reproduction

`autospec/kovan-queue/repro/tests/test_bug3_lost_claim_one_producer.rs` and
`test_bug3_lost_claim_many_producers.rs`, no source modification:

```
cd autospec/kovan-queue/repro && cargo test --release --no-fail-fast \
  --test test_bug3_lost_claim_one_producer --test test_bug3_lost_claim_many_producers
```

| Method | Reproduced |
|---|---|
| Public API (one producer) | 20/20 |
| Public API (many producers) | 20/20 |

Each publishes 1, then 2 on a thread that gets no ID and catches the panic, then 3. Observed,
in every run on both trees:

```
kovan: exceeded maximum thread count (65536)
published: [1, 3]; the handler got: [1, 0, 3]                                    (one producer)
published: [1, 3]; the handler got: [1]; the drop returned: false            (many producers)
```

Expected: `[1, 3]`, and a drop that returns.

Control, the first half of each test: the same calls with IDs left give `[1, 2, 3]` and the drop
returns. It passed in all runs.

In the model: `OnlyPublished` is violated in 13 steps (one producer),
`AlertStops` in 17 (many); `DR_hunt_live_claim_panic` violates the
progress property.

### Suggested fix

Load the list before the claim, in both `next`: the panic then comes before anything is claimed.
The list can then be older than the claim. Only a consumer that is added with
`add_gating_sequences` while producers run could notice, and such a consumer can be missed today
too, by a producer that has just loaded the list. In the model this holds
(`DR_fixed_claim_panic_single`, `DR_fixed_claim_panic_multi`, search complete). Untested but for
the trial described at the top.

### Supporting evidence

- Developer intent: the documentation of `publish` (604-610) shows that a claim without a publish
  is meant not to happen.
- This is one of the places where the crate depends on kovan's thread-ID panic. The core check's
  finding D-1 (after such a caught panic the thread's later guards protect nothing) makes it
  worse until it is fixed: on that thread, a list that `next` reads later is not protected
  against a concurrent `add_gating_sequences`. It is not reported again here.
- Level 0 (public API). No higher level was needed.

---

## Entry 4: With the many-producer sequencer, an alerted consumer never stops behind a sequence that is never published

- **Finding ID**: D-4
- **Source**: MC (`spec/DR_hunt_alert_multi.cfg`, `spec/DR_hunt_live_alert.cfg`); first seen in code
  review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-queue/src/disruptor.rs:226-228`, `:283-290`

### Impact

`ProcessingSequenceBarrier::alert` is how a consumer is stopped. If one sequence was claimed and
is never published, the alerted consumer runs on for good at full speed, and a join of its
thread never returns. This is also what keeps the producer's drop from returning in entry 3.

### Trigger scenario

1. A ring with the many-producer sequencer, used through its own API: `RingBuffer::next`, a write,
   `RingBuffer::publish`.
2. A producer thread claims a sequence and does not publish it: it returns early, or it panics
   between the two calls.
3. The owner alerts the consumer's barrier and joins its thread.

How typical: through the facade every claim is published, except by entry 3. Users of the raw
ring have to pair the two calls by hand; `RingBuffer::next` is a safe function that can simply be
called without the other.

### Root cause

`Sequencer::get_cursor` is documented as the "highest published sequence" (53). The many-producer
sequencer answers with the highest claimed one (227):

```rust
self.claim_sequence.load(Ordering::Relaxed)
```

`after_alert` takes that for events that are left (284-286) and answers `Ok`. The barrier then
looks for what is really published, finds nothing at the sequence asked for and answers the one
before it (244-245). `run` has nothing to handle, does not see an error, and asks again.

### Reproduction

`autospec/kovan-queue/repro/tests/test_bug4_claim_given_up.rs`, no source modification:

```
cd autospec/kovan-queue/repro && cargo test --release --test test_bug4_claim_given_up
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 |

One event is published, one more sequence is claimed and given up, the barrier is alerted.
Observed, in every run on both trees:

```
the alerted consumer runs on: it used 2.97..3.01s of processor time in the next 3s
stopped: false; it handled 1 of 1 published events
```

Before those 3 seconds the test had waited 3 seconds for the consumer to end. Expected: it
handles the one event and stops.

Controls: with the second sequence published the consumer handles both and stops; with the
single-producer sequencer it stops although the claim was given up. 20/20 pass.

In the model: `AlertStops` is violated in 34 steps; `DR_hunt_live_alert`
violates the progress property.

### Suggested fix

Let `after_alert` answer from what is published: `Ok` only if
`get_highest_published_sequence(sequence, dependent.get_cursor())` is at least `sequence`, else
the alert. A consumer then stops at the gap, with every event before it handled. In the model
this holds (`DR_fixed_alert_multi`, search complete). Untested but for the trial described at
the top.

A remark for whoever claims through the raw ring: the single-producer sequencer does not wait for
a claim that was given up. The next publish makes that slot available as it was (`OnlyPublished` in
`spec/SWEEP.txt`). Every claim has to be published; the documentation of `next` could say so. This is
the protocol of the raw API, so it is not an entry of its own.

### Supporting evidence

- Developer intent: the comment of `after_alert` (278-282) says "the events published before the
  alert, if any is left, else the alert".
- Level 0 (public API). No higher level was needed.

---

## Entry 5: With the blocking wait strategy, a consumer that waits for another consumer sleeps on with its event ready

- **Finding ID**: D-5
- **Source**: MC (`spec/DR_hunt_chain_block.cfg`, `spec/DR_hunt_live_chain_block.cfg`); first seen in
  code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-queue/src/disruptor.rs:390-402`, `:701`

### Impact

A consumer placed behind another consumer sleeps until the next publish or an alert, although
the consumer in front is done with the event. Once the ring is full there is no next publish:
the producer waits for the consumer behind, that one sleeps, and the whole pipeline stands
still for good. A signal by hand (`signal_all_when_blocking`) lets it go on.

### Trigger scenario

1. A barrier whose dependent sequencer is another consumer's progress, with
   `BlockingWaitStrategy`, and the consumer behind it in the ring's gating list.
2. A publish wakes both consumers. The one behind looks, finds the event not yet handled by the
   one in front, and sleeps again.
3. The consumer in front finishes the event and stores its sequence. Nobody is woken.
4. The producer fills the ring and waits for the consumer behind.

How typical: with this setup it happens at once. The setup itself is not in the facade, whose
consumers stand side by side. The barrier takes a dependent sequencer for this purpose
("Coordination barrier for tracking dependencies"), but the crate has no `Sequencer` for a
consumer's progress, so the user has to write one (a dozen lines, safe code). Whether anybody
does is not known.

### Root cause

The strategy sleeps on what only `Sequence::set` moves, and `set` signals nobody:

```rust
while dependent.get_cursor() < sequence {
    ...
    guard = self.condvar.wait(guard).unwrap();
```

`signal_all_when_blocking` is called by `publish` (132, 223) and by `alert` (472) only, not after
`self.sequence.set(available_sequence)` in `run` (701). The strategy is handed the ring's own
sequencer as well, and does not use it (`_cursor`, 386).

### Reproduction

`autospec/kovan-queue/repro/tests/test_bug5_consumer_behind_consumer_blocking.rs`, no source
modification:

```
cd autospec/kovan-queue/repro && cargo test --release --test test_bug5_consumer_behind_consumer_blocking
```

| Method | Reproduced |
|---|---|
| Public API (100 events through a ring of 4 slots) | 20/20 |
| Public API (one event at a time, the front handler takes 1 ms) | 20/20 |
| Public API (one event at a time, the front handler returns at once) | 20/20 |

Observed, in every run on both trees:

```
handled 0 of 100 events, then none in 3s; done by the consumer in front: 4
slept over 8..10 of 10 events behind a handler that takes 1 ms
slept over 4..37 of 50 events behind a handler that returns at once
```

"Slept over": the event was ready for 300 ms, was not handled, and was handled as soon as the test
signalled by hand. The pipeline that stood still finished its 100 events the same way. Expected:
every event is handled within microseconds.

Controls: the same two tests with `YieldingWaitStrategy` handle every event. 20/20 pass.

In the model: `NoLostWakeup` is violated in 19 steps;
`DR_hunt_live_chain_block` violates the progress property.

### Suggested fix

Sleep on the ring's cursor, which every publish signals, and then yield until the dependent
sequencer is there too, with the alert looked at in that loop. The argument is already handed
in, and a barrier without a dependent consumer behaves as it does today. In the model this holds
(`DR_fixed_chain_block`, `DR_live_fixed_chain`, search complete). Untested but for the trial
described at the top.

A remark for whoever builds chains: alerting every barrier at once, as the facade does for
consumers side by side, stops a consumer behind another one with events left (`DR_hunt_chain_alert`).
Stages have to be stopped front to back. The crate has no shutdown for chains, so this is not an
entry of its own.

### Supporting evidence

- Developer intent: the struct's comment, and the unused parameter. No test or example has a
  barrier whose dependent sequencer is not its cursor.
- An earlier version of the test gave the front consumer nothing to do and did not reproduce:
  it was done before the one behind looked again. The front handler now takes 1 ms, and a second
  test counts how often it happens with one that returns at once.
- Level 0 (public API). No higher level was needed.

---

## Entry 6: A start that panics half way leaves the consumers it already started running for good

- **Finding ID**: D-6
- **Source**: Code Review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-queue/src/disruptor.rs:839-863`

### Impact

`Disruptor::start` starts one thread a handler. If it panics after the first of them, those
threads stay for the rest of the process, with the ring, its events and the handlers, and
nobody holds anything that could stop them. With the default strategy (busy spin) each of them
uses a whole processor.

### Trigger scenario

Either of:

1. The system refuses a thread (a limit on threads or memory): `thread::spawn` panics.
2. The calling thread gets no thread ID: `add_gating_sequences` (854), which runs after every
   thread was started, pins, and kovan panics.

The caller catches the panic, or it ends only one thread of a process that goes on.

How typical: the first needs a process at its limit, as in a container with a cap on threads;
the second needs 65,536 threads in kovan at once.

### Root cause

The barriers and the join handles are local values of `start` (841-842). They become a
`Producer`, whose drop alerts and joins, only at the end (858-862). Unwinding drops them
without an alert, and every started thread keeps its own `Arc` of its processor and barrier.

### Reproduction

`autospec/kovan-queue/repro/tests/test_bug6_start_fails_half_way.rs`, no source modification:

```
cd autospec/kovan-queue/repro && cargo test --release --test test_bug6_start_fails_half_way
```

| Method | Reproduced |
|---|---|
| Public API (4096 handlers in a process limited by `ulimit -v 400000`) | 20/20 |
| Public API (2 handlers, no thread ID left) | 20/20 |

Observed, in every run on both trees:

```
start: failed to spawn thread: Os { code: 11, kind: WouldBlock, message: "Resource temporarily unavailable" }
consumers left: 32; ended: false

start: kovan: exceeded maximum thread count (65536)
consumers left: 2; ended: false
```

The test waits 3 seconds for them to end. Expected: a start that fails leaves no thread behind.

Control: the drop of the producer of 16 handlers ends all 16 threads. 20/20 pass.

Not in the model: it has no start.

### Suggested fix

Make the `Producer` first, with every barrier and an empty list of handles, add the gating
sequences, and then push each handle into it as its thread starts. If anything panics, the
unwinding drops the producer, which alerts and joins what was started. Untested but for the
trial described at the top.

### Supporting evidence

- Developer intent: the documentation of `start` promises a clean shutdown through the
  `Producer`; a start that fails is not mentioned.
- The processor use of the threads left behind is read from the busy-spin strategy (305-316);
  the test uses the blocking one, whose threads sleep.
- Level 0 (public API). No higher level was needed.

---

## Entry 7: A wait strategy written in safe code can make a handler read an event while it is written

- **Finding ID**: D-7
- **Source**: MC (`spec/DR_hunt_over_answer.cfg`, `spec/DR_hunt_over_answer_chain.cfg`); first seen in
  code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-queue/src/disruptor.rs:149-151`, `:261-273`, `:450-462`, `:693`

### Impact

`WaitStrategy` is a public, safe trait. With one producer, the consumer takes the strategy's
answer as it is and reads the slots up to it. A strategy that answers one sequence too much, an
ordinary off-by-one mistake, makes a handler read an event while the producer writes it: a data
race, undefined behaviour, in a program without one `unsafe` of its own. The test sees events
that are half one and half another. For an event that holds a `String` or a `Vec` the same read
could follow a pointer that is half written or already freed; that was not tried.

With many producers a handler never gets an unpublished event this way, but a consumer behind
another one (raw API) can overtake it. Where only the one behind gates the ring, a producer then
writes what the one in front still reads. That is from the model and was not tried on the code.

### Trigger scenario

1. A disruptor with the single-producer sequencer (the default) and a wait strategy of the
   user's.
2. The strategy answers with a sequence that is not published yet.
3. The consumer hands that slot to its handler while `publish` writes it.

How typical: only with a strategy of one's own that has such a mistake. The three strategies of
the crate answer right. The documentation of the trait does not say that memory safety rests
on it.

### Root cause

The single-producer sequencer passes the answer through:

```rust
fn get_highest_published_sequence(&self, _next_sequence: i64, available_sequence: i64) -> i64 {
    available_sequence
}
```

and `run` reads with it (692-693): "SAFETY: The barrier guarantees that the sequence is available
for reading." A safe trait cannot give that guarantee. The many-producer sequencer checks that each
sequence is published, but nobody checks that the consumer in front is done with it.

There is a second way, read from the code and not tried: the strategy is handed the ring's
sequencer (`cursor: &Arc<dyn Sequencer>`), whose `publish` is a safe method, so it can move the
cursor itself.

### Reproduction

`autospec/kovan-queue/repro/tests/test_bug7_safe_wait_strategy.rs` (`#![forbid(unsafe_code)]`), no
source modification:

```
cd autospec/kovan-queue/repro && cargo test --release --test test_bug7_safe_wait_strategy
MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-disable-stacked-borrows" \
  cargo +nightly miri test --test test_bug7_safe_wait_strategy a_strategy
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 |
| Public API (under Miri, 20 events) | 1/1 |

Observed, in every run on both trees:

```
78671..860237 of 2000000 events were read while they were written
```

Miri (0.1.0, f5cedb83a7 2026-11-07), on this tree:

```
error: Undefined Behavior: Data race detected between (1) non-atomic read on thread `unnamed-2`
and (2) non-atomic write on thread `a_strategy_in_s`
```

With its aliasing rules on, it stops earlier, at the `&mut` that `publish` makes of a slot whose
`&` a handler still holds.

Control: the same strategy without the mistake shows whole events only: 20/20 pass, and one run
under Miri passes with the aliasing rules on.

In the model: `NoSlotRace` is violated in 7 steps, and with many producers and a
consumer behind another one in 22.

### Suggested fix

Cut the answer in `ProcessingSequenceBarrier::wait_for` at what the dependent sequencer's cursor
says (`available.min(self.dependent_sequencer.get_cursor())`), with both sequencers: one more
load a batch. In the model this holds (`DR_fixed_over_answer`, `DR_fixed_over_answer_chain`,
search complete). For the second way, hand the strategy a sequencer that can only be read; that
is not in the model. Making the trait `unsafe` would be the other way, and would change the
public API. The cut is untested but for the trial described at the top, the other two were not
tried.

### Supporting evidence

- Developer intent: the SAFETY comment names the barrier. The trait has no safety section.
- Level 0 (public API). No higher level was needed.

---

## Entry 8: A size above half the address space makes a ring, or an array queue, without slots

- **Finding ID**: D-8
- **Source**: Code Review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-queue/src/disruptor.rs:87-89`, `:511-520`, `:571-578`,
  `kovan-queue/src/array_queue.rs:73`

### Impact

In a release build `Disruptor::builder(..).buffer_size(n).build()` with n above 2^63 succeeds and
makes a ring with no slot. With a handler registered the first `publish` never returns: a ring
with no slot is always full. Without one it writes outside of the ring, which is undefined
behaviour from safe code; in the test the process ends by a segmentation fault.
`ArrayQueue::new` with such a size gives a queue of capacity 0, whose push and drop panic.

### Trigger scenario

1. A release build, that is without overflow checks.
2. A size above half of what `usize` holds: 2^63 with 64 bits, 2^31 with 32. For example
   `usize::MAX` meant as "no limit", or a subtraction that went below zero.
3. `publish`, or a push, or the drop of the queue.

How typical: rare; no sensible size is that large. A size that is merely too large for the
memory is refused by a panic in `Vec::with_capacity`, as it should be.

### Root cause

`usize::next_power_of_two` wraps to 0 when there is none, if overflow checks are off. The ring
is then a boxed slice of length 0 with a mask of `0 - 1`, that is all ones (511, 519), and the
access does not check its bounds, on the ground that the mask does (571-578):

```rust
&mut *self.buffer.get_unchecked((sequence as usize) & self.mask).get()
```

A build with overflow checks panics in `next_power_of_two`.

### Reproduction

`autospec/kovan-queue/repro/tests/test_bug8_huge_sizes.rs`, no source modification:

```
cd autospec/kovan-queue/repro && cargo test --release --test test_bug8_huge_sizes
```

| Method | Reproduced |
|---|---|
| Public API (ring, no handler) | 20/20 |
| Public API (ring, one handler) | 20/20 |
| Public API (array queue) | 20/20 |

Observed, in every run on both trees:

```
the ring was made: true; the process ended by signal Some(11), code None
with a handler: the ring was made: true; the first publish returned: false
a queue of capacity 0 was made; push panicked: true
its drop panicked: true
```

The test waits 3 seconds for the publish to return. Expected: the constructor refuses the size
with a panic, in a release build as in a debug build.

Control: a size of 1000 becomes 1024 and works. 20/20 pass.

Not in the model.

### Suggested fix

`checked_next_power_of_two()` with an `expect` that names the size, in `ring_capacity` and in
`ArrayQueue::new`. Both run once, at construction. Untested but for the trial described at the
top.

### Supporting evidence

- Developer intent: "rounded up to a power of two (at least one)". `tests/disruptor_sizes.rs` and
  entry R10 of the regression ledger are about sizes that are not powers of two, not about
  these.
- Level 0 (public API). No higher level was needed.

---

## Entry 9: With many producers, a consumer of the blocking wait strategy uses a whole processor while an event is written

- **Finding ID**: D-9
- **Source**: MC (`spec/DR_hunt_block_spins.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-queue/src/disruptor.rs:226-228`, `:390-391`, `:457-461`

### Impact

`BlockingWaitStrategy` is there to use the least processor time. With the many-producer
sequencer the consumer does not sleep while an event is claimed and still being written: it
asks again and again at full speed until the event is published. The events are right and
nothing is late; the cost is one whole processor a consumer for that time.

### Trigger scenario

1. `multi_producer()` with `BlockingWaitStrategy`.
2. A producer has claimed a sequence and its closure is still running, or its thread is
   held up before the publish.
3. Every consumer that has handled all events before it spins.

How typical: every publish has such a window. It is short when the closure only writes a few
words, and as long as the closure takes otherwise.

### Root cause

As in entry 4, `get_cursor` of the many-producer sequencer is the highest claimed sequence. The
strategy finds it at the sequence asked for and answers without sleeping (390-391). The
barrier then finds the event unpublished and answers the sequence before it (459-461), and `run`
asks again at once.

### Reproduction

`autospec/kovan-queue/repro/tests/test_bug9_blocking_strategy_spins.rs`, no source modification:

```
cd autospec/kovan-queue/repro && cargo test --release --test test_bug9_blocking_strategy_spins
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 |

The consumer waits 350 ms for an event whose closure takes 400 ms. Observed, in every run on
both trees:

```
many-producer sequencer: 330..358ms of processor time in a wait of 350 ms
```

Expected: next to none.

Control: with the single-producer sequencer the same consumer sleeps. 20/20 pass, and in 60 more
runs with the output shown it used at most 0.16 ms.

In the model: `BlockingSleeps` is violated in 5 steps. The recorded runs of
`disruptor_multi_block` violate it too (`traces/RESULTS.txt`).

### Suggested fix

Let the strategy sleep while the sequence it is asked for is not published, that is while
`cursor.get_highest_published_sequence(sequence, dependent.get_cursor())` is below `sequence`.
Asked with the smaller of that cursor and `sequence` it looks at one entry only. With the fix of
entry 5 beside it, the strategy sleeps on the ring's own cursor, so that one takes the place of the
dependent's (`DR_fixed_all_chain`). A publish stores its entry before it signals under the lock, so
no wake-up is lost. In the model this holds, together with the suggested fix of entry 4
(`DR_fixed_block_sleeps`, `DR_live_fixed_sleeps`, search complete). Untested but for the trial
described at the top.

### Supporting evidence

- Developer intent: "Uses a lock and condition variable. Lowest CPU usage."
- Level 0 (public API). No higher level was needed.

---

## Entry 10: Dropping a SegQueue on a thread that gets no thread ID panics and leaks what is left in it

- **Finding ID**: D-10
- **Source**: Code Review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-queue/src/seg_queue.rs:951`

### Impact

The drop of a `SegQueue` panics, and the values still in it are never dropped, nor their
segments freed. A panic in a drop while the thread already unwinds ends the process.

### Trigger scenario

1. Every one of kovan's 65,536 thread IDs is in use.
2. A thread that has none drops a `SegQueue`.

How typical: rare. It takes 65,536 threads in kovan at once, or as many IDs kept for good.

### Root cause

```rust
let guard = pin();
let mut seg = self.head.seg.load(SeqCst, &guard).as_raw();
```

The comment above it (945-950) says why nothing has to be protected here: "`&mut self`: no
operation is in progress and no other thread can reach the queue". The guard is only there
because kovan's `Atomic` can be read with a guard and in no other way.

### Reproduction

`autospec/kovan-queue/repro/tests/test_bug10_drop_without_an_id.rs`, no source modification:

```
cd autospec/kovan-queue/repro && cargo test --release --test test_bug10_drop_without_an_id
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 |

Observed, in every run on both trees:

```
the drop panicked: "kovan: exceeded maximum thread count (65536)"; 0 of 3 values were dropped
```

Expected: the three values are dropped.

Control, the first half of the test: with IDs left the three values are dropped. It passed in
all runs.

Not in the model: there every thread has an ID.

### Suggested fix

Read the two pointers without a guard. kovan's public API has no such read today; one that takes
`&mut self` (as `AtomicPtr::get_mut` of the standard library does) would serve this drop and
those of other structures. That is an addition to `kovan`, so it is the maintainer's decision.
Untested but for the trial described at the top.

### Supporting evidence

- Developer intent: the comment quoted above.
- The other pins of `SegQueue` (push, pop, try_pop, is_empty) panic before they change the queue,
  which is what `pin` documents, and are not reported.
- Level 0 (public API). No higher level was needed.

---

## Entry 11: With many producers and no gating sequence, two producers are given the same slot at once

- **Finding ID**: D-11
- **Source**: MC (`spec/DR_hunt_no_gate.cfg`); found by the model checker, when the suggested fixes
  of the other entries were checked together (`spec/DR_hunt_skip_dead_alone.cfg`)
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-queue/src/disruptor.rs:199-218` (`next`), `:525-527`, `:631`

### Impact

A ring for many producers with nothing in its gating list hands a slot to a producer while
another one, one turn of the ring behind, still writes it. Both hold a `&mut` to the same event:
undefined behaviour. In the test one producer overwrites events of the other, and with events
that own memory (a `Vec`) the process ends with a double free. The facade is not affected: it has
one `Producer`, whose `publish` takes `&mut self`.

### Trigger scenario

1. The raw types: a `RingBuffer` with a `MultiProducerSequencer`, and no call of
   `add_gating_sequences`, for example a ring that keeps the last events for somebody who looks
   at them later, or a measurement of the producers alone.
2. Two threads follow the protocol: `next`, write through `get_unchecked_mut`, `publish`.
3. One of them is held up between its claim and its publish while the others go once around the
   ring.

How typical: rare. It needs the raw API, and the larger the ring, the longer the producer has to
be held up. In a ring of 2 slots it happens all the time.

### Root cause

The gate asks how far the consumers are, and nobody asks whether the producer that had the slot
one turn before is done. With a consumer in the list the first answer covers the second, as a
consumer only passes what was published. With an empty list the least sequence is `i64::MAX`, and
every claim passes at once:

```rust
let min_seq =
    |seqs: &[Arc<Sequence>]| seqs.iter().map(|s| s.get()).min().unwrap_or(i64::MAX);
```

`get_unchecked_mut` is `unsafe` and asks its caller for "exclusive access to the slot (e.g., via the
Disruptor protocol)". That a claim gives that access only while a consumer is registered is
written nowhere, and the crate's own reason for the same call is the claim alone (631): "We have
claimed the sequence, so we have exclusive access to this slot."

### Reproduction

`autospec/kovan-queue/repro/tests/test_bug11_two_producers_one_slot.rs`, no source modification:

```
cd autospec/kovan-queue/repro && cargo test --release --test test_bug11_two_producers_one_slot
MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-disable-stacked-borrows" \
  cargo +nightly miri test --test test_bug11_two_producers_one_slot two_producers_do_not_write
```

| Method | Reproduced |
|---|---|
| Public API (one claim is held, the other producer goes on) | 20/20 |
| Public API (two producers at full speed) | 20/20, and 19/20 on 0.2.6 |
| Public API (the same, events that own memory) | 20/20 |
| Public API (under Miri, 40 events) | 1/1 |

Observed, on both trees:

```
sequences 0 and 2 are claimed at once, in a ring of 2 slots
2..2239 of 2000000 events were overwritten by the other producer before their publish
the process ended with signal: 6 (SIGABRT): free(): unaligned chunk detected in tcache 2
```

The second line differs most from run to run: two producers have to meet at one slot by chance. One
run on 0.2.6 had no such meeting, and in another the process ended with signal 11 (SIGSEGV). The first
line needs no timing.

Miri (0.1.0, f5cedb83a7 2026-11-07), on this tree:

```
error: Undefined Behavior: Data race detected between (1) non-atomic write on thread `unnamed-2`
and (2) non-atomic write on thread `two_producers_d`
```

With its aliasing rules on, it stops earlier, at the second `&mut` to a slot whose first one is
still in use.

Controls: with a consumer registered the claim waits, no event is overwritten or half written,
and events that own memory are fine. 20/20 of each pass, and the second one also under Miri.

In the model: `NoSlotRace` is violated in 12 steps.

### Suggested fix

In `MultiProducerSequencer::next`, when the gating list has given no limit (the least sequence is
`i64::MAX`), wait until the slot's last turn is published:
`available_buffer[next & mask] == next - buffer_size` for every sequence past the first turn. It
costs nothing while a consumer is registered. In the model this holds (`DR_fixed_no_gate`, search
complete). The other way is to write the condition into the documentation of `next` and
`get_unchecked_mut`. The first way is untested but for the trial described at the top.

One of the ways to repair entry 2 needs this one: once the gate leaves out consumers that have
ended, a ring whose consumers have all ended is a ring without a gating sequence. With that change
alone the model has two writers of one slot (`DR_hunt_skip_dead_alone`), with both it holds
(`DR_fixed_handler_panic_multi`).

### Supporting evidence

- Developer intent: the SAFETY comment of `Producer::publish`, quoted above.
- `kovan-queue/tests/disruptor_test.rs:157-162` makes a bare many-producer sequencer, without a
  gating list at first, and never claims from it.
- Level 0 (public API). No higher level was needed.
