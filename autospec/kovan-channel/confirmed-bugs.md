# Confirmed defects: kovan-channel at db65b61 (pull request #53)

Eleven defects. The pull request changes nothing in this crate (`kovan-channel/src` is byte for
byte that of kovan 0.2.6, `7355dc8`), and all eleven reproduce the same way on 0.2.6. Six are
lost wakeups (CH-1, CH-2, CH-3, CH-4, CH-9's second half, CH-11): a thread or a task waits for
something that has already happened. Four are in what `select!` does with the code it is given
(CH-5, CH-6, CH-7, CH-10). One keeps values nobody can receive (CH-8). No value was found to be
delivered twice, out of order, or lost by the channels themselves; `summary.md` says what was
checked, and to what bounds.

Setup of every reproduction: Linux x86-64 with 16 hardware threads that other jobs shared, rustc
1.100.0, `--release`, the crate `repro/` beside this file (its tests depend on `kovan-channel`
and `kovan` by path and use only their public API) and `repro/shuttle/` (the same under a
scheduler that chooses every interleaving). A test here states what a caller can expect and
fails on the defect; a wait that the defect makes endless is given up after five seconds. The
outputs below are those of one run; the counts of all runs, 20 on each tree, are in
`repro/results/tally.txt`. Model checking: `spec/RESULTS.txt`; the counterexamples, one line a
step: `spec/counterexamples/`. Every line reference is to `kovan-channel/src/` at `db65b61`.

---

## Entry 1: Async sends that race on a bounded channel can wait although it has room

- **Finding ID**: CH-1
- **Source**: MC (`spec/MC_hunt_send_async_room.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `flavors/bounded.rs:333-353`, `flavors/bounded.rs:388-411`

### Impact

A `send_async` answers Pending while the channel has free slots. Only a receive wakes a waiting
sender, so when the receiver waits for those senders (a join, a barrier, a count of sends done)
both sides wait for good. No value is lost.

### Trigger scenario

1. Three tasks call `send_async` on one bounded channel with room for all three.
2. A task loads `len`, and another sender's compare-and-swap wins: its own fails.
3. It registers on the senders' wait list and tries once more; a third sender wins that
   exchange too.
4. The poll answers Pending. Two slots are in use, one is free, and no receive is coming.

How typical: any fan-in of async senders into a bounded channel. Two lost exchanges within one
poll are enough; eight senders, a thread each, met it in the first round in 17 of 20 runs and by
the tenth in all.

### Root cause

`try_send` answers one `false` for two different causes, a full channel and a lost exchange:

```rust
let len = inner.len.load(Ordering::Acquire);                                  // 335
if len < inner.capacity
    && inner.len.compare_exchange(len, len + 1, Ordering::Acquire, Ordering::Relaxed).is_ok()
{ .. true } else { false }                                                    // 336-352
```

The poll treats both as "full" and goes to wait (`388-411`). The blocking `send` loops on a lost
exchange (`229-230`), which is why it does not have the defect.

### Reproduction

`repro/tests/test_bug1_send_async_waits_with_room.rs`, no source modification:

```
cd autospec/kovan-channel/repro && cargo test --release --no-fail-fast --test test_bug1_send_async_waits_with_room -- --nocapture
```

| Method | Reproduced |
|---|---|
| Public API, 8 senders of 2,000 values each, 16,000 slots | 20/20 |

Observed (`N` stands for a number that differs from run to run): `round N: N of 8 senders
waited for room 5s with N of 16000 slots in use (channel full: false)`. Controls in `control_sends_with_room.rs` (blocking sends; async sends of one
thread) pass.

### Suggested fix

A lost exchange tries again while there is room, and only a full channel sends the future to
wait.

### Supporting evidence

`spec/MC_hunt_send_async_room.cfg` breaks `NoLostWakeup` (1,696 states);
`spec/MC_fix_send_async_room.cfg` completes (356 states).

---

## Entry 2: A send on a rendezvous channel can stay parked after a receiver took its value

- **Finding ID**: CH-2
- **Source**: MC (`spec/MC_hunt_rendezvous_ack.cfg`, `MC_hunt_rendezvous_async.cfg`,
  `MC_hunt_rendezvous_turns.cfg`)
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `flavors/bounded.rs:244-257`, `flavors/bounded.rs:359-375`,
  `flavors/bounded.rs:509-521`, `waitlist.rs:287-336`

### Impact

A `send` (or `send_async`) on a `bounded(0)` channel does not return although a receiver has
its value. It returns at the next receive or disconnect; a receiver that then waits for that
sender never goes on, and both hang. No value is lost.

### Trigger scenario

1. Two threads send on one rendezvous channel; one receiver.
2. The first send puts its value in. The receiver takes it and gives the slot back
   (`len.fetch_sub`), and is held up before it counts the value as taken.
3. The second send takes the slot, puts its value in, and registers on the acks' wait list.
   Then the first send registers, behind it.
4. The receiver counts the first value as taken and wakes one waiter, the oldest: the second
   send. Its value is not taken, so it waits again and passes nothing on.
5. The first send stays parked with its value taken.

A second way to the same state: `notify_one`'s scan stops at the number of entries it counted,
and can end before it reaches the entry of the send whose value was taken.

How typical: needs two sends under way and a receive held up within a few instructions. Threads
left to run freely did not meet it in 120 seconds (13,424,922 rounds); threads held at the
instructions above meet it every time, and a scheduler that searches the interleavings finds it
in every run.

### Root cause

The acks' wait is for a condition of one sender, `taken > ticket` (`244-257`), and the receive
wakes one entry, whichever is oldest:

```rust
self.inner.len.fetch_sub(1, Ordering::Release);                  // 511
if let Some(r) = &self.inner.rendezvous { r.taken.fetch_add(1, Ordering::Release); }
wakeup_fence();
if let Some(r) = &self.inner.rendezvous { r.acks.notify_one(); } // 520
```

`notify_one` is right for an event any waiter can use (a free slot, a queued value): a waiter
that cannot use it was woken for nothing and the event is still there for the next. Here the
event is for one waiter only, and a waiter woken for another's value has nothing to pass on.

### Reproduction

`repro/tests/test_bug2_rendezvous_send_stays_parked.rs` and
`repro/shuttle/tests/test_bug2_rendezvous_send_stays_parked.rs`, no source modification:

```
cd autospec/kovan-channel/repro && cargo test --release --no-fail-fast --test test_bug2_rendezvous_send_stays_parked -- --nocapture
cd autospec/kovan-channel/repro/shuttle && cargo test --release --no-fail-fast
```

| Method | Reproduced |
|---|---|
| Public API, threads held at chosen points | 20/20 |
| Scheduler search: two sends, three sends, two `send_async`, a sender of two beside one | 20/20 each |
| Public API, threads left to run, 120 s | 0 |

Observed: `value 1 was taken 5s ago: these are the senders whose send returned left: [] right:
[1]`; under the scheduler, `deadlock! blocked tasks: [main-thread, ...]`.

### Suggested fix

The receive wakes every send on the acks, and each looks at its own ticket. Counting the value
before giving the slot back does not help (`spec/MC_hunt_rendezvous_swap.cfg` still breaks):
the scan's early stop is a second way to the same state. Cheaper, and not checked in this model:
a send registers on the acks under its ticket, and the receive wakes the send of the ticket it
counted and no other.

### Supporting evidence

`MC_hunt_rendezvous_ack` breaks `NoLostWakeup` (208,717 states); `MC_fix_rendezvous_ack`
completes (204,236). `_async`: 19,944 and 18,916. `_turns`: 209,541 and 286,856.
`MC_hunt_rendezvous_swap`: still broken after 466,619 states.

---

## Entry 3: A pending receive that is polled with another waker can lose its wakeup

- **Finding ID**: CH-3
- **Source**: MC (`spec/MC_hunt_new_waker.cfg`)
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `waitlist.rs:442-454`

### Impact

A task that awaits `recv_async` (the same code serves `send_async`) is not woken although
values are sent. It waits until something else polls it. Other tasks of the channel are not
affected.

### Trigger scenario

1. A task polls `recv_async` and waits: its entry is queued, with the waker of that poll.
2. The task is polled again with another waker (a combinator that makes a waker for each poll,
   a future moved to another task). The poll's start finds the signal not woken.
3. A send notifies: it takes the entry out and wakes the waker it finds, the first one.
4. The poll stores its own waker and returns to its caller, which looks at the channel again:
   another receiver has taken the value. Pending.
5. No entry is queued and nobody will wake the second waker. The next send wakes nobody.

How typical: needs a second waker, which `Future::poll` allows at every poll, a wakeup within
those few instructions, and a second receiver. Met in round 18 to 82 of the loop in all 20
runs.

### Root cause

```rust
pub(crate) fn begin_poll(&mut self) {
    if self.queued && self.signal.was_woken() { self.queued = false; }     // 442-446
}
pub(crate) fn register(&mut self, list: &WaitList, waker: &Waker) {
    if self.queued { self.signal.register(waker); return; }                // 451-454
```

`begin_poll` looks at the signal before `register` stores the waker, and nothing looks after:
a wakeup between the two went to the old waker, and the wait believes its entry still queued.

### Reproduction

`repro/tests/test_bug3_receive_polled_with_a_new_waker.rs` and its `shuttle/` twin:

```
cd autospec/kovan-channel/repro && cargo test --release --no-fail-fast --test test_bug3_receive_polled_with_a_new_waker -- --nocapture
```

| Method | Reproduced |
|---|---|
| Public API, three threads in a loop | 20/20 |
| Scheduler search | 20/20 |

Observed: `in this round a value was sent to a receive that waits, and its waker was not woken
left: Some(N) right: None`, `N` the round. The control with one waker passes.

### Suggested fix

`register` looks at the signal once more after it stored the waker; found woken, the wakeup is
this poll's and a fresh entry is queued.

### Supporting evidence

`MC_hunt_new_waker` breaks `NoLostWakeup` (7,259 states); `MC_fix_new_waker` completes (9,938).

---

## Entry 4: An awaited timeout or tick wakes only the waker of its first poll

- **Finding ID**: CH-4
- **Source**: MC (`spec/clock_hunt_new_waker.cfg`)
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `flavors/bounded.rs:709-711`, `flavors/bounded.rs:732-737`

### Impact

A task that awaits `after(..)` or `tick(..)` with a runtime's timer installed (`clock!`) is
never woken once it was polled with a second waker before the due time. What the timeout guards
is never given up.

### Trigger scenario

1. A runtime installs its timer. A task polls `recv_async` on an `after` channel: the timer is
   given the due time and the waker of that poll.
2. Before the due time the task is polled again with another waker. The due time is the one
   already scheduled, so nothing is handed to the timer.
3. At the due time the timer wakes the first waker. The task's waker is not woken.

How typical: no special timing. Any future polled with more than one waker before its timeout.

### Root cause

```rust
(Some(due), Some(timer)) => {
    if this.scheduled != Some(due) {            // 733
        this.scheduled = Some(due);
        timer(due, cx.waker().clone());
    }
    Poll::Pending
}
```

`scheduled` remembers the due time and not the waker it was scheduled for.

### Reproduction

`repro/tests/test_bug4_clock_keeps_the_first_waker.rs`:

```
cd autospec/kovan-channel/repro && cargo test --release --no-fail-fast --test test_bug4_clock_keeps_the_first_waker -- --nocapture
```

| Method | Reproduced |
|---|---|
| Public API, a timer installed with `clock!` | 20/20 |

Observed: `after: due after 30ms, the task that awaits it was not woken in 5s; the waker of
the first poll was woken 1 time(s)`. The control with one waker passes.

### Suggested fix

Remember the waker with the due time, and hand the timer the new one when either differs.

### Supporting evidence

`clock_hunt_new_waker` breaks `NoLostWakeup` (156 states); `clock_fix_new_waker` completes
(186).

---

## Entry 5: A timeout made in place in a `select!` never fires

- **Finding ID**: CH-5
- **Source**: CR (the macro's expansion)
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `select.rs:96`, `select.rs:134-135`, `select.rs:181`

### Impact

`select! { v = rx => .., _ = after(limit) => .. }` waits for good when nothing comes on `rx`:
the timeout does not fire. An arm's expression with an effect has that effect several times in
each pass.

### Trigger scenario

1. An arm's channel is an expression that makes one: `after(Duration::from_millis(20))`.
2. The macro writes the expression at each of its uses: the try, the check for a disconnect,
   the registration, the recheck, the due time. Each use makes a new channel.
3. The wait is until the due time of one of them; the pass after it tries another, new one,
   which is not due.

How typical: normal use. It is the shortest way to write a timeout arm.

### Root cause

`$rx:expr` is repeated, not bound once:

```rust
if let Some($name) = $rx.try_recv() { .. }          // 96
if !$rx.is_disconnected() { $rx.register_signal(signal.clone()); .. }   // 134-135
if let Some(at) = $rx.next_due() { .. }             // 181
```

### Reproduction

`repro/tests/test_bug5_select_evaluates_its_channels_again.rs`:

| Method | Reproduced |
|---|---|
| Public API | 20/20 |

Observed: `evaluations of the arm's expression left: 4 right: 2` and `select! with a timeout
arm of 20ms had not returned after 5s`. The control with the timeout made before the `select!`
passes.

### Suggested fix

Bind each arm's channel once, before the loop. This changes what an existing arm means when its
expression holds a temporary (a lock guard lives across the wait): a decision for the
maintainer.

### Supporting evidence

The expansion; the count of evaluations in the test.

---

## Entry 6: A `break` or `continue` in a `select!` arm does not act on the caller's loop

- **Finding ID**: CH-6
- **Source**: CR (the macro's expansion)
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `select.rs:45-56`, `select.rs:93-197`

### Impact

A `break` without a label in an arm ends the macro's own loop: the caller's loop goes on. A
`continue` runs the `select!` again in the same turn of the caller's loop. Neither gives an
error or a warning; a worker told to stop goes on.

### Trigger scenario

1. A worker loops over `select!` and one arm says `break` on a stop message.
2. The macro puts the body inside its own `loop { .. break $body; }`.
3. The `break` leaves that loop, with the value `()`, and the worker's loop runs its next turn.

How typical: normal use: a `select!` in a loop with an arm that breaks or continues without a
label.

### Root cause

```rust
loop {
    $( if let Some($name) = $rx.try_recv() { break $body; } )*     // 45-52
    break $default_body;
}
```

The body is an expression inside a loop of the macro.

### Reproduction

`repro/tests/test_bug6_break_in_a_select_arm.rs`:

| Method | Reproduced |
|---|---|
| Public API | 20/20 |

Observed: `the arm's break at 2 did not leave the caller's loop left: [0, 1, 3, 4] right: [0,
1]`; `the arm's continue ran the select! again within the same round`. The control with a
labelled `break` passes.

### Suggested fix

Take the arm out of the macro's loop: the loop answers which arm fired and with what, and the
body runs after it. This changes what a `break` in an existing arm does: a decision for the
maintainer.

### Supporting evidence

The expansion.

---

## Entry 7: `select!` drops a message that the pattern of its arm does not match

- **Finding ID**: CH-7
- **Source**: CR (the macro's expansion)
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `select.rs:48`, `select.rs:96`, `select.rs:110`

### Impact

A message is taken out of the channel and dropped, and the caller learns nothing of it.

### Trigger scenario

1. An arm is written with a pattern that can fail: `Ok(v) = rx => ..`.
2. An `Err(..)` arrives. `rx.try_recv()` takes it; `Some(Ok(v))` does not match `Some(Err(..))`.
3. The `if let` is false, the message is dropped at the end of the statement, and the next arm
   is tried.

How typical: needs a refutable pattern, which the macro accepts without a warning.

### Root cause

`if let Some($name) = $rx.try_recv()` puts the caller's pattern inside the test of whether a
message came.

### Reproduction

`repro/tests/test_bug7_select_drops_what_its_pattern_refuses.rs`:

| Method | Reproduced |
|---|---|
| Public API | 20/20 |

Observed: `two messages were sent and [Ok(7)] came out: the other is gone left: 1 right: 2`.
The control whose arm matches everything passes.

### Suggested fix

Take the message with `if let Some(message)`, then bind it to the arm's pattern with a `let`
that must match (a pattern that can fail is then a compile error). This turns existing arms
with such a pattern into errors: a decision for the maintainer.

### Supporting evidence

The expansion.

---

## Entry 8: A bounded channel keeps queued values after its last receiver, until its last sender goes

- **Finding ID**: CH-8
- **Source**: MC (`spec/MC_hunt_kept_values.cfg`)
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `flavors/bounded.rs:122-135`

### Impact

Values queued when the last receiver goes, up to the capacity, and what they own, live on while
any sender does. A request among them that holds the sender of its answer keeps its client
waiting for an answer that cannot come.

### Trigger scenario

1. A server receives requests from a bounded channel; each request carries the sender of its
   answer.
2. The server goes (its receiver is dropped) with requests queued. Clients keep their senders.
3. The requests are not dropped, so their answer senders live, and each client's receive waits.

How typical: normal use. The unbounded flavor drops what is queued with its last receiver
(`flavors/unbounded.rs:153-164`); no documentation says the bounded one differs.

### Root cause

The last `Receiver`'s drop sets `receivers_gone` and wakes the senders (`122-135`); it does not
take what is queued. Later sends drop their values at once, so only the ones already in stay.

### Reproduction

`repro/tests/test_bug8_bounded_keeps_values_no_receiver_can_take.rs`:

| Method | Reproduced |
|---|---|
| Public API | 20/20 |

Observed: `values no receiver can take are kept while a sender lives left: 0 right: 3`; `the
server is gone and the client still waits for its answer after 5s`. The control on the
unbounded flavor passes.

### Suggested fix

The last receiver's drop drains the queue, as the unbounded flavor does.

### Supporting evidence

`MC_hunt_kept_values` breaks `NothingKept` (411 states); `MC_fix_kept_values` completes (915).

---

## Entry 9: A thread without a thread ID that panics in a channel call leaves the channel full, or its end untold

- **Finding ID**: CH-9
- **Source**: CR; follows from the core's finding D-1 (`autospec/kovan/confirmed-bugs.md`)
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `flavors/bounded.rs:207-218`, `flavors/bounded.rs:333-348`,
  `flavors/unbounded.rs:201`, `waitlist.rs:381-385`

### Impact

With every thread ID in use, a send on a thread that has none panics in `pin()` after it
reserved its slot: the slot is never given back, and a `bounded(1)` channel is full for good
with nothing in it. The drop of a last sender or receiver on such a thread panics after it set
the flag and before it woke the waiters: they are never told that the channel ended.

### Trigger scenario

1. 65,536 threads hold a thread ID. One more thread sends on a bounded channel.
2. The send's compare-and-swap of `len` succeeds; the send into the list pins, and panics.
3. The program catches the panic, or the thread simply ends. `len` stays one higher.

How typical: needs all thread IDs in use and a program that lives on after the panic.

### Root cause

`len`, the rendezvous ticket and the flags are changed before the pin that can panic, and
nothing undoes them on the way out.

### Reproduction

`repro/tests/test_bug9_no_thread_id_left_in_a_send.rs`:

| Method | Reproduced |
|---|---|
| Public API, with every thread ID taken | 20/20 |

Observed: `bounded(1): nothing is queued, no send is under way, and the channel is full: every
later send waits for good`; `the channel is disconnected (true) and the receiver that waits was
not woken`. The controls (the unbounded flavor; a thread that has an ID) pass.

### Suggested fix

Pin before anything is changed, so a panic leaves the channel as it was. For the drops: read
without a pin where the drop owns what it reads, and say in the documentation which drops need a
thread ID.

### Supporting evidence

The order of the statements; the test.

---

## Entry 10: Four names used by `select!` hide the caller's own in the arms

- **Finding ID**: CH-10
- **Source**: CR (the macro's expansion)
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `select.rs:77-79`

### Impact

A body that uses its own `Ordering` (as `std::cmp::Ordering::Less`), `Arc`, `fence` or `Signal`
does not compile, with an error that points at code that is right. A body could also silently
mean the macro's item where the caller's has the same shape; that was not shown.

### Trigger scenario

1. A module imports `std::cmp::Ordering` and compares inside a `select!` arm.
2. The macro's block says `use std::sync::atomic::{Ordering, fence};` above the arm.
3. `Ordering::Less` in the body names the atomic `Ordering`.

How typical: a waiting `select!` (no `default`) with a body that uses one of the four names.

### Root cause

`use` items in a macro's expansion are not hygienic: they are in scope for the caller's tokens
inside the same block (`77-79`).

### Reproduction

The doc tests of `repro/src/lib.rs`:

| Method | Reproduced |
|---|---|
| Compile | 20/20 |

Observed: ``error[E0599]: no variant, associated function, or constant named `Less` found for
enum `std::sync::atomic::Ordering` in the current scope``. The control with the full path compiles.

### Suggested fix

Name the items by their full paths (`$crate::..`) and drop the `use` items. An arm written
against an earlier release that relies on one of the four names without importing it would stop
compiling: a decision for the maintainer.

### Supporting evidence

The compiler's error.

---

## Entry 11: A receive on a timeout channel can wait for good when another receiver takes the message

- **Finding ID**: CH-11
- **Source**: MC (`spec/clock_hunt_taken_recv.cfg`, `clock_hunt_taken_async.cfg`,
  `clock_hunt_taken_select.cfg`)
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `flavors/clock.rs:145-166`, `flavors/clock.rs:133-135`,
  `flavors/bounded.rs:726-743`, `select.rs:162`, `select.rs:179-190`

### Impact

With two receivers of one `after` channel (a deadline shared by workers), the one that does not
get the message waits for good in `recv`, `recv_async` or `select!`, on a channel that answers
`is_disconnected() == true`.

### Trigger scenario

1. Two threads call `recv` on clones of one `after` receiver, a little before it is due.
2. Both find nothing to take yet. The first looks whether the channel is over: not yet.
3. The message comes due and the second thread takes it: the channel is over.
4. The first asks for the due time to sleep until. There is none any more, which it reads as
   "never due", and parks without a limit.

How typical: needs two receivers of one `after` and a race of a few instructions. Met in round
46 to 5,964 (`recv`), 511 to 24,670 (`recv_async`) and 632 to 111,088 (`select!`) of the loops;
once in 20 runs on 0.2.6 the `select!` loop did not meet it within 1,000,000 rounds.

### Root cause

The due word is loaded once for each question, and `due()` answers `None` both for a channel
that never comes due and for one whose message was taken:

```rust
if self.due.load(Ordering::Relaxed) == DONE { return None; }      // 150
..
let until = match (self.due(), deadline) { .. };                  // 157: None after a take
match until { Some(until) => thread::sleep(..), None => thread::park() }
```

`recv_async` has the same two reads (`729-731`, and answers Pending with no waker anywhere),
and `select!` reads `next_due()` after its recheck (`162`, `179-190`).

### Reproduction

`repro/tests/test_bug11_a_clock_receive_outwaits_its_message.rs`:

| Method | Reproduced |
|---|---|
| Public API, `recv` | 20/20 |
| Public API, `recv_async` | 20/20 |
| Public API, `select!` | 20/20 (19/20 on 0.2.6) |

Observed: `round N: another receiver took the message, and 5s later the receive still waits
(channel disconnected: true)`, `N` the round. The control with one receiver passes.

### Suggested fix

Answer "over", "never" and "due at" from one load of the due word, in `recv` and in
`recv_async`; in `select!`, read the due times before the recheck, so a message taken since
shows there as a channel that disconnected.

### Supporting evidence

`clock_hunt_taken_recv` breaks `NoLostWakeup` (265 states), `_async` (338), `_select` (568); the
three `clock_fix_taken_*` complete (315, 369, 708).
