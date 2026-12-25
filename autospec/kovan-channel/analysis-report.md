# Analysis report: kovan-channel at db65b61

Phase 1 (code analysis) of the Specular check of this crate. The handoff is
`modeling-brief.md`; this file is the audit trail.

## Scope

All library code of `kovan-channel/`: both flavors, the wait lists, the signals, `select!`, the
clock flavors and `never`. The crate is byte for byte the one of kovan 0.2.6 (`diff -r` against
`7355dc8` is empty), so nothing found here comes from pull request #53. The core crate `kovan` is
checked under `autospec/kovan` and is taken here as its documentation states it.

Category B (concurrent / lock-free): the code is atomic operations on shared words.

## What was read

| File | Lines | Read |
|------|-------|------|
| `kovan-channel/src/flavors/bounded.rs` | 841 | all |
| `kovan-channel/src/flavors/unbounded.rs` | 622 | all |
| `kovan-channel/src/waitlist.rs` | 591 | all |
| `kovan-channel/src/signal.rs` | 501 | all |
| `kovan-channel/src/select.rs` | 200 | all |
| `kovan-channel/src/flavors/clock.rs` | 167 | all |
| `lib.rs`, `flavors/{mod,after,tick,never}.rs` | 169 | all |
| `kovan-channel/tests/*.rs` (17 files) | 3,094 | all |

## Bug archaeology

- Commits touching the crate: 20 (15 of them its `src`), every subject read. The ones about its
  protocols: `e5d5f9b` (0.1.15: the async receive sees a disconnection, the wait list without a
  lock), `ebdffd9` (0.1.18: a value lost at disconnection), `2f02fd8` and `43af3b9` (lost wakeups
  and hangs the hand-written model found), `2c45b0e` (0.2.1: slots instead of a queue of waiters,
  the rendezvous, the clock without a thread).
- The project's ledger of past defects (`docs/REGRESSIONS.md`, 18 entries): R4, R6, R7, R8, R9,
  R12 and R14 are about this crate, read in full. The rule R12 leaves ("both flavors of a structure
  share one contract; a test runs each against it") is what CH-8 is measured against.
- GitHub: 4 issues (#12, #23, #26, #50), none about channels. Pull requests by title: #15, #20,
  #21, #35, #41 and #47 touch channels. Their texts, comments and reviews, those of #44, #46,
  #48, #49, #52, #53 and #54, and the 4 issues were searched by keyword: nothing on any entry
  of the ledger. Review threads on lines of code were not read.
- `CHANGELOG.md`: the entries of 0.2.1 about channels, read in full.
- The hand-written models `proofs/tla/channel` and `proofs/tla/waitslots`: their READMEs read, to
  learn what they cover and what they leave out. Their modules were not used for the model here.
  What they leave out, by their own text and configurations:
  - the rendezvous is run with one sender and one receiver (`CH_rdv`, `CH_rdv_gone`);
  - the configurations of the async send have one sender (`CH_bounded_async`,
    `CH_live_bounded`);
  - a task is always polled with the same waker;
  - the clock flavors, the expansion of `select!`, panics.

  CH-1 to CH-7 and CH-9 to CH-11 are each in one of those places. CH-8 is outside for another
  reason: their property about values kept for no receiver (`NoneKeptForNoReceiver`) is stated
  for the unbounded flavor only.

## Findings

Eleven suspected defects: the brief's scenarios have the details and the lines. CH-1 to CH-10
come from this reading. CH-11 was missed by it (the wait of a clock was read and judged right)
and found by the model of the clock, whose first configuration, expected to pass, did not.

- CH-1, CH-2, CH-3: a thread or a task that waits for good in the wait list protocol.
- CH-4: the same consequence in the clock flavors.
- CH-5, CH-6, CH-7, CH-10: `select!` as a macro.
- CH-8: what a bounded channel keeps after its last receiver.
- CH-9: shared state changed before a step that can panic.
- CH-11: a receive of an `after` channel that waits for good after another receiver took the
  message.

Each was checked for a mechanism that makes up for it before it was recorded:

- CH-1: an exchange lost to a *receiver* is harmless, since that receiver then notifies the
  senders and finds the entry. One lost to another *sender* is followed by no notify.
- CH-2: a woken sender that passes nothing on is right on the other two lists, whose waiters all
  wait for the same thing: what it did not find, nobody would. On `acks` each waits for its own
  ticket. The next receive repairs it for the send left behind, and can leave the other one
  behind; the end of the receivers repairs it for all.
- CH-3: the look at the queue that follows the registration takes a value that is still there.
  It does not help when another receiver has taken it, and the entry is gone either way.
- CH-4: none; the timer has only the first waker.
- CH-8: the unbounded channel inside a bounded one does drain when its receiver goes, but that
  receiver is a field of the channel and goes with its last handle.
- CH-9: no unwind guard around the inner send.
- CH-11: none in `recv`, `recv_async` and `select!`, which wait with no time to wake at. A
  `recv_deadline` ends at its deadline. A `tick` is never over, so its next message ends the wait.

## Checked by reading, no defect

- The queue: `try_recv` answers `None` at a load of `head.next` that is null while `head` is the
  last node; `tail` is never behind `head`; a node reached through a retired one is compared and
  never read, because the exchange that would lead to a read fails.
- The order of one sender's values, and the last look for values after `disconnected` was seen.
- The tickets of a rendezvous: the one slot is released only after a value was taken, so a ticket
  is its value's place in the queue, and `taken > ticket` implies that the value was taken.
- `notify_one` stopping at the count, on `senders` and `receivers`: a waiter registered after the
  count was read sees the change when it checks again, and passes the wakeup on.
- A scan that read the end of the chunks before another was linked: the same argument.
- `count` is raised before an entry goes in and lowered after one is taken out, so 0 means none.
- `select!`: the wakeup passed on, the same channel in two arms, a clock beside a live channel.
- `Clock::take`: once per due time.
- An async wait polled with one waker throughout.

## Noted, not recorded as defects

- `select!` tries its arms in order, so a busy first arm starves the others. Its documentation
  does not promise otherwise.
- `is_full` answers `false` on a `bounded(0)` with no send under way. The word has no better
  meaning there.
- Wakers and `unpark` run under kovan's guard (`waitlist.rs:320-324`), so a waker that runs long
  holds back reclamation for that time.
- A value whose destructor panics inside `Channel::drop` leaks the values behind it, and a waker
  whose `clone` panics leaves its cell marked as registering. The panic goes to the caller in both.
- Chunks of a wait list are never given back before the channel goes (documented).
- A thread that already has a caught thread-ID panic (kovan D-1) runs every channel operation with
  no reservation. That is the core crate's finding, not a new one.
