# The clock of `after` and `tick` (`Clock.tla`)

One family of [kovan's TLA+ models](../README.md), which says how to run them. The
[channel family](../channel/README.md) has the channels a sender feeds; this one has the two
that no sender feeds, where a message is a due time on the clock and nothing wakes a receiver
for it but time.

## What is transcribed from the code

`kovan-channel/src/flavors/clock.rs`, and the receives of `flavors/bounded.rs` and `select.rs`
that read it:

- The due word, the one thing receivers share: nanoseconds after the channel's start, or
  `NEVER`, or `DONE` (an `after` that delivered). Every access is one step.
- `Clock::take`: the load, one reading of the clock, and the compare-and-swap that moves the due
  time on (`DONE` for an `after`, the reading plus the interval for a tick, `NEVER` past the
  clock's range), repeated with the value found when it loses.
- `Clock::is_disconnected` of an `after`: `DONE`, or due by now (a second load and a reading of
  the clock).
- `Clock::wait` under `recv` and `recv_deadline`: a take; `next`, one load that says whether the
  channel is over and until when to sleep; the clock against the deadline; the sleep until the
  earlier of the due time read and the deadline, and with neither a park that nothing ends.
  `recv_deadline` then asks `is_disconnected` and takes once more before it says which of
  `Timeout` and `Disconnected` it is.
- `recv_async`'s clock branch: a take; `is_disconnected` and one more take; `next`, which ends
  the future for an `after` taken since, and otherwise hands the runtime's timer the due time
  and the waker of this poll unless both were handed before; with no timer installed the task
  asks to be polled again.
- A `select!` over the channel with a `disconnected` arm: the try, the check for every channel
  disconnected, the registration, `next_due` read before the re-check, the re-check (`is_empty`,
  `is_disconnected`), and the wait until the due time read.
- The world: the clock moves on one unit at a time to the case's end; the timer wakes a waker it
  holds once its instant has passed; an executor polls a task again once the waker of its last
  poll was woken, and in the cases that say so once more with another waker at any time.

A case (`Case`) names the first due time, the interval, how far the clock runs, whether a timer
is installed, and what each receiver does.

## Properties

- `ClockOnce`: a due time is delivered to one receiver, an `after` once in all, and the ticks
  delivered are an interval apart at least.
- `NeverEarly`: no message is delivered before it is due.
- `EndIsSound`: a receive says the channel ended only of an `after` whose message was taken, and
  that its deadline passed only when it has.
- `NoLostWakeup`: once the clock has run to its end and no timer is left to fire, no receiver
  waits for a message that is due, or for the message of an `after` that was taken, or past its
  deadline.
- `TypeOK`: the due word is a time, `DONE` or `NEVER`.

## Findings, and the fix

Both were found by the check of `autospec/kovan-channel` (its `CH-11` and `CH-4`) and are pinned
here.

1. With two receivers of one `after`, the one that did not get the message could wait for good.
   `Clock::wait` read the due word to see whether the channel was over and again to know until
   when to sleep; a message that came due and was taken between the two reads read as one that
   never comes due, and the thread parked with no time to wake at. `recv_async` had the same two
   reads and answered `Pending` with no timer set, and `select!` read the due times after its
   re-check. Fix: one read, `Clock::next`, answers "over", "never" and "due at"; `select!` reads
   the due times before its re-check, so a message taken later was due and the wait ends at
   once, and one taken earlier is an `after` the re-check finds disconnected.
2. A task polled with another waker before its message was due was never woken: `recv_async`
   remembered the due time it had handed the runtime's timer and not the waker, so the timer
   woke the waker of the first poll. Fix: the future remembers which waker went with the due
   time, and hands the timer the waker of a poll that has another.

## Configurations and mutations

| configuration | case | expected |
|---|---|---|
| `CK_after` | an `after` due at 2: a try and a `recv`, a task, a `recv_deadline` that gives up at 1 | pass |
| `CK_tick` | a tick every 2: a `recv`, a task, a `recv_deadline` and a try | pass |
| `CK_select` | an `after` under two `select!` and a try | pass |
| `CK_select_tick` | a tick under two `select!` | pass |
| `CK_no_timer` | two tasks on an `after`, no timer installed | pass |
| `CK_never` | a channel that never comes due: a try and a `recv_deadline`, a task | pass |
| `CK_far` | a tick whose next due time is past the clock's range | pass |
| `CK_taken_recv`, `CK_taken_async`, `CK_taken_select` | a `recv`, a task, a `select!`, each beside a try that takes the message as it comes due | pass |
| `CK_waker` | a task polled once more with another waker before its message is due | pass |
| `CK_waker_tick` | the same on a tick, beside a task that receives twice | pass |
| `CK_mut_wait_two_reads` | finding 1 in `recv`: the due word read for the end and again for the sleep | `NoLostWakeup` |
| `CK_mut_poll_over_is_never` | finding 1 in `recv_async`: `Pending` for an `after` taken since its last look | `NoLostWakeup` |
| `CK_mut_select_due_last` | finding 1 in `select!`: the due times read after the re-check | `NoLostWakeup` |
| `CK_mut_timer_first_waker` | finding 2: the timer is told of another due time, not of another waker | `NoLostWakeup` |
| `CK_mut_due_store` | `take` stores the next due time with no compare-and-swap | `ClockOnce` |
| `CK_mut_early` | `take` delivers one unit before the message is due | `NeverEarly` |
| `CK_mut_no_last_take` | `recv_async` says the channel ended without its last take | `EndIsSound` |
| `CK_mut_deaf_deadline` | `Clock::wait` sleeps past its deadline | `NoLostWakeup` |
| `CK_mut_no_cap` | a tick's next due time past the clock's range is not made `NEVER` | `TypeOK` |
| `CK_wit_done` | a premise: in the tick case every receiver gets through | `NeverDone` |

## What the model leaves out

- A sender's side and the wait lists: these channels have none. A `select!` with an arm of
  another channel is the channel family's; here the one arm is the clock's.
- A `park` or a sleep that ends early: `Clock::wait` then looks again, which can only end a wait
  sooner.
- A timer that wakes before its instant, or drops the waker it was given: `set_timer`'s contract
  rules both out.
- Due times past the end of the clock's range but for `NEVER`, and the build without `std`,
  where a wait is a loop that looks again.

## Code map

| action | function | code |
|---|---|---|
| `TakeLoad`, `TakeNow`, `TakeSwap` | `Clock::take` | `clock.rs:109-134` |
| `DiscLoad`, `IsDue`, `IsDueNow` | `Clock::is_disconnected`, `is_due`, `due` | `clock.rs:160-162`, `clock.rs:165-167`, `clock.rs:149-154` |
| `Start`, `First` | the `try_recv` that `recv`, `recv_deadline` and `try_recv` begin with | `bounded.rs:543-576` |
| `WaitTake`, `WaitNext`, `WaitNow`, `WaitUntil`, `WaitSleep` | `Clock::wait`, `next` | `clock.rs:172-198`, `clock.rs:137-146` |
| `UntilDisc`, `UntilTake`, `UntilEnd` | `Receiver::recv_deadline`'s clock branch | `bounded.rs:661-671` |
| `PollTake`, `PollDisc`, `PollTake2`, `PollLast`, `PollNext` | `recv_async`'s clock branch | `bounded.rs:770-801` |
| `Poll`, `FireOne` | the executor and the runtime's timer (`set_timer`) | `clock.rs:33-42` |
| `SelTake`, `SelDisc`, `SelTake2`, `SelLast` | `select!`, steps 1 and "every channel disconnected" | `select.rs:101-129` |
| `SelReg`, `SelKeep`, `SelEmpty`, `SelDisc2`, `SelQuit`, `SelDue` | `select!`, steps 2 to 4 | `select.rs:131-202` |

## TLC results

The run recorded in `tlc-run.txt` (4 workers for a passing configuration, one for a violation, at
low priority on a 16-core machine shared with other heavy work): 22 of 22 configurations match
`EXPECTED.txt`, in 77 s of TLC time. The passing ones, largest first: `CK_tick` (269,412 distinct
states, 10 s), `CK_after` (77,758, 6 s), `CK_select` (55,388, 5 s), `CK_waker_tick` (21,170, 3 s),
`CK_select_tick` (4,025, 2 s), `CK_no_timer` (1,119, 2 s), `CK_taken_select` (609, 2 s), `CK_never`
(364, 2 s), `CK_taken_async` (338, 2 s), `CK_taken_recv` (262, 2 s), `CK_waker` (186, 2 s), `CK_far`
(22, 2 s). The witness `CK_wit_done` reaches a clock that is over after 230,362 distinct states (19
s); every mutation breaks its property within 3 s.
