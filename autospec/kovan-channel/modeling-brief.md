# Modeling brief: kovan-channel, the queue, the wait lists and what is built on them

Source: this repository at `db65b61` (kovan 0.2.7, pull request #53's head). `kovan-channel/`
is byte for byte the crate of kovan 0.2.6 (`7355dc8`). Every `file:line` below is in
`kovan-channel/src/` at that revision; `unbounded.rs`, `bounded.rs` and `clock.rs` are in
`flavors/`. Audit trail: `analysis-report.md`. Defects as data: `defect-ledger.json`.

## 1. System overview

- **System:** kovan-channel, Rust, 3,091 lines of library code (`bounded.rs` 841,
  `unbounded.rs` 622, `waitlist.rs` 591, `signal.rs` 501, `select.rs` 200, `clock.rs` 167, the
  rest 169), unit tests included.
- **Category B (concurrent / lock-free).** Every step is a load, a store, a swap or a
  compare-and-swap of one shared word; there is no lock, no thread of the crate's own, no disk.
- **Structure:**
  - The *unbounded* flavor is a Michael and Scott queue on kovan's `Atomic`, plus one wait list
    for its receivers (`unbounded.rs:41-54`).
  - The *bounded* flavor is an unbounded channel with a counter of reserved slots (`len`), a
    wait list for its receivers and one for its senders (`bounded.rs`). `bounded(0)` is a
    bounded channel of one slot whose sends also wait until their value was taken: a ticket per
    send (`sent`), a count of values taken (`taken`) and a third wait list (`acks`).
  - A *wait list* is a set of slots in chunks of 8, each holding one registration
    (`waitlist.rs`). A waiter is a `Signal` (a parked thread) or an `AsyncSignal` (a task, with
    a waker cell of its own, `signal.rs:260-432`).
  - `select!` is a macro over `try_recv`, `is_empty`, `is_disconnected`, `register_signal`,
    `unregister_signal`, `wake_one_waiter` and `next_due` (`select.rs`).
  - `after` and `tick` are bounded channels whose messages are read from one word, the due time
    (`clock.rs`); `never` is an unbounded channel with no sender.
- **The protocol everything rests on** (`waitlist.rs:18-89`): a waiter registers, fences,
  checks its condition again and only then waits; whoever changes the condition publishes the
  change, fences, and only then looks at the wait list. A wakeup goes to one waiter; one that
  does not use it passes it on.
- **Concurrency model:** threads and async tasks; what they share is the channel behind an
  `Arc`. Reclamation is kovan's and is taken as its documentation states it.

## 2. Scenarios

### Scenario 1: register against wake

**Mechanism**: two parties each write one place and then read the other's: a waiter its
registration and then the condition, a notifier the condition and then the registrations. With
any of the four steps out of place both can miss each other.

**Evidence**:
- Contract: `waitlist.rs:18-62`; the callers' part of it at `bounded.rs:270-294`, `469-479`.
- Historical (reference only): R7 and R8 of the project's ledger of regressions, the eight
  defects of pull request #35, `ebdffd9` (0.1.18).
- Code analysis: every blocking and async operation follows it (`unbounded.rs:342-384`,
  `410-470`, `552-586`; `bounded.rs:181-231`, `244-257`, `381-412`, `559-597`, `635-695`,
  `746-778`; `select.rs:124-196`). What needs a model: the scan of `notify_one`, which stops
  after as many entries as the count said (`waitlist.rs:294-316`); the entry a waiter takes back
  (`341-353`); the slot taken over from an entry that no longer waits (`259-277`); the chunk
  linked while a scan runs (`193-226`); the waker cell's two-bit state (`signal.rs:342-430`).

**Affected code paths**: `register`, `notify_one`, `notify_all`, `abandon`, `unregister`,
`take`, `Signal`, `AsyncSignal`, `AtomicWaker`, and every caller.

**Suggested modeling approach**:
- Variables: per list the slots (an entry is a signal and its ticket), the count, the next
  ticket, the number of chunks; per signal its state; per async signal the waker cell and its two
  bits; per thread a parked flag with its token; per task a woken flag.
- Actions: one for each load, store, swap and compare-and-swap, the scan one slot at a time.
- Granularity: the finest. The decrement of the count is apart from the take of the entry.

**Priority**: High
**Rationale**: a lost wakeup is a hang, and no later event has to repair it.

### Scenario 2: a wakeup given to a waiter that cannot use it

**Mechanism**: `notify_one` wakes the oldest registration. That is right when every waiter on
the list waits for the same thing. A waiter that is woken and cannot use the wakeup must pass it
on, or the waiter it was meant for sleeps on.

**Evidence**:
- Code analysis:
  - The senders of a rendezvous wait on `acks` for *their own* ticket, and `try_recv` wakes one
    of them, the oldest registration it saw (`bounded.rs:509-521`). A sender woken for another's
    ticket registers again and passes nothing on (`bounded.rs:244-257`, `359-375`). The later
    sender can be the first on the list, since the slot is given back before the value is
    counted; and the scan can pass the older entry over, since it stops after as many entries
    as the count said, which is argued for an event that any waiter can take
    (`waitlist.rs:292-297`). (CH-2)
  - An async operation polled again with another waker stores it in its signal
    (`waitlist.rs:450-454`) without looking whether a notifier has woken that signal since the
    poll began (`waitlist.rs:442-446`). The notifier then woke the old waker, the entry is gone,
    and nothing wakes the new one. (CH-3)
  - `select!` passes a wakeup on when it takes another arm's value (`select.rs:85-99`,
    `111-113`) and when it does not wait after all (`168-172`): checked, sound.
- Historical: R8 (a `select!` took a wakeup and left a waiter parked) is the same mechanism in
  another caller. Reference only.

**Affected code paths**: `Channel::try_recv`, `wait_taken`, `poll_taken`, `AsyncWait::register`,
`AsyncWait::begin_poll`, `select!`.

**Suggested modeling approach**:
- Variables: `sent`, `taken`, the list `acks`; per task the waker of its last poll.
- Actions: a rendezvous send and receive at full granularity; a poll with a waker that may
  differ from the last one's.
- Granularity: the receiver's three steps (`len`, `taken`, the notify) apart from each other.

**Priority**: High
**Rationale**: both are reachable from safe code and leave a thread or a task waiting for good.

### Scenario 3: a wait that begins while its condition holds

**Mechanism**: an operation decides to wait from the result of a step that can fail for a
reason other than the condition it waits for.

**Evidence**:
- `SendFuture::try_send` makes one compare-and-swap of `len` and answers `false` both when the
  channel is full and when another sender's reservation won the exchange
  (`bounded.rs:333-353`). `poll` takes either as "full": it registers, tries once more, and
  answers `Pending` (`bounded.rs:388-411`). Two exchanges lost in one poll leave the send waiting
  with room free. The blocking `send` retries (`bounded.rs:229-230`). (CH-1)

**Affected code paths**: `SendFuture::try_send`, `SendFuture::poll`.

**Suggested modeling approach**: `len` loaded and exchanged in two actions; a capacity above
the number of values sent, so that "waits with room" is a state a check can name.

**Priority**: High
**Rationale**: the send completes only when a receive comes, so a program that first awaits its
sends and then receives hangs.

### Scenario 4: the queue: loss, duplication, order, capacity, disconnection

**Mechanism**: a value is linked by one exchange, taken by another, moved out by a third step;
a receiver concludes "empty and disconnected" from two loads of different words.

**Evidence**:
- Code analysis: the link, the lagging tail and its helpers (`unbounded.rs:203-248`,
  `270-325`); the value moved out after the exchange of `head` (`319`); the last look after
  `disconnected` (`338-340`, `357-360`, `381-383`); the slot reserved before the value is linked
  and released after it was taken (`bounded.rs:207-218`, `508-511`). No defect suspected.
- What is left when the receivers go: the last receiver of an unbounded channel drops what is
  queued (`unbounded.rs:153-164`). The bounded flavor only marks itself and wakes its senders
  (`bounded.rs:122-135`), so its queued values stay until the last sender goes. The project's
  rule after R12 is that both flavors share one contract. (CH-8)
- Historical (reference only): `ebdffd9` (a loss at disconnection), R9, R12.

**Affected code paths**: `send`, `try_recv`, `is_empty`, `Sender::drop`, `Receiver::drop`,
`Channel::drop` of both flavors.

**Suggested modeling approach**:
- Variables: per node its value and its link; `head`, `tail`; `len`; the handles counted and the
  two flags; per value who has it.
- Actions: each load and exchange; the drop of a handle in its two steps.
- Granularity: the finest in the configurations about the queue. In larger ones a queue
  operation may be one step, if the fine ones show that it behaves as one.

**Priority**: High
**Rationale**: the crate's basic promise.

### Scenario 5: `select!` takes one message, and lets go of the others

**Mechanism**: one signal registered on several lists; the macro's own control flow around the
caller's code.

**Evidence**:
- Code analysis, the protocol (`select.rs:93-197`): no defect suspected.
- Code analysis, the macro as a macro:
  - `$rx` is an expression and is evaluated at every use, up to ten places
    (`select.rs:48`, `87-88`, `96`, `108`, `110`, `134-135`, `151-154`, `166-170`, `181`, `194`).
    An arm that makes its channel in place, `_ = after(limit) => ...`, waits on a new clock each
    pass and never fires. (CH-5)
  - The body is expanded inside the macro's `loop` (`45-56`, `93-197`), so an unlabelled `break`
    or `continue` in it acts on that loop and not on the caller's. (CH-6)
  - `if let Some($name) = $rx.try_recv()` with a pattern that can fail takes the message, does
    not match, and drops it (`48`, `96`, `110`). (CH-7)
  - The `use` items at `77-79` are visible in the caller's body and shadow the caller's own
    `Arc`, `Ordering`, `fence` and `Signal`. (CH-10)

**Affected code paths**: `select!`, `register_signal`, `unregister_signal`, `wake_one_waiter`.

**Suggested modeling approach**: a select operation over two channels beside plain receivers on
each, every use of the arms in order; the same channel in both arms. The four macro defects are
about expansion, not interleaving: code review and tests.

**Priority**: High
**Rationale**: the crate's only operation that spans channels.

### Scenario 6: the timer flavors against their clock

**Mechanism**: the due time is one word; a receive that finds it past moves it on with one
exchange. A task waits for it through the runtime's timer.

**Evidence**:
- `Clock::take` (`clock.rs:94-119`): one exchange a due time, no defect suspected.
- What a receive asks before it waits is several loads of the due word: whether the channel is over
  (`clock.rs:133-135`, `150`), then when the message is due (`157`; `bounded.rs:729`;
  `select.rs:181`). An `after` whose message another receiver takes in between is not over by the
  first and due never by the second, and the receive waits with nothing to end it. (CH-11: missed
  when this brief was written, found by the model.)
- `recv_async` remembers the due time it gave to the timer and not the waker
  (`bounded.rs:709-711`, `732-737`): a second poll before that time with another waker schedules
  nothing, and the timer wakes the first one. (CH-4)

**Affected code paths**: `clock.rs`, the clock branches of `bounded.rs:526-529`, `551-553`,
`616-626`, `721-745`, `select.rs:176-190`.

**Suggested modeling approach**: a specification of its own: a clock that advances, the due word
with its two special values, receivers that take, sleep, or are woken by a timer that holds the
waker it was given. Each load of the word and each reading of the clock is a step.

**Priority**: Medium
**Rationale**: one shared word; two defects, one about wakers and one about the word read twice.

### Scenario 7: shared state raised before a step that can panic

**Mechanism**: kovan's `pin()` panics when every thread ID is handed out. The channel pins
inside operations that have already changed shared state.

**Evidence**:
- A bounded send raises `len` (and `sent`) and then sends into the inner channel, whose `send`
  pins (`bounded.rs:207-218`, `338-348`; `unbounded.rs:201`). A caught panic there leaves the slot
  reserved for good; in a rendezvous the tickets stay one ahead of the count of values taken, so
  every later send waits for good. (CH-9)
- The drop of the last sender (or receiver) sets its flag and then pins to wake the waiters
  (`unbounded.rs:126-134`, `153-164`; `bounded.rs:93-102`, `122-135`; `waitlist.rs:381-385`). A panic
  there leaves them waiting beside the end of the channel. (CH-9)
- `WaitList::register` raises the count and then pins (`waitlist.rs:245-255`): the count stays
  one too high, which costs later notifies a full scan and breaks nothing.

**Affected code paths**: as listed.

**Suggested modeling approach**: none (sequential, one thread); code review and a test.

**Priority**: Low
**Rationale**: needs 65,536 thread IDs handed out, and a program that lives on after the panic.

## 3. Modeling recommendations

### 3.1 Model

- **The queue** (Scenario 4): `send`, `try_recv`, `is_empty`, one action per load or exchange;
  the node a receiver took keeps its value until the action that moves it out.
- **The wait lists** (Scenarios 1, 2): register, notify one, notify all, abandon, unregister,
  one slot at a time; slots per chunk and the number of chunks are constants, so that a second
  chunk is linked in a small model.
- **The signals** (Scenario 1): the three states, the parked thread with its token, the waker
  cell at the granularity of its atomic operations, the wake of a task.
- **The operations**: blocking `send`, `recv`, `recv_deadline` (its deadline may pass at any
  step), `try_recv`; async send and receive with a choice of waker at each poll and a drop of the
  future while it is pending; `select!` with two arms; the drop of a sender and of a receiver.
- **The rendezvous** (Scenario 2): the ticket, the count of values taken, `acks`.
- **The clock** (Scenario 6): its own specification.
- **How they interact**: a bounded operation runs queue actions, then list actions of up to
  three lists; a `select!` runs list actions of several channels with one signal; a waiter that
  goes away runs the notifier's actions itself.

### 3.2 Do not model

- **Memory orderings and fences**: the model is sequentially consistent, where the fence of the
  protocol is a step that does nothing. Whether the orderings give that is argued in the code
  (`waitlist.rs:40-62`) and tested by the repository's Miri and shuttle runs, not here.
- **Reclamation**: a node or an entry stays readable while a thread that pinned may hold it.
  That is kovan's contract. Where kovan breaks it (D-1 to D-3 of `autospec/kovan`, a thread with
  no reservation) this crate's reads are unprotected too. The model does check that a node is
  retired once and by one thread.
- **The values of the counters at their ends** (`u64` tickets, `usize` counts).
- **The macro's expansion** (CH-5, CH-6, CH-7, CH-10) and **panics** (CH-9): code review, tests.
- **wasm32 builds**, the `recycle` feature.

### 3.3 Fault model

| Fault | Effect in this system | Relevant to |
|-------|-----------------------|-------------|
| Thread interleaving | Any party can stop between two atomic operations | baseline |
| A party that stops for good | A receiver that stopped between taking a value and its notify holds that wakeup back. Not a fault of the crate: checks at rest assume every started operation goes on | 1, 2 |
| A deadline passes | At any step of `recv_deadline`; a `select!` with a clock arm wakes by itself | 1, 5 |
| A future is dropped while pending | Its entry, its signal and the wakeup it may hold go away (`bounded.rs:418-425`, `784-788`, `unbounded.rs:591-595`) | 1, 2 |
| A future is polled again with another waker, or without having been woken | Allowed by `Future::poll`'s contract: only the last waker counts | 2, 6 |
| A spurious unpark | `park` may return with no token (`signal.rs:199-203` filters it) | 1 |
| The last handle of a side goes while the other side operates | The flags, then the notify of all | 4 |
| A thread-ID panic, caught | 7 | 7 |

### 3.4 Assumptions

- kovan's documented contract: a value loaded through a live guard stays allocated until the
  guard is dropped; a retired node is freed once.
- `thread::park` and `unpark` as the standard library documents them.
- An executor polls a task again once its last waker was woken.
- One party polls a future at a time (`&mut`), and an operation borrows a handle, so a side with
  an operation in flight has a live handle.
- A caller of `register_signal` keeps the contract its documentation states.

## 4. Proposed extensions

| Extension | Variables | Purpose | Scenario |
|-----------|-----------|---------|----------|
| Queue | `next`, `val`, `head`, `tail`, per value its place | loss, duplication, order | 4 |
| Reservation | `len`, `Cap` | capacity, a wait with room | 3, 4 |
| Wait lists | `slot`, `count`, `ticket`, `chunks` | lost wakeup, entries left behind | 1, 2 |
| Signals | `sig`, `parked`, `token` | one wakeup, one waiter | 1 |
| Waker cell | `cell`, `bits`, `woken` | register against wake inside a signal | 1, 2 |
| Rendezvous | `sent`, `taken` | an acknowledgement for each send | 2 |
| Handles | `senders`, `receivers`, the two flags | disconnection | 4 |
| Clock | `now`, `due` | once, never early | 6 |

## 5. Proposed invariants

| Invariant | Type | Description | Targets |
|-----------|------|-------------|---------|
| TakenOnce | Safety | a value is moved out at most once, and only a value that was sent | Scenario 4 |
| FifoPerSender | Safety | the values of one sender are taken in the order it sent them | Scenario 4 |
| NoLoss | Safety (at rest) | a value whose send returned while a receiver lived is taken, queued, or was dropped with the last receiver | Scenario 4 |
| RetiredOnce | Safety | a node and an entry are retired once, and never while still linked | Scenarios 1, 4 |
| Capacity | Safety | the queue never holds more values than slots reserved, nor more slots than the capacity | Scenarios 3, 4 |
| NoneIsSound | Safety | `try_recv` answers `None` only if the queue was empty at some step of it; a receive answers "disconnected" only when no value is left or can come | Scenario 4 |
| CountCovers | Safety | a list's count is never below the entries in its slots | Scenario 1 |
| OneEntry | Safety | a signal has at most one entry on a list per registration, and a finished wait has none | Scenario 1 |
| CellExclusive | Safety | a waker cell is never written by two parties (that a wake that meets a registration is delivered shows in NoLostWakeup) | Scenario 1 |
| NothingKept | Safety (at rest) | no value is left in a channel whose receivers are gone | Scenario 4 |
| AckedOnlyIfTaken | Safety | a rendezvous send returns only once its value was taken or the receivers are gone | Scenario 2 |
| SelectTakesOne | Safety | a `select!` returns with the value of exactly one arm and leaves no entry | Scenario 5 |
| NoLostWakeup | Safety (at rest) | when no step is left to take, no waiting party has its condition true: no receiver waits beside a value, no sender beside room, no rendezvous send whose value was taken, no one beside a disconnection | Scenarios 1, 2, 3 |
| AllDone | Liveness | under weak fairness every operation that can complete completes; a small configuration, to show that the safety form means the same | Scenarios 1, 2 |
| ClockOnce, NeverEarly, EndIsSound | Safety | an `after` delivers once, a due time of a `tick` is delivered to one receiver, none before it is due; a receive answers "over" only after the message was taken | Scenario 6 |

## 6. Findings pending verification

### 6.1 Model-checkable

| ID | Description | Expected invariant violation | Scenario |
|----|-------------|----------------------------|------------|
| MC-1 | Can an async send wait while the channel has room (CH-1)? | NoLostWakeup | 3 |
| MC-2 | Can a rendezvous send wait after its value was taken, with two senders and one receiver (CH-2)? | NoLostWakeup | 2 |
| MC-3 | Can an async operation polled with a new waker wait for good while its condition holds (CH-3)? | NoLostWakeup | 2 |
| MC-4 | Can a task awaiting a clock be left asleep past the due time (CH-4)? | NoLostWakeup of the clock specification | 6 |
| MC-5 | Can the scan of `notify_one`, which stops at the count, pass over a waiter that needed the wakeup, on lists whose waiters all wait for one thing? | NoLostWakeup | 1 |
| MC-6 | Can the waker cell lose a wake or be written by two parties? | CellExclusive, NoLostWakeup | 1 |
| MC-7 | Can a value be lost, taken twice or out of order, also at disconnection? | TakenOnce, FifoPerSender, NoLoss, NoneIsSound | 4 |
| MC-8 | Can a `select!` leave a wakeup unused beside a waiter, or an entry on a list? | NoLostWakeup, OneEntry, SelectTakesOne | 5 |
| MC-9 | Does a bounded channel keep values nobody can take after its last receiver is gone (CH-8)? | NothingKept | 4 |
| MC-10 | Can a receive of a clock wait for good once another took its message (CH-11)? Added after the model answered it. | NoLostWakeup of the clock specification | 6 |

### 6.2 Defect ledger

| ID | Location | Trigger | Wrong behavior | Evidence | Category | Verification | Scenario | Known |
|----|----------|---------|----------------|----------|----------|--------------|----------|-------|
| CH-1 | `bounded.rs:333-353`, `388-411` | Several `send_async` on one bounded channel at once | A send that loses the exchange of `len` twice in one poll answers `Pending` with room free, and only a later receive wakes it | The blocking `send` retries at `229-230`; `try_send` answers one `false` for two causes | concurrency | MC | 3 | none |
| CH-2 | `bounded.rs:244-257`, `359-375`, `509-521`, `waitlist.rs:287-336` | Two sends under way on `bounded(0)`, and one receive: the second send waits for its value to be taken before the first does, or the scan of `notify_one` passes the first's entry over | The wakeup for one send's value goes to another send, which waits again and passes nothing on; the send whose value was taken stays parked until another receive or a disconnection | The wait is for `taken > ticket`, a condition of one sender; `notify_one` wakes one entry, the oldest it saw | concurrency | MC | 2 | none |
| CH-3 | `waitlist.rs:442-454` | A pending `recv_async` or `send_async` is polled again with another waker while a notifier wakes it | The old waker is woken, the entry is gone, the poll answers `Pending`: nothing ever wakes the new waker | `begin_poll` looks at the signal before `register` stores the waker, and nothing looks after | concurrency | MC | 2 | none |
| CH-4 | `bounded.rs:709-711`, `732-737` | `recv_async` on `after` or `tick`, a timer installed, polled twice before the due time with different wakers | The timer wakes the first waker only | `scheduled` holds the time and not the waker | concurrency | MC | 6 | none |
| CH-5 | `select.rs:96`, `134-135`, `181` and every other `$rx` | An arm whose channel expression makes a channel, as `after(limit)` | Each use makes a new channel: a timeout arm never fires and the `select!` waits for good | macro expansion | control flow | CR | 5 | none |
| CH-6 | `select.rs:45-56`, `93-197` | An unlabelled `break` or `continue` in an arm's body | It acts on the macro's own `loop`: the caller's loop goes on, or the `select!` runs again | macro expansion | control flow | CR | 5 | none |
| CH-7 | `select.rs:48`, `96`, `110` | An arm with a pattern that can fail to match | A message that does not match is received and dropped | `if let Some($name) = $rx.try_recv()` | data loss | CR | 5 | none |
| CH-8 | `bounded.rs:122-135` | The last receiver of a bounded channel goes while values are queued and a sender lives | The values are kept until the last sender goes, not dropped as in the unbounded flavor; a queued request that holds the sender of its answer keeps its client waiting | `unbounded.rs:153-164`; the rule of R12 | resource | MC | 4 | none |
| CH-9 | `bounded.rs:207-218`, `333-348`; `unbounded.rs:201`; `waitlist.rs:381-385` | `pin()` panics (every thread ID handed out) inside a bounded send, or inside the drop of the last sender or receiver, and the program lives on | The slot stays reserved for good, so an empty channel is full; the waiters are not woken by the end of the channel | `len`, `sent` and the flags are changed before the pin | low-level | CR | 7 | none |
| CH-10 | `select.rs:77-79` | An arm's body uses its own `Arc`, `Ordering`, `fence` or `Signal` | The macro's imports shadow them: `Ordering::Less` in a body does not compile | `use` items are not hygienic | low-level | CR | 5 | none |
| CH-11 | `clock.rs:145-166`, `133-135`; `bounded.rs:726-743`; `select.rs:162`, `179-190` | Two receivers of one `after` channel: one takes the message between the other's look for the end and its look for the due time | The other's `recv`, `recv_async` or `select!` waits for good, on a channel that is disconnected | the due word is loaded once for each question, and `due()` answers `None` both for "never" and for "taken" | concurrency | MC | 6 | none |

## 7. Reference pointers

- Audit trail: `analysis-report.md`.
- Key source: `waitlist.rs:183-471`; `signal.rs:141-248`, `318-431`, `435-498`;
  `unbounded.rs:79-164`, `190-480`, `552-595`; `bounded.rs:80-135`, `179-257`, `315-435`,
  `505-797`; `select.rs:75-199`; `clock.rs:59-167`.
- Reference: Michael and Scott, the non-blocking queue.
- Hand-written models in this repository, read for what they leave out and not used to build
  this one: `proofs/tla/channel`, `proofs/tla/waitslots`.
- Ledger of past defects: `docs/REGRESSIONS.md` (R4, R6, R7, R8, R9, R12, R14).
