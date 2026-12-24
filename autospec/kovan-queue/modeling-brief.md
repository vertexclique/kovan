# Modeling brief: kovan-queue, the bounded queue, the segment queue and the disruptor

Source: this repository at `db65b61` (kovan 0.2.7). Every `file:line` below is in
`kovan-queue/src/` at that revision. The crate is byte for byte the same in kovan 0.2.6.
Audit trail: `analysis-report.md`. Defects as data: `defect-ledger.json`.

## 1. System overview

- **System:** kovan-queue, Rust, 2,196 lines with comments (`seg_queue.rs` 968,
  `disruptor.rs` 864, `array_queue.rs` 222, `utils.rs` 76, `lib.rs` 66).
- **Category B (concurrent / lock-free).** Every step is an atomic instruction on shared
  words, or a mutex and condition variable step in one wait strategy. No message passing,
  no disk.
- **Three structures that share no state**, so three models:
  - `ArrayQueue` (`array_queue.rs`): a bounded queue for many producers and many consumers.
    Each slot has a stamp that says which lap may use it next (Vyukov's scheme). It does not
    use kovan.
  - `SegQueue` (`seg_queue.rs`): an unbounded linearizable queue, a linked list of segments
    of 32 cells. A push claims a cell with a fetch-add on the tail word, a pop with a
    compare-and-swap on the head word (after LCRQ and FAAArrayQueue). Segments are reached
    through kovan's `Atomic` and retired through kovan.
  - `disruptor`: a ring of events, a sequencer for one or for many producers, consumers that
    each see every event, three wait strategies, and a facade that starts one thread for each
    handler (after the LMAX design). The list of gating sequences is a kovan `Atom`.
- **Deviations from the references that matter here:**
  - `ArrayQueue` counts laps of `2 * capacity` so that capacity 1 works
    (`array_queue.rs:52-62`). `is_full` reads head before tail (`201-206`); the reference
    implementation reads tail first.
  - `SegQueue`'s pops claim by compare-and-swap, and only after they found the cell, because
    kovan protects a segment only for a guard that loaded it while it was reachable
    (`seg_queue.rs:44-50`, `765-790`). Every step of a walk is checked against the head
    pointer (`616-652`).
  - The disruptor's blocking strategy sleeps until the *dependent* sequencer moves
    (`disruptor.rs:390-402`); the reference sleeps on the producer's cursor and then spins on
    the dependent one. Its many-producer cursor is the *claimed* sequence (`226-228`).
- **Concurrency model:** OS threads. `ArrayQueue` and `SegQueue` have no thread of their own.
  The disruptor's facade spawns one thread a handler and joins them when the `Producer` is
  dropped (`638-651`, `839-863`).
- **What is taken from kovan as given:** a segment that a guard loaded through
  `Atomic::load` while it was reachable (linked, not yet retired) stays allocated until the
  guard is dropped (`kovan/src/atomic.rs`, docs of `load`); `retire_reclaimable` frees a node
  only after every such guard is gone; `pin()` panics when no thread ID is left.

## 2. Scenarios

### Scenario 1: the stamp protocol of `ArrayQueue`, under contention and across the wrap

**Mechanism**: a position is claimed on `head` or `tail`, and the slot it names is handed
over by a stamp stored later. Between the two the slot belongs to one thread, and every other
thread has to tell from the stamp alone whether to wait, to go on, or to answer full or empty.

**Evidence**:
- Historical (reference only): capacity 1 let a second push overwrite an unpopped value and
  left `pop` spinning for good, because the stamp of an occupied slot and of a slot free for
  the next lap were equal (issue #18, fixed by the lap of `2 * capacity`).
- Code analysis:
  - push: claim `115-118`, value write `120-122`, stamp `123`. pop: claim `160-163`, value
    read `165`, stamp `168-169`. The value accesses are not atomic: they rely on the stamp.
  - full: stamp one lap back `126`, then the head again `132-134`. empty: stamp equal to the
    head `172`, then the tail again `176-178`.
  - positions wrap at `usize::MAX + 1`: `next_lap` `95-97`, `wrapping_add` at `126`, `133`,
    `169`, plain additions at `111`, `123`, `126`, `154`, `156`.
  - `is_empty` `194-198` reads head, then tail. Both only move forward, so equal values mean
    the queue was empty when the tail was read. `is_full` `201-206` reads them in the same
    order, and there the argument fails: the tail may have moved, together with the head,
    after the head was read. The two values can be one lap apart though the queue never held
    more than one element. (D-1)

**Affected code paths**: `push`, `pop`, `is_empty`, `is_full`, `Drop`.

**Suggested modeling approach**:
- Variables: `head`, `tail`, `stamp[slot]`, `val[slot]`, per thread the position and stamp it
  read. Ghost: how many pushes and pops claimed, and for each running call whether the queue
  was empty, full, not empty, not full at some state of the call.
- Actions: each load, compare-and-swap, value access and stamp store its own action; the
  fence and the load after it one action.
- Positions modulo a small number that is a multiple of the lap, started just below it, so
  the wrap is inside the search.

**Priority**: High
**Rationale**: the task's first priority; the crate's most used structure; one defect found by
reading.

### Scenario 2: a segment of `SegQueue` handed over, passed and retired while others walk

**Mechanism**: the claim words move first and the segment pointers follow, so for a while a
thread holds a segment that the words have left, and walks forward through links of segments
that may be retired. kovan protects only what was reachable when it was loaded.

**Evidence**:
- Historical (reference only): a walk stepped onto a successor loaded from a segment that was
  already passed (fixed in `e338638`); the repository's own model plants that defect as
  `walk_unchecked`.
- Code analysis (no defect suspected; the contracts to model):
  - `locate` `623-652`: load the successor, then load the head pointer, and go on from the
    head pointer when it has passed that successor.
  - `catch_up_head` `699-732`: the tail pointer is moved off a segment before the head
    pointer is, the winner of the head pointer's compare-and-swap retires.
  - `advance_tail` `554-571`, `advance_tail_word` `576-588`, `catch_up_tail` `592-609`: helped
    by every thread that finds the word or the pointer behind.
  - `compare_exchange` on `next` returns the found pointer without protection (`531-532`); it
    is only ever used as an operand of a later compare-and-swap (`543`, `568`).
  - A segment made and not linked is kept for the push's next full segment, its ID rewritten
    (`465-467`, `511-522`), or freed directly (`545-548`): it was never shared.
  - A retired segment must hold no value (`Header`, points 1 and 2, `227-237`), because
    `free_segment` drops none.

**Affected code paths**: `push`, `pop_pinned`, `try_pop_pinned`, `is_empty_drained`,
`drained`, `locate`, `advance_tail*`, `catch_up_*`, `Drop`.

**Suggested modeling approach**:
- Variables: `node[n]` (ID, successor, cell states and values, status: private, linked,
  retired, freed), the two words and the two pointers, per thread the set of nodes its guard
  protects.
- The reclamation is the documented contract and no more: a retired node may be freed as soon
  as no live guard loaded it while it was reachable. Freed nodes are allocated again, so an
  address can come back.
- Actions: every load and compare-and-swap of a walk its own action; the claim of a pop and
  its swap of the cell separate.
- Granularity matters: folding a walk into one step would hide exactly the defects of this
  scenario.

**Priority**: High
**Rationale**: memory safety; the only place of the crate that depends on kovan's contract in a
subtle way.

### Scenario 3: what `SegQueue` answers

**Mechanism**: an answer is computed from words read one after the other while both ends move:
empty, busy, not empty, a length; and the order of the values is the order of the claims, not of
the writes.

**Evidence**:
- Historical (reference only): the earlier design scanned for the first written cell, so a pop
  could return a producer's second value before its first (`8f23270`).
- Code analysis (no defect suspected):
  - `classify` `355-379`, read head then tail (`657-661`): empty when every claimed cell is
    claimed by pops and no successor can exist; drained when only the segment's `next` tells.
  - `take` `324-333`: a pop that finds its cell empty takes it out of play; the push finds its
    compare-and-swap failing (`489-500`) and claims again.
  - `try_pop` answers `Busy` from a cell state read after the words (`851-852`).
  - `len` `882-893` is two loads with no re-check: an upper bound while others work, and 0
    for a moment while a push that links a segment is in progress. Documented as an
    approximation (`876-881`).
  - `Drop` `943-968` walks from the head pointer and drops the value of every `FULL` cell.

**Affected code paths**: `classify`, `view`, `drained`, `pop`, `try_pop`, `is_empty`, `take`,
`Drop`.

**Suggested modeling approach**: ghost position of every completed push and the highest
completed position at each push's start; per call, whether a completed value was in the queue at
every state so far. No fixed linearization point is assumed for a push.

**Priority**: High
**Rationale**: no element lost or duplicated, first in first out, and truthful answers are the
queue's contract.

### Scenario 4: one slot of the ring, one writer, readers only after the publish

**Mechanism**: a slot is written through a raw pointer by the producer that claimed it and read
by every consumer. What keeps them apart is three numbers: the claimed sequence, the published
sequence, and the lowest sequence every consumer has finished.

**Evidence**:
- Historical (reference only): R10 (a size that is not a power of two made the sequencer and the
  ring disagree on slots), fixed by `ring_capacity`.
- Code analysis:
  - One producer: `next` `107-128` waits while `next - size` is above the lowest consumer
    sequence; `publish` `130-133`. Many producers: `next` `199-218`, `publish` `220-224`
    stores the sequence itself in the slot's availability entry, `is_published` `254-257`
    compares it, so an entry of an earlier lap does not count.
  - A consumer moves its sequence only after the whole batch was handled (`691-701`).
  - The producer's list of gating sequences is empty until `start` has spawned the consumers
    (`844-854`); nothing is published before `start` returns.
  - With one producer the answer of the wait strategy is used unchecked (`149-151`). The
    strategy is a safe public trait (`261-273`), and it is handed the sequencers, whose `next`
    and `publish` are safe methods. So a program without one `unsafe` block can make a consumer
    read a slot while the producer writes it. (D-7)
  - Added after the model checking, which found it: the gate only asks how far the consumers
    are (`204-215`). With many producers and nothing in the gating list nobody asks whether the
    producer that had the slot one turn before is done with it, and two producers write one
    slot. `Producer::publish` takes the claim alone for exclusive access (`631`). (D-11)

**Affected code paths**: both sequencers, `ProcessingSequenceBarrier::wait_for`,
`BatchEventProcessor::run`, `Producer::publish`.

**Suggested modeling approach**: `slot[i]` holds the sequence whose event is in it; a write and a
read of a slot are actions; two threads that are both about to access one slot, one of them to
write, are a data race. Each load of a gating sequence and of an availability entry its own action.

**Priority**: High
**Rationale**: memory safety and the disruptor's basic contract.

### Scenario 5: a thread that waits for something nobody will do

**Mechanism**: every wait of the disruptor is for another thread's step: a consumer waits for a
publish or an alert, a producer for the consumers' sequences, the producer's drop for the
consumers' end. A step that was skipped, or done without a signal, leaves the waiter there for
good.

**Evidence**:
- Historical (reference only): R5 (an alert stopped consumers with published events left), R11
  (a panicking `publish` closure left its claim unpublished and stopped the pipeline). The rule
  R11 left behind: "a claimed resource is given back by a guard, never by the line after user
  code".
- Code analysis:
  - A handler that panics ends its consumer's thread (`686-710`). Its sequence stays in the
    gating list, so once the ring is full `next` waits for good (`122-125`, `212-215`), and the
    join's result is dropped (`647`), so a producer that is dropped in time reports nothing.
    (D-2)
  - `next` claims before it loads the gating list, and that load pins, which panics when no
    thread ID is left (`107-114`, `199-204`). The claim is then never published: with one
    producer the next publish hands the consumers a sequence nobody wrote; with many, every
    consumer stops at it. (D-3)
  - An alerted consumer asks the cursor whether events are left (`283-290`). With many producers
    the cursor counts claims (`226-228`), so with a claim that is never published the consumer
    goes around for good and never stops. (D-4)
  - `BlockingWaitStrategy` sleeps while the dependent sequencer is behind (`390-402`). Its
    signal comes from the producer's publish and from the alert only (`132`, `223`, `472`);
    a consumer that finishes a batch signals nothing (`701`). A barrier whose dependent
    sequencer is another consumer's sequence (the constructor is public and the type is
    documented as the barrier "for tracking dependencies") therefore misses the last wakeup.
    The loop at `404-411` spins on the dependent sequencer after the sleep; its body cannot run,
    as the sleep already waited for that sequencer. (D-5)
  - With many producers and the blocking strategy a consumer does not sleep while a slot is
    claimed and not published: the cursor is already past it, the barrier answers "nothing", and
    `run` asks again without a pause (`450-462`, `686-710`). (D-9)

**Affected code paths**: the three strategies, `alert`, `after_alert`, `next`, `run`,
`Producer::drop`.

**Suggested modeling approach**: the mutex, the set of sleepers, the wakeups and the alert flag as
state; the busy-spin and the yielding strategy are one action list (their loops read the same
words in the same order); a handler that panics, a claim whose thread gives up before the publish,
and a second stage as switches of the configuration. Lost wakeups as an invariant (a sleeper whose
condition holds, with no signal on its way) and as a liveness property.

**Priority**: High
**Rationale**: named in the task; the class with the most findings.

### Scenario 6: sizes, start and drop at the edge

**Mechanism**: construction and teardown assume that an allocation, a spawn or a pin succeeds.

**Evidence** (code analysis):
- `next_power_of_two` answers 0 in a release build for a size above half the address space
  (`array_queue.rs:73`, `disruptor.rs:87-89`). The ring then has no slot and a mask of all ones,
  and `publish` writes through `get_unchecked_mut` (`571-578`) outside of it. With a consumer
  registered it does not get there: a ring with no slot is always full. (D-8)
- `start` spawns consumers one by one with `thread::spawn`, which panics when the system refuses
  (`844-851`), and then registers the gating list, which pins (`854`). Consumers started before
  the failure run for good: nothing alerts them. (D-6)
- `Drop for SegQueue` pins (`seg_queue.rs:951`): on a thread without an ID, while every ID is
  handed out, dropping the queue panics and its values are lost. (D-10)

**Affected code paths**: `ArrayQueue::new`, `ring_capacity`, `RingBuffer::new`,
`Disruptor::start`, `Drop for SegQueue`.

**Suggested modeling approach**: none; sequential facts, checked by tests.

**Priority**: Low
**Rationale**: rare or absurd inputs, but D-8 breaks memory safety from safe code.

## 3. Modeling recommendations

### 3.1 Model

- **`ArrayQueue`** (Scenario 1): `push`, `pop`, `is_empty`, `is_full`, the drain of `Drop`, at the
  granularity of their atomic operations; capacities 1, 2 and 4; the wrap.
- **`SegQueue`** (Scenarios 2, 3): `push`, `pop`, `try_pop`, `is_empty`, `Drop`, every step of
  every walk and every help; segments of 1 and 2 cells; IDs modulo a small number, started just
  below it.
- **The disruptor** (Scenarios 4, 5): both sequencers, the spinning and the blocking strategy, the
  barrier, `run`, `publish`, the drop of the producer; rings of 1, 2 and 4 slots; one or two
  consumers side by side; a second stage behind a first.
- **How they interact**: they do not. A model of its own for each.

### 3.2 Do not model

- **kovan's reclamation itself**: taken as its documented contract. It was checked under
  `autospec/kovan/`. Where this crate leans on a contract that a finding there breaks is said in
  `confirmed-bugs.md`.
- **Memory orderings**: the models are sequentially consistent. `SegQueue` uses `SeqCst` for
  everything that threads share, so its hardware behaviours are the interleavings. `ArrayQueue`
  and the disruptor use weaker orderings, which these models do not check: `repro/miri.sh` takes
  samples of them.
- **The pop's patience loop** (`seg_queue.rs:777-782`): its reads choose only how long the pop
  waits before its claim, which the interleaving already leaves open.
- **`SegQueue::len` while others work**: documented as an approximation. At rest it is checked.
- **Backoff, yields and spin hints**: no effect on the state.
- **Spurious failures of the weak compare-and-swap**: one configuration has them; elsewhere they
  only repeat the loop.
- **The `recycle` feature**: it changes where a segment's memory comes from, inside kovan.
- **The builder, `Debug`, `clear_alert`, `compare_and_set`**: no protocol.

### 3.3 Fault model

| Fault | Effect in this system | Relevant to |
|-------|-----------------------|-------------|
| Thread interleaving | Any thread can be stopped between two atomic operations | baseline |
| A thread stops for good | `SegQueue` promises that others go on (`seg_queue.rs:76-97`): checked as liveness with one stopped thread. `ArrayQueue` promises nothing: a stopped push or pop holds up the threads that need its slot | Scenarios 2, 3 |
| A handler panics | The consumer's thread ends between two sequences | Scenario 5 |
| Thread-ID exhaustion, caught | `pin()` panics. In `push`, `pop` and `try_pop` of `SegQueue` it comes before any claim. In the sequencers' `next` it comes after the claim | Scenario 5 |
| A producer gives up between `next` and `publish` | The raw `RingBuffer` API allows it; the facade publishes through a drop guard (`611-635`) | Scenario 5 |
| Spawn or allocation refused | `start` panics half way; an allocation aborts | Scenario 6 |

### 3.4 Assumptions

- The user of the raw ring keeps the contracts of its `unsafe` methods.
- `SingleProducerSequencer::next` is called by one thread at a time ("optimized for
  single-threaded publishing").
- A thread does not sleep through a whole wrap of the positions (2^63 pushes for `ArrayQueue`,
  2^31 on a 32-bit target; 2^43 segments for `SegQueue`).
- `Condvar` may wake spuriously; the mutex is fair to nobody.

## 4. Proposed extensions

| Extension | Variables | Purpose | Scope / Contract / Scenario |
|-----------|-----------|---------|------------|
| Positions with a wrap | `head`, `tail`, `stamp` modulo `Mod` | wrap-around inside the search | Scenario 1 |
| Call ghosts | per call: empty, full, not empty, not full seen | truthful answers | Scenarios 1, 3 |
| Contract reclamation | `node[n].status`, `prot[t]` | memory freed as early as kovan's contract allows | Scenario 2 |
| Address reuse | allocation takes the lowest free node | a pointer that comes back | Scenario 2 |
| Order ghost | `donePos`, per push `floor` | first in, first out in real time | Scenario 3 |
| Ring | `slot`, `cursor`, `claim`, `avail`, `cseq` | one writer, readers after publish | Scenario 4 |
| Sleep and wake | `mutex`, `asleep`, `alerted` | lost wakeups | Scenario 5 |
| Faults | `dead`, `abandoned` | a handler's panic, a claim given up | Scenario 5 |

## 5. Proposed invariants

| Invariant | Type | Description | Targets |
|-----------|------|-------------|---------|
| SlotExclusive | Safety | no two threads are about to access one slot's value at the same time | Scenario 1 |
| ValueOfPosition | Safety | a pop takes the value that the push of the same position wrote | Scenario 1 |
| NothingLost | Safety (at rest) | the values pushed and not popped are the ones in the queue, in order | Scenarios 1, 3 |
| EmptyTruthful, FullTruthful | Safety | "empty" ("full") only if the queue was empty (full) at some moment of the call | Scenarios 1, 3 |
| IsEmptyTruthful, IsFullTruthful | Safety | the same for `is_empty` and `is_full`, for both answers | Scenario 1, D-1 |
| NoFreedAccess | Safety | no segment a thread is going to dereference is freed | Scenario 2 |
| RetiredOnce, RetiredUnreachable | Safety | a segment is retired once, when neither end points at it | Scenario 2 |
| FreedHoldsNothing | Safety | a retired segment that can be freed holds no value | Scenario 2 |
| PushOrder | Safety | a push that starts after another completed takes a later cell | Scenario 3 |
| CellOnce | Safety | a cell is claimed by at most one push and one pop, and gives its value once | Scenario 3 |
| BusyTruthful | Safety | `Busy` only if the next cell was claimed and not written at some moment of the call | Scenario 3 |
| TailIndexBound | Safety | the tail word's index stays below the segment's size plus the number of threads | Scenario 2 |
| TailNotBehindHead | Safety | the tail pointer is never behind the head pointer | Scenario 2 |
| OpsFinish | Liveness | every operation of a running thread ends, whatever one stopped thread does | Scenarios 2, 3 |
| NoSlotRace | Safety | no two threads are about to access one slot of the ring, one of them to write | Scenario 4, D-7 |
| EventIntact | Safety | what a consumer reads for a sequence is what the publish of that sequence wrote | Scenario 4 |
| OnlyPublished | Safety | a handler is called only for sequences that a publish completed | Scenarios 4, 5, D-3 |
| InOrderOnce | Safety | a consumer handles 0, 1, 2 and so on, each once | Scenario 4 |
| StageOrder | Safety | (added after the model checking) a consumer behind another one handles an event after that one is done with it | Scenario 4 |
| GateHolds | Safety | a producer writes a slot only once every consumer finished its last use | Scenario 4 |
| AllHandledAtDrop | Safety | when the producer's drop returns, every consumer handled every event published | Scenario 5 |
| NoLostWakeup | Safety | no consumer sleeps while what it waits for has happened and no signal is on its way | Scenario 5, D-5 |
| NoDeadGate | Safety | no producer waits for a consumer whose thread has ended | Scenario 5, D-2 |
| AlertStops | Safety | an alerted consumer does not wait for a claim that nobody will publish | Scenario 5, D-3, D-4 |
| BlockingSleeps | Performance | the blocking strategy answers only when an event can be handled | Scenario 5, D-9 |
| AllDone | Liveness | every publish and the producer's drop return | Scenario 5 |

## 6. Findings pending verification

### 6.1 Model-checkable

| ID | Description | Expected invariant violation | Scenario |
|----|-------------|----------------------------|------------|
| MC-1 | Can `is_full` answer true though the queue was never full during the call? | IsFullTruthful | 1 |
| MC-2 | Do push and pop keep one owner a slot for capacity 1, 2 and 4 and across the wrap, and are their full and empty answers true? | none expected | 1 |
| MC-3 | Can a walk of `SegQueue` reach a segment that kovan's contract no longer protects? | none expected | 2 |
| MC-4 | Can a value be lost, returned twice or out of order when a pop takes a cell out of play, or in a segment that is retired? | none expected | 2, 3 |
| MC-5 | Can a handler's panic leave a producer waiting for good? | NoDeadGate | 5 |
| MC-6 | Can a claim given up before its publish reach a handler, or keep an alerted consumer from stopping? | OnlyPublished, AlertStops | 5 |
| MC-7 | Can a consumer with the blocking strategy sleep though its event is there: behind the producer, behind another consumer, at the alert? | NoLostWakeup for a barrier behind another consumer, none behind the producer | 5 |
| MC-8 | Can a slot be read while it is written: with the crate's strategies, and with one that answers too much? | NoSlotRace for the second | 4 |
| MC-9 | Does the blocking strategy ever answer with nothing to handle? | BlockingSleeps, many producers | 5 |
| MC-10 | Added after the model checking: are two producers ever given one slot, when no consumer is registered or every one has ended? | NoSlotRace, many producers | 4 |

### 6.2 Defect ledger

| ID | Location | Trigger | Wrong behavior | Evidence | Category | Verification | Scenario | Known |
|----|----------|---------|----------------|----------|----------|--------------|----------|-------|
| D-1 | `array_queue.rs:201-206` | `is_full` runs beside pushes and pops of other threads | it answers true though the queue was not full at any moment of the call | head is loaded before tail, both move between the loads; `is_empty` needs this order, `is_full` the other one | concurrency | MC | 1 | none |
| D-2 | `disruptor.rs:686-710`, `122-125`, `212-215`, `647` | an event handler panics | its consumer's thread ends, its sequence keeps gating the ring, and once the ring is full `publish` never returns; a producer dropped before that reports nothing | the sequence is only moved at `701`; the wait loops have no way out; the join's result is dropped | concurrency | MC | 5 | none |
| D-3 | `disruptor.rs:107-114`, `199-204` | `publish` on a thread that gets no thread ID (all 65,536 handed out), the panic is caught, IDs come free, `publish` again | one producer: a handler is called for an event nobody published. Many: no consumer passes the lost sequence and the producer's drop never returns | the claim (`109`, `200`) comes before `Atom::load` (`114`, `204`), which pins | concurrency | MC | 5 | none |
| D-4 | `disruptor.rs:283-290`, `226-228`, `686-710` | many-producer sequencer, a claimed sequence that is never published, then an alert | the consumer never stops: it is told that events are left and finds none it can read | `after_alert` asks `get_cursor()`, which counts claims; its own comment promises the published ones | concurrency | MC | 5 | none |
| D-5 | `disruptor.rs:383-414`, `701` | `BlockingWaitStrategy` on a barrier whose dependent sequencer is another consumer's progress | the consumer sleeps though its event is ready, until another publish or an alert | the wait at `393-400` is on the dependent; `sequence.set` at `701` signals nobody | concurrency | MC | 5 | none |
| D-6 | `disruptor.rs:839-863` | `start` panics half way: a later `thread::spawn` is refused, or no thread ID is left for `add_gating_sequences` | the consumers already started run for good and keep the ring and the handlers | no guard alerts or joins them on unwinding | low-level | CR | 6 | none |
| D-7 | `disruptor.rs:149-151`, `261-273`, `689-701` | a `WaitStrategy` written in safe code answers a sequence that is not published, or keeps the sequencer it is handed and publishes through it | a consumer reads a slot while the producer writes it: a data race from safe code | the answer is used unchecked with one producer; `Sequencer::publish` is a safe method | concurrency | MC | 4 | none |
| D-8 | `disruptor.rs:87-89`, `507-522`, `571-578`; `array_queue.rs:73`, `85-86` | a size above half the address space, release build | the capacity wraps to 0: the first `publish` writes outside the empty ring, or with a consumer registered never returns; `ArrayQueue` panics on every push, pop and at its drop | `next_power_of_two` wraps without overflow checks; `mask = 0 - 1` | low-level | CR | 6 | none |
| D-9 | `disruptor.rs:226-228`, `383-414`, `450-462`, `686-710` | `multi_producer()` with `BlockingWaitStrategy`, while an event is being written | the consumer spins at full speed instead of sleeping | the claim already satisfies the wait at `391`; the barrier answers one less than asked; `run` asks again | concurrency | MC | 5 | none |
| D-10 | `seg_queue.rs:943-951` | a `SegQueue` is dropped on a thread that gets no thread ID | the drop panics and the values and segments left are never dropped | `pin()` in `drop` | low-level | CR | 6 | none |
| D-11 | `disruptor.rs:199-218`, `525-527`, `631` | many-producer sequencer of the raw ring, no gating sequence, one producer held up between its claim and its publish for a turn of the ring | `next` gives another producer the slot that the first one still writes: two `&mut` to one event | the gate only asks for the consumers' sequences, and the least of none is `i64::MAX` | concurrency | MC | 4 | none |

## 7. Reference pointers

- Audit trail: `analysis-report.md`.
- Key source: `array_queue.rs:92-206`; `seg_queue.rs:170-207` (words), `279-333` (segment,
  take), `347-379` (classify), `462-732` (push, helps, walk, hand-over), `740-872` (pops),
  `916-968` (drained check, drop); `disruptor.rs:84-258` (sequencers), `278-479` (strategies,
  barrier), `580-711` (ring, producer, processor), `839-863` (start).
- References: Vyukov's bounded queue and its lap-stamp form in the established Rust crates;
  Morrison and Afek, LCRQ; Correia and Ramalhete, FAAArrayQueue; the LMAX disruptor.
- Hand-written model in this repository, not used to build this one: `proofs/tla/segqueue`. There
  is none for `ArrayQueue` or the disruptor.
- Ledger of past defects: `docs/REGRESSIONS.md` (R5, R10, R11; untracked in this repository).
