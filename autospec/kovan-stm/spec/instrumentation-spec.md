# Instrumentation spec

How a run of kovan-stm becomes a trace that `Trace.tla` can check against `base.tla`. The
hooks are applied by `../harness/instrument.py` to a private copy of the `kovan-stm` crate
(the crate in the repository is not changed; the copy uses the repository's `kovan` as it
is); the recorder is `../harness/autospec.rs`; the scenarios are `../harness/scenarios`. Line
numbers are those of `kovan-stm/src/` at `8eba37a`.

## 1. Trace event schema

The code is lock-free, so there is no one order of events to record. Each thread writes its
own events, in the order it makes them, to a buffer of its own. Recording shares no write
between threads. `../harness/preprocess.py` joins the threads' files into one JSON file:

```json
{"variables": 2, "engines": {"t1": 1, "t2": 1},
 "events": {"t1": [ {"event": "LoadWord", "start": 12, "end": 13, "x": 1, "locked": false, "ver": 3}, ... ],
            "t2": [ ... ]}}
```

| Field | Meaning |
|---|---|
| `event` | what happened: the name of an action of `base.tla`, or one of the names of section 2 |
| `start`, `end` | the interval in which the event's one operation ran: two readings of one monotonic clock that every thread reads (`std::time::Instant`), taken right before and right after the operation, replaced by their ranks over the whole run |
| `x` | the variable: the address of its `version_lock`, replaced by its rank among the addresses of the run, so that the order of the numbers is the order of the addresses (the lock order) |
| `locked`, `ver` | the lock word the operation found, taken apart; versions are halved (the code counts the clock in twos) |
| `node`, `old`, `new` | nodes by number: 0 for the node a variable is created with. A commit numbers the node it makes (the thread's number and a count, kept in one more field of the node), and `preprocess.py` renames the numbers to 1, 2, ... |
| other fields | what the operation itself observed or returned (below) |

`engines` has the engine of each thread, from the address of the `Stm` in its `Begin` events;
the model gives a thread one, and the preprocessor refuses a run in which a thread uses two.

There is no snapshot of shared state: in lock-free code a snapshot taken after an operation
is already stale. What is checked is what each operation observed, which is exact, and
`Trace.tla` requires the model's step to observe the same in the state before the step. The
model's state after every step is then checked against the invariants of `Trace.cfg`.

`Trace.tla` lets a thread's next event be the next step unless another thread has an event
left that ended before this one started (`Viable`), and searches all orders that allows.

## 2. Action to code mapping

Each row is one hook: one event name, one action. The event is recorded after the operation
returned, with the interval around the operation only.

| Action | Code | Event | Fields checked |
|---|---|---|---|
| Begin | `transaction.rs:131` | `Begin` | `rv` = the clock of the thread's engine |
| LoadWord | `transaction.rs:192` | `LoadWord` | `x`, `locked`, `ver` = the word |
| LoadPtr | `transaction.rs:200` | `LoadPtr` | `x`; `node` = the node installed last |
| LoadAgain | `transaction.rs:203` | `LoadAgain` | `x`, `locked`, `ver` = the word |
| EndOk | `transaction.rs:262`, on entry of `commit` with something stored; `:272`, before a read-only commit returns | `Commit` | `ws`: the variables stored |
| LockLoad | `transaction.rs:278` | `LockLoad` | `x` = the next in address order; the word |
| LockCas | `transaction.rs:287-295` | `LockCas` | `x`; the word it found; `won` = the word was the unlocked one it expected |
| AbortUnlock | `transaction.rs:91` | `AbortUnlock` | `x` = the lowest one held; the word the `fetch_and` found |
| ClockBump | `transaction.rs:323` | `ClockBump` | `old` = the clock of the thread's engine |
| Validate | `transaction.rs:340` | `Validate` | `x` = the next read entry not stored to; the word |
| Swap | `transaction.rs:72-74` | `Swap` | `x`; `old` = the node installed last; `new` is installed |
| Retire | `transaction.rs:79`, right before the call | `Retire` | `x`; `node` = what the swap returned |
| Unlock | `transaction.rs:82` | `Unlock` | `x`; `ver` = the write version |
| CommitEnd | `transaction.rs:369`, after the commit hooks | `CommitEnd` | the event before it is `CommitHook` |
| AbortEnd | `transaction.rs:122`, after the rollback hooks | `AbortEnd` | the event before it is `RollbackHook` |

A retire is recorded before the call, not around it: a destructor that kovan runs inside the
call can start a transaction, whose events then come between it and the `Unlock`.

The other events are recorded by the closures and the destructors of the scenarios, because
only they know:

| Action | Event | Recorded | Checked |
|---|---|---|---|
| EndFail | `EndFail` | as the closure ends with `Err` or unwinds | the attempt is in its closure |
| Nest | `Nest` | right before a closure starts a transaction | the attempt is in its closure |
| Destructor | `Destructor` | right before a destructor starts a transaction | its thread is in a commit, after a retire |
| RetirePanics | `Panic` | right before a destructor panics | the same; the step itself is taken at the `AbortEnd` that follows, because it includes the rollback hooks |
| none | `CommitHook` | by the commit hook every closure registers first | the attempt has published everything and holds no lock, or is a read-only one that ends now; once |
| none | `RollbackHook` | by the rollback hook every closure registers first | the attempt has failed and holds no lock (or its commit was left by a panic); once |

The first three touch nothing another thread can see. `Trace.tla` takes such a step as soon
as it is its thread's next one (`IsPrivate`), whatever the others are at. That loses and adds
nothing: it reads and changes its own thread's state only.

### Not validated against traces

- The switches RetireLast and ClockLate, which are not the code's order.
- A compare-exchange that fails with the value it expected (`compare_exchange_weak` may; on
  x86-64 it does not). The event carries the value the code expected (`want`), and
  `preprocess.py` leaves such an event out, because it changes nothing, and drops the field.

### Model-only state

`owner`, `gone`, `hist`, `odd` (history for the invariants), `made`, `inner`, `over` (bounds,
not limits here). The graph of dependencies (Serializable, Opaque) is evaluated once, on the
last state of the trace (`WholeRun`): it only grows during a run.

## 3. Special considerations

- **Clock.** `Instant` is one clock for all threads. A plain store can become visible to
  other threads after the next instructions have run, so the recorder fences before it takes
  the reading that ends an interval, and orders the reading with what follows and precedes
  it (`now` in `autospec.rs`). The fences come after an operation or before it, never inside.
- **What tracing changes.** Two clock readings with fences around each operation, a formatted
  line appended to a thread-owned buffer after it, and one more field in a node. It slows a
  transaction down and orders its operations more strongly than the code asks for: the traces
  check the protocol, not the memory orderings (`weak.tla` does those).
- **Pauses.** Before one operation in four, on average, the recorder spins for up to a few
  microseconds (`pause` in `autospec.rs`; the run's seed decides where). It is never inside an
  interval. Without it a run of a few dozen short transactions meets few of the interleavings
  in which a thread is held up between two operations.
- **Attempts.** In the scenarios of `../traces/` a closure gives up after 60 attempts, and that
  ends the scenario for every thread, so that a run of a copy with a seeded defect ends; the
  code as it is does not get there. In the scenarios of the findings the recording of a thread
  ends after five attempts of a transaction that cannot commit (`stop` in `autospec.rs`): the
  trace is the beginning of a run without an end.
- **Initial state.** Every variable is created before the clock moves and lives as long as the
  run, so all versions start at 0, as in `Init`, and no address is used twice.
- **One process a run**, so the global engine's clock starts at 0.
- **Seeded defects.** `instrument.py <crate> <copy> <defect>` adds one defect to the copy
  (`DEFECTS` in the script). Their traces must not validate (`controls.sh`).
- **The findings' runs.** `Trace_finding.cfg` has the constants of `Trace.cfg` without the
  invariants a finding breaks: the run has to be a behaviour of the model. With `Trace.cfg` the
  same run has to break the invariant of its finding (`findings.sh`).
