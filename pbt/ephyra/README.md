# Property-based tests (ephyra)

Properties of every kovan crate, checked on generated inputs with
[ephyra](https://crates.io/crates/ephyra). A crate of its own, outside the
workspace: its dependencies stay out of the workspace's lock file.

```bash
cd pbt/ephyra
cargo test --release                      # every property
cargo test --release --features recycle   # over kovan's magazine cache
cargo test --release --test mvcc          # one file
just pbt                                  # from the repository root: format, lint, both runs
```

The release profile here keeps debug assertions and overflow checks on.

## What a failure prints

The smallest input ephyra found, the assertion it failed, and a line to run
that input again:

```bash
EPHYRA_REPLAY=13538456636133602880:13 cargo test --release --test map a_hash_map_follows_a_std_map
```

A failure is also written to `.ephyra/regressions/` and tried first by the
next run. `EPHYRA_TESTS`, `EPHYRA_SEED` and `EPHYRA_BUDGET_MS` change how long
and where a run searches, without a rebuild. The properties that start threads
check what holds for every schedule; a replay of one runs the same input, not
the same schedule.

A case that ends the process (a fault, a stack overflow) leaves no report.
Each run writes its seed to `.ephyra/seeds/<property>` before its first case,
and the seed generates the same inputs again:

```bash
EPHYRA_SEED=$(cat .ephyra/seeds/a_hash_map_follows_a_std_map) cargo test --release --test map a_hash_map_follows_a_std_map
```

## No case waits for good

A wake-up that never comes fails no assertion: the case would wait until the
job runs out of time, and say nothing of where.

- The threads of a case start at a `Gate`, which opens whoever is missing. A
  thread that does not start fails the case, with the others called off.
- A wait a property makes itself (a value offered to a full queue, a
  transaction tried again, a snapshot read again) ends at `DEADLINE`, 60 s,
  with an assertion.
- A case that still does not end, because the wait is inside a structure,
  ends the process after 300 s with the property's name. The seed is in
  `.ephyra/seeds/`. `KOVAN_PBT_CASE_LIMIT_MS` gives another limit.

## No byte left to chance

Every test binary allocates through `Dirty` (`src/lib.rs`): the system's
allocator, with a block filled with `0x55` when it is handed out and with
`0x5A` when it is given back. Memory new from the system reads as zero, which
is what a null pointer, an empty table and a slot at rest look like, and freed
memory keeps its last values for a while: a structure that publishes bytes it
never wrote, or reads a block it freed, would pass on those. Here it follows a
pointer that faults or reads a value no test made, and the property fails.
The fill of a block given back is made of volatile writes, which a compiler
may not drop. A block kovan keeps for its next allocation (the feature
`recycle`) is not given back, so it keeps what it held: there the books below
are what tells a read of an old value.

## The properties

Each expectation is one kovan states: in a crate's documentation, in an
item's, or in one of its own tests. The sentence is quoted at the top of the
test file.

| File | Checked against | Properties |
|---|---|---|
| `tests/reclaim.rs` | which values a live guard has loaded | A guard keeps what it loaded, in any order of pins, retires, flushes and drops; a flush with no guard held frees everything retired; `compare_exchange` wins exactly against the present pointer; readers keep their value while other threads retire; the same with 1 to 300 readers at once, past one page of the thread table, on stacks from 32 KiB |
| `tests/atom.rs` | a plain value, a plain `Option` | Every `Atom` and `AtomOption` operation; guards and removed values keep what they hold; no increment made through `rcu` is lost |
| `tests/map.rs` | `std::collections::BTreeMap` | Every operation of `HashMap` and `HopscotchMap`, the conditional writes and their closure counts, `len`, iteration, clones, capacity; threads on keys of their own; increments of shared keys through `compute`; one winner per absent key |
| `tests/queue.rs` | `VecDeque` | `ArrayQueue` as a bounded queue of the next power of two; `SegQueue` as an unbounded one; every value pushed by several threads comes out once, in its producer's order; a short history of pushes and pops on threads that start together is linearizable, a "full" and a "none" included |
| `tests/disruptor.rs` | the events published | Every disruptor handler is handed every event in order, also with a wait strategy of the program's own that answers too much; consumers one behind the other are each handed every event, none before the one in front is done with it |
| `tests/channel.rs` | `VecDeque` | Both channel flavors through any number of handles: order, `is_full`, `is_empty`, disconnection of either end, `recv_deadline`; every message sent by several threads is received once, in its sender's order, a rendezvous channel included |
| `tests/select.rs` | a `VecDeque` per channel | `select!` with a `default` arm takes the head of a channel that has one |
| `tests/stm.rs` | a plain array | Reads, stores, commits, user errors and retries of transactions run one after another, with their commit and rollback hooks |
| `tests/stm_threads.rs` | a plain array | Transfers on several threads with a reader of every account |
| `tests/mvcc.rs` | a model of snapshot isolation; two sorted maps a key | Interleaved transactions at the three isolation levels: reads, atomic commits, write conflicts, serialization failures, commit timestamps, garbage collection below the watermark. `InMemoryStorage` by itself, called in any order with any timestamps and its keys locked and unlocked: every read, the lock `read_at` hands to a read's wait, both collections' counts and the listed keys |
| `tests/mvcc_threads.rs` | the balances the transfers leave; the serial-order check of `kovan-mvcc/tests/support/serial.rs` | Transfers on several threads tried again until they commit, at every isolation level; any transactions on several threads beside collections at the watermark: snapshot reads, no two overlapping writers of a key, no commit of a key a `Serializable` transaction read between its two timestamps |

Every file but `disruptor.rs` and the two of mvcc also counts its values: each one handed to a
structure is dropped exactly once and never read after its drop
(`src/lib.rs`). The books are kept outside the values, so a value read from
freed or unwritten memory is counted, not followed. `tests/map.rs` checks its
own generator too: that the cases grow and shrink the tables and meet both
sides of every condition. `tests/support.rs` checks the harness itself: the
allocator's fill, the gate, the threads' panics and the limit of a case.

## The harness

What the properties share, one module each under `src/`. `tests/support.rs`
checks each of them, that it reports what it is there to catch included.

| Module | What it gives a property |
|---|---|
| `nodes` | Cells of retired nodes: publish, exchange, read under a guard, and look again at what a guard loaded |
| `panics` | A panic injected at a chosen call of a clone, a drop, a hash or a closure, and caught apart from any other panic |
| `heap` | The blocks and bytes the threads of a case hold, and a check that rounds of calls do not grow them |
| `kinds` | Values of every shape: 16 bytes, zero-sized, 4 KiB, aligned to 128 |
| `hashers` | A hashing chosen by the case, with the bound on the keys it can give one hash |
| `late` | Code run while a thread exits, before or after kovan's own thread-local destructors |
| `lin` | A history of calls on several threads, checked against a sequential model, and a line the threads start from together. Of the histories of 2 threads with 2 calls each, four in five had calls that overlapped on a machine with processors to spare and a quarter on one with twice as much work as processors; without the line, one in thirty and one in two hundred |
| `wakers` | A waker that counts its wakes, and an executor with a deadline |
| `maps` | Both maps behind one trait |
| `channels` | Both channel flavors behind one pair of handles, and every way to send and to receive |
| `turns` | Threads that run one at a time, in an order the case chooses |
| `interposed` | A storage and an oracle for mvcc that panic, fail or act at a chosen call |
| `versions` | The committed versions of keys, as mvcc should read them |
| `attempts` | A transaction tried a bounded number of times |

## Adding a property

- Take the expectation from kovan's documentation or tests, and quote it.
- Generate operations, not states: a sequence of steps over a small set of
  keys, cells or handles, so that steps meet.
- Give each check its own `assert!` line: ephyra keeps a failure at its line
  while it shrinks the input.
- Start from `kovan_pbt_ephyra::config()`, which records the run's seed:
  `#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 10_000)]`.
- Hold `serial()` for the whole case, and end with `Ledger::settle` when the
  property counts values.
- Start a case's threads with `together`. Carry what a thread found out of it
  and assert after the join where a failed thread would leave others waiting.
- Bound every wait the property makes with `DEADLINE`.
