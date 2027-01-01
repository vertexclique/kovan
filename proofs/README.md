# Proofs of kovan

## What is checked, in plain words

Many threads use kovan's data structures at the same time. A bug in that kind of code often
shows up only when the threads' steps happen in one particular order, and a test can run
millions of times without ever hitting that order. A proof does not run the code and hope: it
takes a precise description of the code and checks every case that description allows.

A small example of what that buys. In kovan-map 0.1.20, a remove from the hopscotch map did
its work in two steps: first it emptied the entry's slot, then it cleared the bit that tells
lookups "this slot holds an entry of this bucket". If an insert into the same bucket took the
freed slot between those two steps, it set that same bit, and the remove's second step then
cleared it. The new entry sat in the table where no lookup could ever find it. The model of
the map runs the remove and the insert in every possible order, finds that bad order, and
writes it down step by step (`tla/hopscotch/HS_mut_unguarded_remove_counterexample.txt`).
The code now holds the bucket's writer guard for the whole remove, and the same check finds
no bad order for it.

A second example, checked by both tools below. A hopscotch map with room for 256 entries
holds 40, and a remove leaves 39. That is less than a quarter full, so the map tries to halve
its table: it copies the entries into a table of 128 buckets. Say the keys are such that all
39 want to sit near the same bucket there, where only 32 slots are near enough: the copy finds
an entry it cannot place and is thrown away. It cloned up to 39 entries for nothing. The code
used to try again on the very next remove, and fail again, so a map that kept going up and
down between 39 and 40 entries copied up to 39 entries on every remove. Now the failed shrink
writes down 19 (half of 39) and no remove tries again until fewer than 19 entries are left; a
resize that succeeds, or a clear, erases what was written. The Lean proofs show that between
two such erasures, for one thread doing one operation at a time, all failed shrinks together
copy fewer than 2 * 39 = 78 entries, whatever the operations. With several threads that is
not quite true: inserts can land between a remove's request and its copy, and two removes can
both ask before either shrink fails. What holds there, also proved, is a bound per thread:
each thread's failed copies add up to less than twice its first one plus twice the inserts
after it. The TLA+ model checks the rule and that bound with several threads at once, and
keeps the two older versions of the rule (no threshold at all, and a clear that keeps the
threshold) as mutations that it must catch.

Two tools do the checking, and kovan uses them together. TLA+ looks at many threads at once,
but only for small sizes. Lean looks at one thread at a time, but for every size and every
sequence of operations.

What a check covers is said with it, and nothing beyond: a model checker run covers every
order of steps for the sizes its configuration sets (a few threads, keys and buckets), not
every size; a Lean proof covers every size, for its one-thread model of the code.

## The tools

| tool | what it checks in kovan | how far a check goes |
|------|-------------------------|----------------------|
| TLA+, checked by TLC (`tla/`) | concurrent interleavings: the memory reclamation protocol of `kovan`, and the atomic steps of both maps of `kovan-map` (one step of the model is one atomic step of the code) | every order of every thread's steps, for the threads, keys, buckets and programs each configuration sets |
| Lean 4 (`lean/`) | functional and arithmetic properties, such as thresholds and bounds on the work a sequence of operations causes, and the memory-ordering laws the reclamation rests on (`lean/Kovan/Ordering/`) | every input and every sequence of operations, for a one-thread model of the code; for the orderings, every execution of the shape each theorem names |

## How to run them

Every proof runs through the `justfile` at the repository root (`just` lists its recipes):

```sh
just tla hopscotch                  # one TLA+ family: every configuration in proofs/tla/hopscotch
just tla hopscotch HS_shrink_fail   # only the configurations named
just tla-all                        # every TLA+ family
just lean-check-sorry               # fail if a Lean proof has a hole in it (sorry, admit)
just lean                           # build every Lean proof, failing on any warning
just proofs                         # all of the above
```

TLA+: the models need Java on `PATH` (CI uses Java 21); the runner, `proofs/tla/run_tlc.sh`,
fetches the pinned TLA+ tools on first use. A run compares each configuration's result with the
family's `EXPECTED.txt` and exits non-zero on any mismatch. CI runs every family
(`.github/workflows/tla.yml`). `proofs/tla/README.md` lists the models; each family's own
`README.md` explains its model, its configurations and its findings.

Lean: install elan once (`proofs/lean/README.md` says how). The recipes run
`proofs/lean/check.sh`, which CI runs too (`.github/workflows/lean.yml`).

## Coverage

- `tla/reclaim/`: kovan's memory reclamation (pin, which enters the slot, the protected load,
  the guard's drop, which leaves the slot and frees what it held, retire, the traversal, flush
  and a thread's exit, which place the partial batch padded with fillers, the hand-over of a
  thread's id, the exit of a thread that never pinned, a value retired after a thread's exit, a
  critical section after a thread's exit, a guard that outlives its thread's exit, a pin, a
  retire, a flush and an exit with every thread ID in use, the recycling of retired nodes, the
  epoch's advance at a thread's first retire, the leave against a concurrent insert and its
  rollback, a parked reader that never pins again, a writer against two readers on the pin's
  fast path), 215 configurations: 115 that must pass and 100 mutations and witnesses that must
  fail (the era tag and the pin's activation add 3 and 4, the writer and two readers 3 and 3,
  the scenarios checked in parts 14 and 14, every thread ID in use and the guard that outlives
  the exit 22 and 16; the count of the last CI run is the one that counts).
- `tla/firstuse/`: the first use of `kovan` (the table a process makes once, the pages of slot
  groups made on demand, each built in its own allocation and published by a compare-and-swap
  whose loser frees what it built, the IDs handed out over the pages, a thread's read of its
  slots and a retire's scan), 17 configurations: 5 that must pass and 12 mutations and witnesses
  that must fail.
- `tla/chained/`: `kovan_map::HashMap`, the chained map (the link words, the writes, the walks,
  the conditional writes, the freezing migration and clear), 47 configurations: 26 that must
  pass and 21 that must fail.
- `tla/hopscotch/`: `kovan_map::HopscotchMap` (the guarded insert and remove, displacement, the
  conditional writes, the lookup's rescan, resize, clear, the walk across a table swap, the
  shrink a remove asks for, its threshold and the work of failed shrinks per thread), 69
  configurations: 35 that must pass and 34 that must fail.
- `tla/segqueue/`: `kovan_queue::SegQueue` (the claim words and segment pointers, push, pop,
  `try_pop`, the drained head and the head's walk, reclamation of the retired segments), 21
  configurations: 5 that must pass and 16 that must fail.
- `tla/magazine/`: the `recycle` feature's magazine cache (each thread's pair of magazines, the
  depot's two rings at their atomic steps, the refill, the hand-offs, a thread's exit), 20
  configurations: 5 that must pass and 15 that must fail.
- `tla/slab/`: the slab layer under the magazine cache (an owner's chunks and spare, the inbox
  other threads give blocks back on, the drain, the exit's counts, close and count-downs), 15
  configurations: 4 that must pass and 11 that must fail.
- `tla/atom/`: `kovan::Atom` and `AtomOption` (load, store, `swap`, `take` and the `Removed` that
  reads the value in its node, `compare_and_swap`, `rcu`, `into_inner`, `Drop`, over the
  reclamation's birth-epoch rule), 41 configurations: 9 that must pass and 32 that must fail.
- `tla/stm/`: `kovan_stm` (loads and their validation, a repeat load too, the commit's locking,
  clock, validation and publication, hooks, drops and retires), 38 configurations: 12 that must
  pass and 26 that must fail.
- `tla/mvcc/`: `kovan_mvcc`'s Percolator transactions (registration, each transaction's word,
  reads that meet locks, the three prewrite passes, the validation's looks at lock, word and
  records, commit, rollback, a panic inside a commit, the in-flight registry and `safe_read_ts`,
  the horizon a transaction asks for and holds, the GC and its watermark), and the version store of `InMemoryStorage` (a key's chain of
  versions, its walks and jumps, the puts, the collections' cuts and the retire), a
  key's lock taken a second time by its holder, and the end of a transaction that cannot take
  its entry out of the registry, 207 configurations: 72 that must pass and 135 that must
  fail.
- `tla/channel/`: `kovan_channel` (both flavors' list and counts, the wait lists and their
  cancel, the signals and the `AtomicWaker`, every wait, the bounded sends and the receiver count,
  the disconnect and the last receiver's drain, `select!`, the rendezvous and its wake by ticket,
  a poll with another waker), 112 configurations: 43 that must pass and 69 that must fail.
- `tla/waitslots/`: `kovan_channel`'s wait list at its atomic steps (the slots, the count, the
  scans, the takeover, the abandon, `notify_one`, `notify_ticket` and `notify_all`), 16
  configurations: 8 that must pass and 8 that must fail.
- `tla/clock/`: `kovan_channel`'s `after` and `tick` (the due word, `Clock::take` and `wait`, the
  clock branches of every receive and of `select!`, the runtime's timer and a poll with another
  waker), 22 configurations: 12 that must pass and 10 that must fail.
- `tla/ordering/`: the memory orders of the reclamation's pin, protected load, leave and retire
  scan, under SC, x86-TSO, C11 (views over message histories) and C11 with ARM's load buffering:
  under C11 every read of a node happens before its free, on the hardware models no read returns
  after it; 37 configurations: 14 that must pass and 23 mutations and witnesses that must fail
  (0.2.4's Relaxed tag store and its missing fence after an x86-64 activation, each alone).
- `lean/Kovan/HopscotchShrink.lean`: the hopscotch map's shrink threshold, for one thread and
  every sequence of operations: a successful resize and a clear erase it; after a failed shrink
  at `c` entries, until the next erasure, no shrink is asked for while `max (c / 2) 1` entries
  or more remain, and the first remove below that while the map is underfull asks; between two erasures each failed
  shrink is at fewer than half the entries of the one before, and all of them copy fewer than
  twice the entries of the first.
- `lean/Kovan/HopscotchShrinkThreads.lean`: the same threshold when threads interleave in any
  order: each thread's failed copies add up to less than twice its first plus twice the
  inserts after it, and all failed copies together to at most `W * (2 * (n + I) + 2 * I)` for
  `W` threads making them, `n` entries at the start and `I` inserts; a concrete run shows two
  threads failing at the same count.
- `lean/Kovan/Recycle.lean`: recycling retired nodes, for every sequence of takes, pins, raises,
  loads, retires and frees: with the header re-initialised on every take, no batch skips a reader
  that holds one of its nodes and no reader ever holds a node back in the pool; with the take that
  keeps a stale birth, a concrete run frees a node a reader holds.
- `lean/Kovan/FlushExit.lean`: flush and the exit, for one thread and every sequence of retires,
  flushes, pins and its exit: exactly when each returns at once, claims a tid or runs; every
  value the thread retired is submitted once it has exited, a flush and the exit leave the batch
  empty whatever the destructors they ran retired, each with a tid to claim or with every tid in
  use (and with the exit as it was before 0.2.1, a value can be kept nowhere; with the placement
  as it was before 0.2.4, a flush could return holding its batch).
- `lean/Kovan/Leave.lean`: the leave at the outermost drop, for every size: the padded
  placement assigns a node to every eligible slot with exactly the fillers needed, and freeing
  the batch frees every node once and runs no user destructor for a filler; a batch's count on
  the machine word is the inserts not yet traversed once submitted, never zero before, and
  zero exactly when every inserted node was traversed; a slot is active only while its owner
  holds a guard, is entering or is leaving; and an insert counts its node only when the owner's
  enter or leave took it or the owner holds a guard, so a thread with no live guard is counted
  by no batch.
- `lean/Kovan/SegQueue.lean`: the segment queue's claim words on the code's own masks and shifts:
  a fetch-add never carries the index into the id; positions follow the words, wrap with the ids
  and never go back; `behind` and `classify` on wrapped ids answer as on ids counted without
  wrapping; an `Empty` answer means every cell pushes claimed is behind the head; `len()` is the
  distance from head to tail, or 0 while pops ran ahead.
- `lean/Kovan/Magazine.lean`: the magazine cache's classes (the smallest that fits, aligned to 16),
  the rings' wrapped ticket arithmetic and the slot states it tells apart, the slab layer's chunk
  geometry (a block's masked address is its chunk, every block inside and aligned), the order a
  refill hands its blocks out in (the order they were carved) and the memory bound.
- `lean/Kovan/Atom.lean`: an `Atom` node's layout (the value after the 40-byte header, aligned, in
  one magazine class), the value-pointer compare as a compare of nodes, and the birth-epoch rule:
  a batch's birth is the least of its nodes', and neither a reader of a node, nor the node a
  `Removed` retires, nor `compare_and_swap`'s success guard is skipped for it.
- `lean/Kovan/Channel.lean`: the channels' arithmetic: the `AtomicWaker` word, the bounded count
  against any capacity, the sender and receiver counts (exactly one last drop), and the signal's
  word (of a notifier's `try_notify` and the owner's `cancel`, the first wins, every later loses).
- `lean/Kovan/Mvcc.lean`: the MVCC store's oracle (unique and increasing for `2^64 - 1` calls),
  the transaction ID of a build without `std` (equal to another only when its timestamp and its
  count are), `DefaultBackoff`'s schedule, `safe_read_ts`'s pin, the answer a transaction holds
  and the watermark under it, and the version chains: prewrite's check
  exact, the SSI validation's two looks and the floor it asks missing no commit whatever is
  committed and collected beside them and refusing no other key but one whose every commit is
  above `commit_ts` and that a collection took records of, and both GC passes keeping every read
  at or above the watermark.
- `lean/Kovan/Stm.lean`: the STM's lock word (the lock in bit 0, the version in the rest, packed
  and unpacked exactly by the code's masks), the clock (even, growing, no wrap before `2^63`
  commit attempts), a load's retry as a later commit, and the rank renaming the TLA+ model uses.
- `lean/Kovan/Ordering/`: the memory orderings 0.2.4 got wrong. On x86-64's store buffers
  (`Tso.lean`), a locked write or `MFENCE` on both sides keeps the pin and the scan from both
  missing, and plain stores do not. Under the C11 rules (`C11.lean`, [atomics.order] p4's
  conditions as named definitions taken as hypotheses), a `SeqCst` fence on both sides or a
  `SeqCst` load on the reader's side forbids both missing (`PinFence.lean`), and a `Release` tag
  store at the leave orders the reader's reads before the free (`ReleaseTag.lean`); concrete
  executions that obey every rule show 0.2.4's `SeqCst` exchange with an `Acquire` load allowing
  both to miss, and its `Relaxed` tag store letting a read race with the free.
