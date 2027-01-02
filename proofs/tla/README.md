# TLA+ models of kovan

Models at the grain of their code's atomic steps, checked by TLC: kovan's memory
reclamation (the `kovan` crate), the first use of its table and pages, its `Atom`, and its magazine cache and slab layer (the `recycle`
feature), the two concurrent maps of `kovan-map`, the segment queue, the array queue and the
disruptor of `kovan-queue`, the
software transactional memory of `kovan-stm`, the Percolator transactions of `kovan-mvcc` and the channels of
`kovan-channel`. Each carries the defects fixed so far as mutations, one at a time (the maps' 0.1.20
rules and the fixes merged into this branch, the reclamation's 0.1.21 rules and the later defects
this branch fixed, the segment queue's earlier pop): TLC finds a counterexample for every one, and
none for the code as built.

These models are sequentially consistent: one step is one atomic step, and the orders the code
names are taken as given. One family checks the orders themselves: `ordering/` runs the
reclamation's pin, protected load, leave and retire scan under sequential consistency, x86-TSO,
C11 and C11 with ARM's load buffering, with the two happens-before edges kovan 0.2.4 lacked as
mutations.

| where | what | run |
|-------|------|-----|
| [`reclaim/`](reclaim/README.md) | `kovan`'s memory reclamation as the reference tracker's helped slow path with the leave at the outermost drop and the era tag: the global epoch, each thread's reservation and helper slots (a list word and an era word, each with a sequence number, the era word with a left tag), the pin's activation (the tag cleared, one exchange, the era published only when the epoch moved, the transition and the slow path with its helping), the protected load (the raise, the escalation), the guard's drop (the tag, the exchange to INVPTR, the cache drained), retire (batches, their placement in the eligible slots, the insert's re-read of the era word and its undo, the count, the merge of a batch that cannot be placed), the traversal and the free-list cache, destructors that pin, load and retire from inside a free, flush and a thread's exit (the partial batch padded with fillers), the tid's hand-over, what each operation does when every tid is in use, the exit that a live guard puts off until its drop, and the recycling of retired nodes through a pool | `just tla reclaim` (about ten hours one configuration after another, by the seconds of the recorded run; CI's shares run it in parts) |
| [`firstuse/`](firstuse/README.md) | the first use of `kovan`: the table a process makes once and the pages of slot groups made on demand, each built in an allocation of its own and published by a compare-and-swap whose loser frees what it built; the IDs handed out over the pages, a thread's read of its slots and a retire's scan; one table, pages whole and live when the table holds them, no ID counted before its page, nothing lost | `just tla firstuse` (under a minute) |
| [`chained/`](chained/README.md) | `kovan_map::HashMap`, the chained map: link words with a deleted mark, a frozen flag and a held flag, one CAS per write, the unlink-then-retire rule, the walk that steps past a deleted node only through a live link, the conditional writes that hold the key's link while their closure runs, the freezing migration (which waits for a hold) and clear, the bucket-snapshot walk | `just tla chained` (about 23 minutes) |
| [`hopscotch/`](hopscotch/README.md) | `kovan_map::HopscotchMap`: home buckets with hop bits, writer guard and move stamp, the guarded insert (existence scan, the bit published before the link, displacement toward the home), the guarded remove, the conditional writes (closure under the home guard, a compute of an absent key reserving its slot first), the lookup that rescans on a moved stamp, the resize that holds every writer guard, the clear, the walk across a table swap, the shrink a remove asks for and its threshold (the table's shrink word) | `just tla hopscotch` (about 3 minutes in the recorded run) |
| [`segqueue/`](segqueue/README.md) | `kovan_queue::SegQueue`: the two claim words and segment pointers, the push's fetch-add claim and the cell's compare-and-swap, the link of a successor holding the linking push's value, the tail word's and pointer's advance, the pop's view of the two words, its fetch-add claim and swap (a cell still being written taken out of play), the `try_pop` claim by compare-and-swap and its `Busy` answer, the drained head segment's successor found, the head's walk that moves the tail pointer off a segment before retiring it, and kovan freeing a retired segment after its holders | `just tla segqueue` (about 25 minutes in the recorded run, on 4 workers) |
| [`arrayqueue/`](arrayqueue/README.md) | `kovan_queue::ArrayQueue`: the head and the tail position, each slot's stamp and value, the lap of twice the capacity and the jump at the ring's end, push and pop with their claim by compare-and-swap and their second look before "full" and "empty", `is_empty`, `is_full` and the drop; one thread a slot, every value to the pop of its position, nothing lost, answers true at a moment of the call, progress; the 0.2.6 `is_full` and thirteen other mutations | `just tla arrayqueue` |
| [`disruptor/`](disruptor/README.md) | `kovan_queue::disruptor`: the claim, the gate on the consumers' sequences and its stop at a consumer that ended, the write and the publish of both sequencers, the claim of a ring that nothing gates, the barrier's cut at the published sequences and of another crate's strategy at the dependent cursor, the spinning and the blocking strategy with its lock and condition variable, its sleep for a publish and its wait behind another consumer, the alert, a consumer's batches and its stop behind a sequence never published, handlers and pins that panic, the producer's drop; no slot raced, every event once and in order, no lost wakeup, no asking again for an event still written, all handled at the drop, progress; 23 mutations, the defects of 0.2.6 among them | `just tla disruptor` |
| [`magazine/`](magazine/README.md) | the `recycle` feature's magazine cache for one class: each thread's loaded and previous magazines and their swaps, the depot's two Vyukov rings at their atomic steps (ticket, turn word, the ticket's compare-and-swap, the magazine, the published turn), the refill from the layer below, the hand-off of a full or empty magazine and the release of one the depot has no room for, a thread's exit | `just tla magazine` |
| [`slab/`](slab/README.md) | the slab layer under the magazine cache: an owner's chunks, its free lists and its spare chunk, the inbox other threads push blocks on, the owner's drain, its exit (the counts, the close and its count-downs), the last block back freeing an orphaned chunk and the inbox | `just tla slab` |
| [`atom/`](atom/README.md) | `kovan::Atom` and `AtomOption`: the pointer word, nodes at addresses that can be reused, load, store, `swap` and `take` with the `Removed` that reads the value in its node, `compare_and_swap` and its success guard, `rcu`'s retry loop, `into_inner` and `Drop`, over the reclamation's birth-epoch rule; one object per value, drop once, no use after free, no leak, linearizability, lock-free `rcu`; the 0.1.22 copy in `Removed` and six other defects as mutations | `just tla atom` |
| [`stm/`](stm/README.md) | `kovan_stm`: the lock words, the version clock, a load's validation (a repeat load too), the commit's locking, clock, read-set validation, publication and unlocking, the retires and drops of the write set after the last unlock, rollback and commit hooks, the drops and retires of values and variables; serializability, opacity, all-or-none, drop once, no use after free, no leak, nothing retired or dropped under a lock, termination; the 0.1.22 re-read, the retire under the commit's locks of 0.2.6 and four other defects as mutations | `just tla stm` |
| [`mvcc/`](mvcc/README.md) | `kovan_mvcc`: the timestamp oracle, `begin`'s registration, each transaction's word, reads at their read timestamp that meet a lock and go by its holder's word, prewrite's three passes, the validation's looks at lock, word and records, the primary's and the secondaries' commit, rollback, a panic inside a commit, the embedder's in-flight registry and `safe_read_ts`, a transaction that asks for its horizon and holds it (`Txn::safe_read_ts`), and a GC with `gc_watermark` and its three walks; snapshot reads, no dirty read, first committer wins, all or nothing, serial reads at every mix of levels, one of two that meet commits, a sound watermark and read horizon, a read at a held horizon that finds its version, no leak, termination; fifty-four wrong rules as mutations, four of the six defects of 0.1.22 it found among them. `Versions.tla`: the version store of `InMemoryStorage`, a key's chain with its walks, jumps, puts and collections; every answer one the store gave during the call, a read under a collection's cut told so and never answered "no value" for a commit that was taken, no version read after it was freed, none leaked, every call ends alone; twenty-four wrong rules as mutations. `Locks.tla`: a key's lock as `LockTable::try_lock` and `InMemoryStorage::put_lock` take it, a second time by its holder beside a release and another's claim; a transaction answered `Ok` holds the key until it is released; the plain insert of 0.2.6 as its mutation. `Ended.tla`: the end of a transaction on a thread with no thread ID, which marks its word where it cannot remove its entry, and the registry's walks, which pass over a marked entry and sweep it out; no watermark waits for a transaction that is over or passes one that is open, and no marked entry is left behind; five wrong rules as mutations | `just tla mvcc` |
| [`channel/`](channel/README.md) | `kovan_channel`: both flavors' list and counts, the wait lists, `Signal` and `AsyncSignal` with its `AtomicWaker`, the blocking, deadline and async waits, the bounded sends, the receiver count, the disconnect and `select!`; the list's safety and FIFO order, no loss, no duplicate, no lost wakeup, the waker's contract, termination; the eight defects it found (seven of 0.1.22, one in the fix as first written), two of 0.2.0 it pins (a wait list that kept the waits that ended, a `select!` that used up a wakeup), three of 0.2.6 (a rendezvous receive that woke another send than the one whose value it took, a task polled with another waker that lost its wakeup, a bounded channel that kept what was queued once its last receiver was gone) and thirty-three other wrong rules as mutations | `just tla channel` |
| [`waitslots/`](waitslots/README.md) | `kovan_channel`'s wait list at its atomic steps: the slots and the count, registration with its takeover, the abandon, `notify_one`'s scan bounded by the count, `notify_ticket`'s scan of every slot, `notify_all`; no lost wakeup, one entry per waiter, a count that covers the entries; the 0.2.0 list that kept abandoned entries and seven other wrong rules as mutations | `just tla waitslots` |
| [`clock/`](clock/README.md) | `kovan_channel`'s `after` and `tick`: the due word and its compare-and-swap, `Clock::take` and `wait`, the clock branches of `recv`, `recv_deadline`, `recv_async` and `select!`, the runtime's timer; each due time delivered once and never early, a sound end, no lost wakeup; two defects of 0.2.6 it pins (a receive that waited for good once another receiver took the message, a task polled with another waker that the timer never woke) and five other wrong rules as mutations | `just tla clock` |
| [`ordering/`](ordering/README.md) | the memory orders of `kovan`'s reclamation, under four memory models (SC, x86-TSO, C11 as views over message histories, C11 with load buffering as ARMv8 and POWER allow): the pin's activation (the untag, the exchange, `publish_fence`), the protected load, the read of the node, the leave (the tag store, the exchange), the writer's swap, `try_retire`'s fence, scan and insert, the batch's count; no read of a node meets its free (under C11, every read happens before the free, as miri checks); the Relaxed tag store and the missing fence after an x86-64 activation of 0.2.4 as mutations, each alone, and the activation as a plain store on x86 | `just tla ordering` (seconds) |

Each family's README describes its model, what it leaves out and why, its properties, its
configurations, its code map and its TLC results.

`just tla-all` runs every family (each directory of `proofs/tla/` with an `EXPECTED.txt`), and
`just tla <family> [configuration...]` one family, or only the configurations named; both run
`proofs/tla/run_tlc.sh` (`bash proofs/tla/run_tlc.sh all`, `... <family>`). The script takes the
TLA+ tools from `$TLA2TOOLS` when set, otherwise from `proofs/tla/.tools/tla2tools.jar`, which
it fetches on first use (release v1.7.4, TLC 2.19, the version of every recorded run).
`TLC_WORKERS` caps the workers of a passing configuration (default: TLC's `auto`), `TLC_LIMIT` the
seconds each configuration may take (default 3600). A configuration expected to break a property
runs one worker, so the breadth-first trace is the shortest, and the trace is kept in
`<family>/<configuration>_counterexample.txt`. Each family's `EXPECTED.txt` names what every
configuration must report, and a full run of a family rewrites its `tlc-run.txt`. CI runs the
same checks: `.github/workflows/tla.yml` runs `.github/workflows/tla.sh` on every push to and pull
request against `master`, which fetches tla2tools.jar v1.7.4, checks its SHA-256 and hands it to
`proofs/tla/run_tlc.sh shard <k> 24` through `TLA2TOOLS`, in 24 jobs at once. `shard` deals every
configuration of every family out to the 24 shares, longest first by the seconds it took on a CI
runner as `ci-seconds.txt` records them (`tools/tla-ci-seconds.sh` writes it from CI runs, the
longest time of each configuration when it is given several, since runners differ in speed by up
to a factor of two; for a configuration it does not list, the seconds its family's `tlc-run.txt`
recorded, or 60), so each share takes about a twenty-fourth of the whole, or one configuration longer than that; `bash
proofs/tla/run_tlc.sh plan 24` prints the shares. Every proof check stays within an hour, in CI and locally. In CI a share is stopped and
fails at 58 minutes (`TLC_DEADLINE`, the rest of its job's 60 being setup). Locally, `bash
proofs/tla/run_tlc.sh local` (`just tla-all`) runs 16 shares at once, one worker each at
the lowest priority, dealt by the one-worker seconds the last local run wrote to each family's
`tlc-run.txt`; a share still running at an hour is stopped and fails, and the run rewrites every
`tlc-run.txt`. A model that outgrows the budget is cut down rather than given more time. A new
push to a pull request cancels the run it supersedes.

## What the map models check

The [chained](chained/README.md) and [hopscotch](hopscotch/README.md) families check these.

- Every operation keeps an abstract map (`abs`), changed at the operation's linearization point,
  and a history of its changes (`hist`). A lookup's, a remove's and a conditional insert's answer
  must be a value the key held at some moment of the call (`SeenDuring`), and `insert_if_absent`
  and `get_or_insert` must answer `None` (their own value) exactly when their own write inserted.
  A broken check sets `err`, and each kind has a named invariant:
  - `Exactness`: a conditional insert answers exactly;
  - `CondExact`: a conditional write (`remove_if`, `replace_if`, `compute`) runs its closure
    once, on the value the key holds at the step that writes what the closure decided (or at the
    step that keeps it), and an answer of absence is linearizable;
  - `Linearizable`: lookups and removes answer linearizably;
  - `NoUseAfterFree`: reclamation is modelled as kovan provides it, a pointer loaded from a link
    (a slot) protects its node (entry) for the rest of the operation when the node was not retired
    at the load; reading one not protected so is a use after free;
  - `WalkExact`: a walk yields every key present for its whole length once, nothing never
    present, and (for the hopscotch map) no key twice, (for the chained map) no key more often
    than its lives during the walk.
- `AbsIsContent`: the abstract map is what a lookup of the current table finds (no entry lost,
  none resurrected); `NoDuplicate`: no key has two entries a lookup can find.
- `RetiredUnreachable`: no node or entry is retired while a table in use can reach it.
- `OldFrozen` (chained) and `OldHeld` (hopscotch): a replaced table admits no write.
- `CountExact`: at rest the count is the number of entries.
- `NoResizeBackward`: no resize publishes a table against the direction it was asked for (a
  request to grow never makes the table smaller): a request worked out from a table that has
  been replaced since is given up. Broken by `late_resize` in both families.
- `NoLeak`: when every thread is done, every allocated node or entry is freed, retired, or held by
  a table in use.
- `Termination` (the `*_live` configurations, under weak fairness of every thread): every
  operation ends. `ReaderEnds` (the `*_live_reader` and `*_live_walker` configurations, where
  only the reader is scheduled fairly and every writer may stop anywhere): a lookup or a walk
  ends without waiting for any writer. `HS_live_beside_compute` holds an insert to the same
  property beside a compute of another home that may stop at its closure
  (`move_takes_reserved` breaks it).
- Witnesses (`*_wit_*`): each asserts a case never happens, so TLC's counterexample proves the
  passing configurations reach it and are not vacuous.
- Every property above has at least one mutation (`*_mut_*`) that breaks it, so none of them is a
  check that could never fail. Where TLC stops at another property first, a configuration runs the
  mutation against that property alone (named after the mutation and the property, such as
  `HS_mut_unguarded_remove_count`) and expects that property to break. The properties no 0.1.20
  rule breaks get a mutation of their own: an insert that does not look for its key's entry first
  (`insert_skips_lookup`, `NoDuplicate`), a remove that unlinks a node and never retires it
  (`unlink_no_retire`, chained `NoLeak`), a lookup that waits for a writer guard
  (`get_waits_for_guard`, hopscotch `ReaderEnds`) and an insert that never releases its guard
  (`insert_keeps_guard`, hopscotch `Termination`). `NoError` is the conjunction of the named
  checks above, each of which a mutation breaks.

The hash of a key is the key itself (the identity hasher of the tests), so a configuration places
every key where the case needs it. The worker threads run fixed programs (`MC_*.tla`), a resizer
thread runs a program of grows, shrinks and clears, and the hopscotch writers also grow the table
themselves when an insert finds no room.
