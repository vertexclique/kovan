# Modeling brief: kovan-map, the chained map and the hopscotch map

Source: this repository at `db65b61` (kovan 0.2.7, pull request #53's head). The crate
`kovan-map` is byte for byte the one of kovan 0.2.6 (`diff -rq` of the two directories prints
nothing), so every finding below predates that pull request. Every `file:line` is in
`kovan-map/src/` at that revision. Audit trail: `analysis-report.md`. Defects as data:
`defect-ledger.json`. The finding numbers D-1 to D-13 are this directory's own; the core
crate's (`../kovan/`) are written "core D-n".

## 1. System overview

- **System:** `kovan-map`, Rust, about 5,200 lines of library code: `HashMap`, a chained map
  (`hashmap.rs`, `hashmap/`), and `HopscotchMap`, an open-addressing map (`hopscotch.rs`,
  `hopscotch/`). Both are lock-free for readers, keep an exact count, grow and shrink by
  themselves, and free their nodes and tables through kovan.
- **Category B (concurrent / lock-free).** Every step is one load, store or read-modify-write
  of a shared word. No message, no disk.
- **`HashMap`**: a table of bucket heads, each the head of a Harris-style chain. A link word is
  a node pointer with three flags (`hashmap/node.rs:3-24`): `MARK` (the node is deleted; a
  replace marks the old node with a pointer to the new one), `FROZEN` (a resize or a clear
  has taken the link; it never changes again), `HELD` (a conditional write owns the link while
  its closure runs).
- **`HopscotchMap`**: a table of `capacity + 32` slots and one control word a home bucket: 32 hop
  bits (which of the 32 slots after the home hold a key of that home), a guard bit (one writer
  a home), and a stamp above it that counts the moves. A slot is free, reserved by a
  `compute`, or an entry's address with four hash bits in it.
- **Deviations from the textbook that matter here:**
  - Chained: a replace is one CAS that deletes the old node and links the new one
    (`hashmap.rs:321-327`); a resize freezes each link before it copies, so a landed write is
    never lost and never retried (`hashmap/resize.rs:1-14`).
  - Hopscotch: writers of one home exclude each other by the guard bit, so an update is a plain
    store; a displaced entry is linked in both slots before the old one is freed, and the
    stamp tells a lookup that missed to scan again (`hopscotch/table.rs:569-606`).
- **Concurrency model:** any number of threads through `&self`; a guard (`kovan::pin`) for each
  attempt of an operation; one resizer at a time (`resizing`, "the latch").

## 2. Scenarios

### Scenario 1: a table replaced while writes, reads and walks run

**Mechanism**: a resize or a clear copies a table that others still write to and read from, then
swaps it. A write that lands in the old table after its place was copied is lost; one that is
told to retry although it landed is done twice; a reader that stays on the old table has to
get answers that were true at some moment of its call.

**Evidence**:
- Historical (reference only): #13, #14, #16 (a table proxy born too late), #24 (0.1.21: every
  known race of both maps, among them the resize that lost landed inserts), #41 (0.2.1, R13: a
  panic in a clone during a resize left the latch taken).
- Code:
  - Chained: latch (`hashmap/resize.rs:45-51`), freeze in chain order (`102-129`), copy
    (`133-161`), publication (`164-173`), latch released after (`75-76`). A writer that meets a
    frozen link drops its guard and waits for the latch (`hashmap.rs:287-290`,
    `resize.rs:36-40`). A clone that panics thaws the links (`179-225`).
  - Hopscotch: latch (`hopscotch/resize.rs:98`), every home guard taken and kept for good on
    the old table (`32-43`, `121`), copy (`140-154`), publication (`160`), a shrink that does
    not fit gives the guards back (`171-178`). A writer that finds a guard taken loads the
    table and the latch again (`hopscotch.rs:253-272`).
  - The capacity asked for is computed from the table the write landed in and applied to
    whatever table is current when the latch is taken (`hashmap.rs:463-471`,
    `hashmap/conditional.rs:332-338`, `hashmap/resize.rs:57-59`; `hopscotch.rs:356-378`,
    `hopscotch/resize.rs:107-114`). (D-9)
  - `try_resize` and `clear` of both maps take the latch before `pin()`
    (`hashmap/resize.rs:45, 56` and `84, 91`; `hopscotch/resize.rs:98, 107`;
    `hopscotch.rs:481, 489`). `pin()` can panic when no thread ID is left, and nothing gives the
    latch back. (D-7)

**Affected paths**: `try_resize`, `clear`, every write, `lookup`, `iter`.

**Suggested modeling**: tables as objects with a state (private, current, replaced, retired); one
action for each load and CAS of the freeze loop and for each guard taken; the copy into a private
table folded into the step before it. Writes, reads and a second resize run beside it. A copy that
panics as a fault.

**Priority**: High.
**Rationale**: the part of both maps with the most past defects; a loss here is silent.

### Scenario 2: conditional operations

**Mechanism**: "insert unless present", "remove if", "replace if" and "compute" decide on what
they saw. The decision has to be still true at the write that carries it out, whoever else
writes, resizes or displaces meanwhile.

**Evidence**:
- Historical: #12, #24 (`insert_if_absent` answered with its own copy after a resize), #25
  (0.1.22: the conditional writes).
- Code:
  - Chained: `claim` answers by the CAS that linked its node (`hashmap.rs:371-410`); `Hold`
    (`hashmap/conditional.rs:341-390`) sets `HELD` by one CAS, the closure runs once, one store
    ends it; an absent key holds the chain's last link (`238-253`).
  - Hopscotch: the closure runs under the home guard (`hopscotch/conditional.rs:112-151`,
    `199-349`); an absent key's slot is reserved first (`356-385`).
  - A first look without the guard answers a present key (`hopscotch.rs:404-434`).

**Affected paths**: `insert_if_absent`, `get_or_insert`, `remove_if`, `compare_and_remove`,
`replace_if`, `compare_and_swap`, `compute`.

**Suggested modeling**: the hold (or the home guard) as a step of its own, the closure's decision a
free choice made at the store that ends it, and the abstract value compared at that store.

**Priority**: High.
**Rationale**: the documentation promises exactness; callers build locks and counters on it.

### Scenario 3: what a guard protects

**Mechanism**: kovan protects a node that was reachable when the guard loaded it
(`kovan/src/atomic.rs`, `Atomic::load`). A walk that steps over deleted nodes, or an operation
that reads a node it made itself, can hold a pointer that no such load produced.

**Evidence**:
- Historical: #16 (a proxy's birth epoch stamped too late), #24 (walks through deleted nodes).
- Code:
  - Chained walks step past a deleted node only after `still_links` or after their own snip
    (`hashmap/walk.rs:95-118`, `179-187`, `200-208`).
  - `get_or_insert` reads the value of the node it has just linked
    (`hashmap.rs:396-398`). It never loaded that node. The comment says the guard keeps it from
    being freed. kovan's scan compares the slot's era with the node's birth epoch
    (`kovan/src/slot.rs:446-448`, `kovan/src/guard.rs:1459, 1489, 1543`), and the birth can be
    one epoch ahead of the era: when the walk's snip removed the last node of the chain
    (`walk.rs:99-117`), its `retire_node` can advance the epoch and raises the thread's birth
    epoch without raising its slot's era (`kovan/src/guard.rs:1267-1276`), and the walk ends
    with no further load. (D-1)
  - Every node is retired by the thread whose CAS unlinked it, once
    (`walk.rs:115`, `hashmap.rs:505`); in the hopscotch map by the holder of the home guard
    (`hopscotch/table.rs:680-684`, `hopscotch/conditional.rs:342`).
  - Tables: the chained map's proxy is built with its table (`hashmap/table.rs:81-134`).

**Affected paths**: `find`, `lookup`, `Iter::collect`, `claim`, `HopscotchMap::lookup`,
`find_held`.

**Suggested modeling**: kovan by its contract, not its code. A load protects the node it names
unless the node was retired before. Reading a node that is retired and not protected is the
violation, which is stronger than "freed". A retire may put the birth of the thread's next node
ahead of its guard until its next protected load. A retired node nobody protects can be handed
out again by the allocator at once.

**Priority**: High.
**Rationale**: a wrong answer here is memory unsafety from safe code.

### Scenario 4: displacement and the lookups beside it

**Mechanism**: an insert that finds no free slot near its home moves other keys' entries towards
free slots. A lookup of a moved key can pass the new slot before the move and the old one after
it.

**Evidence**:
- Historical: #14 and #24 (displacement with no exclusion; lookups that missed a moved key).
- Code: the moved entry's home guard is taken (`hopscotch/displace.rs:167`), the entry is linked in
  the free slot by CAS (`210-216`), the new hop bit and the stamp are published in one store
  (`221`), then the old slot is freed (`227`). A lookup that missed reads the control word again and
  scans again when the stamp moved (`hopscotch/table.rs:596-604`).
  - `link_in` puts an entry, or a compute's reservation, in a free slot with a CAS that releases
    and does not acquire (`displace.rs:112-118`). A compute then fills or frees its reservation
    with a plain store (`hopscotch/conditional.rs:366-384`), which is no part of the release
    sequence of the store that freed the slot. A lookup that reads the compute's entry there does
    not learn of the move that left the slot before, and the stamp it reads next is formally
    allowed to be the old one: it answers that a key that moved is not in the map. (D-11)
  - A slot reserved by another home's `compute` counts as free for a move
    (`displace.rs:153-157`), and the CAS into it fails until that closure returns. (D-10)

**Affected paths**: `try_insert`, `place`, `displace`, `move_toward`, `move_entry`, `lookup`.

**Suggested modeling**: a neighborhood of two or three, a few homes whose neighborhoods overlap, one
action for each store of the move.

**Priority**: High.
**Rationale**: the least usual part of the algorithm; an error is a key that is there and not found.

### Scenario 5: user code inside a critical section

**Mechanism**: `Clone`, `Drop` and `Eq` of the keys and values are the user's code. Where the map
runs one while it holds a guard bit, the latch, or a half-finished count, a panic or a call back
into the same map meets the unfinished state.

**Evidence**:
- Historical: R13 (a clone that panics during a resize), #41.
- Code:
  - Chained `claim` clones the value after the node is linked and before it is counted
    (`hashmap.rs:395-400`): a clone that panics leaves the count one short. (D-2)
  - Hopscotch `insert_if_absent` that loses the race drops its own entry under the home guard
    (`hopscotch/displace.rs:45-47`); a replace retires the old entry under it
    (`hopscotch/table.rs:680-684`; a retire inside a section runs a destructor only when a race
    inside kovan left something in the thread's cache). The code says "a guard holder never waits
    for anything" (`hopscotch.rs:250-251`): a destructor that writes to the map there waits for
    the guard its own thread holds. (D-4)
  - Hopscotch `try_resize` drops the copies of a shrink that does not fit under the latch and every
    home guard (`hopscotch/resize.rs:149`). It retires the old table under the latch (`165`),
    and `clear` retires every entry under both (`hopscotch.rs:511`): the same mistake, with the
    same condition on kovan's cache as in D-4. (D-5)
  - Chained `try_resize` and `clear` drop their guard, which runs pending destructors, before they
    release the latch (`hashmap/resize.rs:75-76`, `95-96`): a destructor that clears the map
    waits for its own thread. (D-6)

**Affected paths**: `claim`, `try_insert`, `replace_held`, `try_resize`, `clear`.

**Suggested modeling**: the panicking clone as a fault in the chained model. The destructors by code
review and tests: the model would only restate which lock is held where.

**Priority**: Medium.
**Rationale**: needs a destructor or a clone that does unusual work; the consequence is a hang for
every writer.

### Scenario 6: iteration during mutation

**Mechanism**: a walk visits a structure that is relinked, displaced and replaced under it, and
promises each entry that stays exactly once.

**Evidence**:
- Historical: #24 (walks that yielded a displaced entry twice or not at all).
- Code: chained `Iter` keeps its table and takes a bucket in one validated pass
  (`hashmap/iter.rs:127-160`); hopscotch `Iter` walks the slots of one table and recognizes an entry
  it met before by the home's hop bits (`hopscotch/iter.rs:112-182`).
- Code: hopscotch `clear` empties the slots in order and takes a home's hop bits right after that
  home's own slot (`hopscotch.rs:498-519`), up to 31 slots before the last entry of the home goes.
  Between the two a lookup answers that the key is not there, and a walk that starts then yields
  it. The documentation of `iter` promises "an entry the walk finds in a slot is one a lookup finds
  too" (`hopscotch/iter.rs:22-41`). (D-13)

**Suggested modeling**: a process that walks, with the set of keys present since it began, and a
count of the times each was yielded.

**Priority**: Medium.

### Scenario 7: the map's size

**Mechanism**: capacity follows the count through requests made outside the latch.

**Evidence**:
- Code: a stale request (D-9, Scenario 1). The hopscotch map answers "no slot within reach" by
  doubling (`hopscotch.rs:383-388`), and more than 32 keys with one full hash never fit, so the
  table doubles until memory ends; pull request #24 lists this as a known limit, the crate's
  documentation does not. (D-8) `with_capacity` rounds up with `next_power_of_two`, which wraps to
  0 in a release build for more than 2^63 and gives the minimum
  (`hashmap/table.rs:103`, `hopscotch/table.rs:444`). (D-12)

**Suggested modeling**: the direction of a request against the change it makes, as an invariant for a
hunt. The rest by code review.

**Priority**: Low.

## 3. Modeling recommendations

### 3.1 Model

Two models, one a map, each with its own trace specification.

- **Chained** (`spec/chained/`): link words with their three flags; the writers' walk with its snip and
  its retire; the readers' walk with its check; insert, claim, get-or-insert, remove, the
  conditional writes; count, grow and shrink requests; freeze, copy, publish, retire, undo; clear;
  the walk of `iter`. Small tables (1, 2 and 4 buckets), as many nodes as the calls of a
  configuration can use, 2 or 3 processes.
- **Hopscotch** (`spec/hopscotch/`): the control word (bits, guard, stamp), the slots, free, reserved and
  entries; the guardless lookup with its second look; insert with its first look, displacement, the
  conditional writes; count and requests; the resize that holds every guard, its failed shrink; clear;
  the walk of `iter`. A neighborhood of two, and of three where a displacement needs a choice.
- One action for each load, store or read-modify-write of a shared word. Steps on memory that no other
  thread can reach (a new node, a new table) are folded into the shared step before them.

### 3.2 Do not model

| Left out | Why |
|---|---|
| Memory orderings | TLC checks sequential consistency only. The orderings were read one by one; D-11 is the one gap found, and Miri shows it (`repro/gated/`). |
| kovan's algorithm | Checked in `../kovan/`. Its contract is used instead. |
| Hash quality, the tag bits, prefetching, the groups of 64 of `for_each` | No effect on which step follows which. |
| `extend`, `FromIterator`, `force_remove`, `keys`, `values`, `len` | Compositions of the operations modeled. |
| `HashMap::drop`, `IntoIter` | Exclusive access. |
| Destructors that call back into the map | See Scenario 5: code review and tests. |

### 3.3 Fault model

| Fault | Effect | Relevant to |
|---|---|---|
| A thread is stopped anywhere, for any time | Every interleaving of the steps | All |
| A user clone panics during a resize | The migration is undone | Scenario 1 |
| A user clone panics in `get_or_insert` after the link | The call ends uncounted | Scenario 5 |
| The epoch advances at any retire | The next node's birth is ahead of the guard | Scenario 3 |
| The allocator hands out a freed node at once | An old pointer names a new node | Scenario 3 |

### 3.4 Assumptions

- kovan keeps its documented contract. Core D-1 (a guard after a caught ID panic protects nothing), D-2
  and D-3 (guards kept past the thread's exit) break it; every map operation relies on it, so each
  of those findings also reaches this crate. They are not reported again here.
- `Hash` and `Eq` of the keys are consistent and `Hash` is stable.
- The model's processes keep no guard between operations, except the walk, which keeps one from its start
  to its end.

## 4. Proposed extensions

| Extension | Variables | Purpose | Scenario |
|---|---|---|---|
| Abstract map | the value of each key, changed at the write that carries it out | linearizability of every answer | 1, 2, 4 |
| Values seen | for each call, the values its key held since the call began | answers of reads | 1, 4 |
| Protection | for each process, the nodes it loaded after they were retired; whether its next node is born ahead of its guard | reads of unprotected nodes | 3 |
| Node reuse | a retired node nobody protects can be allocated again | ABA | 3 |
| Walk record | for each walk, how often each key was yielded | exactly once | 6 |

## 5. Proposed invariants

| Name | Type | Meaning | Scenarios | Violated by |
|---|---|---|---|---|
| Linearizable | safety | every answer was the key's value at a moment of the call; every write replaces exactly the value it answers with | 1, 2, 4 | a lost or repeated write |
| AbsIsContent | safety | the current table holds each key once, with its abstract value | 1, 2, 4 | a copy that misses a landed write |
| NoUnprotectedRead | safety | no node is read that is retired and not protected | 3 | D-1 |
| RetiredUnreachable | safety | no retired node is in a chain or slot of a table in use | 3 | retire before unlink |
| RetiredOnce | safety | a node is retired by one thread, once | 3 | two threads that both think they unlinked it |
| HeldByOne / GuardByOne | safety | a held link or a home guard has one owner, and only the owner changes it | 2 | a CAS that ignores the flag |
| FrozenFinal / OldHeld | safety | a replaced table never changes | 1 | a write that lands late |
| CountExact | safety | the count is the number of live entries, but for calls between their write and their count | 1, 5 | D-2 |
| WalkExact | safety | a key present for the whole walk is yielded once (chained: and with a value it held) | 6 | a pass that goes back |
| WalkValues | safety (hopscotch) | what a walk yields for a key is a value the key held during the walk | 6 | D-13 |
| CleanAtRest | safety | with every call over: no deleted node linked, nothing leaked, the latch free | 1, 5 | a missed cleanup |
| NoWaitForReserved | safety (hunt, hopscotch) | no insert works towards a slot another home's compute has reserved | 4 | D-10 |
| ResizeDirection | safety (hunt) | a grow request never installs a smaller table, a shrink request never a larger one | 7 | D-9 |
| Termination | liveness | under fair scheduling every call returns | 1, 2 | a wait for oneself |

## 6. Findings

### 6.1 Model-checkable questions

| Question | Scenario | Checked by |
|---|---|---|
| Can a write land in a table after its place in it was copied? | 1 | AbsIsContent, FrozenFinal / OldHeld |
| Can a claim that lost, or met a resize, answer with its own value? | 2 | Linearizable |
| Can a lookup miss a key that is present for its whole call? | 1, 4 | Linearizable |
| Can a walk step to a node that was retired before it loaded the pointer? | 3 | NoUnprotectedRead |
| Can a pointer to a node that was freed and handed out again pass a CAS? | 3 | Linearizable, AbsIsContent with node reuse |
| Does a clone that panics during the migration leave a map that works? | 1, 5 | CleanAtRest, Termination |
| Can two moves of one entry, or a move and a remove, lose or double it? | 4 | AbsIsContent, WalkExact |
| Can a late grow request shrink the table? | 7 | ResizeDirection |
| Can a walk yield an entry that a lookup before it did not find? | 6 | WalkValues |
| Does an insert wait for a closure of another home's compute? | 4 | NoWaitForReserved, WritersReturn |

### 6.2 Defect ledger

The same thirteen entries as `defect-ledger.json`. "Verification" says how each is checked: MC (the model
can reach it), CR (code review and a reproduction).

| ID | Location | Trigger | Wrong behavior | Evidence | Category | Verification | Scenario | Known |
|---|---|---|---|---|---|---|---|---|
| D-1 | `hashmap.rs:386-398`, `hashmap/walk.rs:95-118` | `get_or_insert` of an absent key whose walk unlinks the chain's last node; that retire advances the epoch; another thread removes the new key and reclaims while the value is cloned | the value is freed while `V::clone` reads it | `kovan/src/guard.rs:1267-1276`, `kovan/src/slot.rs:446-448`; no load between the retire and the allocation | concurrency | MC | 3 | no |
| D-2 | `hashmap.rs:395-400` | `V::clone` panics in `get_or_insert` after the link | the entry is in the map and not counted: `len()` one short, `is_empty()` true for one entry | `on_insert` runs before `landed` | low-level | MC | 5 | the audit's F-7, by reading |
| D-3 | `hashmap.rs:110-121` | a `&HashMap<K, V>` coerced to a map of a supertype of `V` or `K` | a value of a shorter-lived or narrower type is stored and read back as the original type, from safe code | `PhantomData<(K, V)>` over a type-erased table; writes through `&self` | low-level | CR | 5 | no |
| D-4 | `hopscotch/displace.rs:45-47`, `hopscotch/table.rs:680-684` | a claim that loses drops its key and value (or a replace retires, by review only) under the home guard; that destructor writes to the map | the thread waits for its own guard, then every writer of the home and every resize | "a guard holder never waits for anything", `hopscotch.rs:250-251` | concurrency | CR | 5 | no |
| D-5 | `hopscotch/resize.rs:149, 165`, `hopscotch.rs:511` | a shrink that does not fit drops its copies (or a clear, a resize retires, by review only) under the latch and the home guards; that destructor writes to the map | the thread waits for itself, then every writer | same comment, `hopscotch/resize.rs:25-26` | concurrency | CR | 5 | no |
| D-6 | `hashmap/resize.rs:75-76, 95-96` | the guard dropped before the latch runs a destructor that clears the map | the thread waits for its own latch | order of the two lines | concurrency | CR | 5 | no |
| D-7 | `hashmap/resize.rs:45, 56, 84, 91`, `hopscotch/resize.rs:98, 107`, `hopscotch.rs:481, 489` | `pin()` panics (no thread ID left) after the latch is taken, and the panic is caught | the latch stays taken: hopscotch writers and every `clear` wait for good, the chained map never resizes again | no unwind guard before `pin()` | concurrency | CR | 1 | no |
| D-8 | `hopscotch.rs:383-388` | more than 32 keys with one hash (or with equal low bits, up to that size) | the table doubles on every insert until memory ends | no bound on the doubling; the default hasher has a fixed seed | low-level | MC | 7 | #24 lists it, the documentation does not |
| D-9 | `hashmap.rs:463-471`, `hashmap/conditional.rs:332-338`, `hashmap/resize.rs:57-59`, `hopscotch.rs:356-378`, `hopscotch/resize.rs:107-114` | a resize asked for by a write is delayed past other resizes | a grow request shrinks a table that has grown meanwhile (or the reverse); content is kept, the work is wasted | the target is computed before the latch | protocol | MC | 7 | #28 and `proofs/tla/hopscotch/README.md` record the late shrink, not the grow that shrinks |
| D-10 | `hopscotch/displace.rs:153-157` | an insert has to move an entry into a slot another home's `compute` has reserved | it fails and tries again until that closure returns | the documentation names only that home's writers and a resize | protocol | MC | 4 | no |
| D-11 | `hopscotch/displace.rs:112-118`, `hopscotch/conditional.rs:366-384`, `hopscotch/table.rs:594-604` | an entry comes to a slot and moves out again between a compute's look at that slot and its claim of it; a lookup of the moved key then reads the compute's entry | the stamp the lookup reads next may formally be old: it misses a key that is in the map | the claim releases and does not acquire; the compute's store after it is a plain one | low-level | CR | 4 | no |
| D-12 | `hashmap/table.rs:103`, `hopscotch/table.rs:444` | `with_capacity` of more than 2^63 in a release build | 64 buckets instead of a failure | `next_power_of_two` wraps | low-level | CR | 7 | no |
| D-13 | `hopscotch.rs:498-519` | a `clear` of the hopscotch map; a lookup, then a walk, between the slot of a home and the last slot of its neighborhood | the lookup answers that the key is not there, the walk that starts after it yields the key | the hop bits of home i go with slot i, its entries can sit up to slot i+31 | protocol | MC | 6 | the audit's F-4, by reading |

## 7. Reference pointers

- Code: `kovan-map/src/hashmap.rs`, `hashmap/{walk,resize,conditional,iter,table,node}.rs`;
  `kovan-map/src/hopscotch.rs`, `hopscotch/{table,displace,resize,conditional,iter}.rs`.
- Protection: `kovan/src/atomic.rs` (`Atomic::load`), `kovan/src/guard.rs:344-415`, `1267-1276`,
  `1450-1560`, `kovan/src/slot.rs:446-448`.
- History: `CHANGELOG.md`; pull requests #13, #14, #16, #24, #25, #28, #41, #43, #49;
  `docs/REGRESSIONS.md` R1 to R24.
- The repository's own models of the same code: `proofs/tla/chained/`, `proofs/tla/hopscotch/`. Read for
  what they leave out, not copied.
