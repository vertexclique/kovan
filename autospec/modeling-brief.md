# Modeling brief: kovan core, the slot table and the reservations it carries

Source: this repository at `8eba37a` (branch `perf/first-use`, pull request #53 against
`7355dc8`, kovan 0.2.6). Every `file:line` below is in `kovan/src/` at that revision.
Audit trail: `analysis-report.md`. Defects as data: `defect-ledger.json`.

## 1. System overview

- **System:** kovan, Rust. The core crate is about 4,600 lines without tests
  (`guard.rs` 2,223, `slot.rs` 866, `reclaim.rs` 394, `retired.rs` 209).
- **Category B (concurrent / lock-free).** Every step is an atomic instruction on shared
  words (exchange, compare-exchange, fetch-and, fetch-or); there is no message passing, no disk.
- **Algorithm:** wait-free memory reclamation after Crystalline-W: a thread reserves an era in
  its slot while it holds a guard; a retire places one node of its batch in every slot whose
  era covers the batch, and the batch is freed once every such slot has been walked.
- **Deviations from the reference that matter here:**
  - A slot is *left* at the outermost guard drop (list word `INVPTR`, era word tagged
    `ERA_INACTIVE`) and *activated* at the next outermost pin (`slot.rs:606-640`). The
    reference keeps a slot active between operations.
  - The slot groups live in a two-level table that is built lazily: a table of 512 page
    pointers made at the first use of the process, pages of 128 groups made when the first ID
    of a page is handed out (`slot.rs:644-737`). **This is what pull request #53 changes:**
    the table and a page are now built in their allocations (`ASMRState::boxed`
    `slot.rs:684-716`, `SlotPage::boxed` `slot.rs:395-403`, `ThreadSlots::write_inactive`
    `slot.rs:569-589`) instead of as values moved to the heap.
  - Thread IDs are recycled through a bitmap of released IDs (`slot.rs:789-839`).
  - A thread's exit (`Handle::cleanup`, `guard.rs:1815-1872`) leaves its slot, places what it
    still holds (padded with fillers), and only then releases its ID. Code that runs in a
    thread-local destructor after that exit still works: a pin there starts a *late* section
    with an ID of its own (`guard.rs:247-261`, `482-487`), a retire there uses a handle of its
    own (`guard.rs:2186-2191`).
- **Concurrency model:** OS threads; per-thread state in a thread-local `Handle` of `Cell`s
  with no destructor (`guard.rs:104-176`, `1882-1889`); shared state is the table, the pages,
  the global epoch (`slot.rs:665`) and the retired nodes.

## 2. Scenarios

### Scenario 1: a guard without a reservation

**Mechanism**: the number of live guards (`Handle::pin_count`) and the activation of the
thread's slot are two pieces of state changed at different points, and three paths change one
without the other, so a `Guard` exists (and loads through it) while the slot's list word is
`INVPTR`, which every scan skips (`guard.rs:1450-1453`).

**Evidence**:
- Contract: "While a Guard exists, the thread's reservation slot is active and publishes an
  epoch" (`guard.rs:47-48`).
- Code analysis:
  - `Handle::pin` raises the count (`guard.rs:633`) before `enter()` (`guard.rs:637`). The
    first `enter()` of a thread claims an ID (`slots()` `guard.rs:276-291`, `tid()`
    `247-261`, `alloc_tid` `slot.rs:789-831`), which panics when every ID is handed out
    (`slot.rs:809-813`). `alloc_tid` is written to survive that panic being caught
    (`slot.rs:804-805`); the handle is not: the count stays 1 with no guard, so every later
    `pin()` of the thread takes the nested branch and enters nothing. (D-1)
  - `cleanup` ends a live section by setting the count to 0 on the grounds that "no code can
    use it any more" (`guard.rs:1827-1830`). A `Guard` is `'static` and can sit in another
    thread-local whose destructor runs after kovan's; that destructor can still load through
    it. `protect_load` then takes the cold path (`cached_epoch` was reset, `guard.rs:1870`),
    claims an ID (`guard.rs:383`) and publishes an era (`guard.rs:402`) on a slot that was
    never activated. The ID it claims is marked late (`guard.rs:255-257`) with no section to
    end it. (D-2)
  - `unpin` does not know which section a guard belongs to (`guard.rs:437-445`). A guard that
    outlived the exit, dropped while a late section is live, finds the count at 1 and runs
    `leave()`, which ends the late section (`guard.rs:483-486`) under its live guard. (D-3)
- Historical: R2 in `docs/REGRESSIONS.md` (a pin after the exit protected nothing, fixed in
  0.2.1 by late sections) is the same consequence reached by another path. Reference only.

**Affected code paths**: `Handle::pin`, `enter`, `tid`, `claim_tid`, `protect_load`,
`protect_load_cold`, `unpin`, `leave`, `cleanup`.

**Suggested modeling approach**:
- Variables: per thread `pinCount`, the set of guard tokens it holds (each with the exit
  generation it was made in), `tid`, `late`, `exited`; per slot the list word and the era word
  with its tag.
- Actions: `pin` split into `PinCount` and `Enter` (the claim inside `Enter` can fail when no
  ID is free, the failure returns to the caller as a caught panic); `LoadCold` as its own
  action that claims and publishes without activating; `GuardDrop` on any token the thread
  holds; `Exit` (`cleanup`) that leaves tokens in place.
- Granularity: `PinCount` and `Enter` must be separate; `LeaveMark`/`Leave` separate.

**Priority**: High
**Rationale**: breaks the crate's central contract from safe code; three independent paths.

### Scenario 2: state raised before a claim that can panic

**Mechanism**: an operation changes handle state and then calls `tid()`, whose claim panics at
ID exhaustion; nothing restores the state on unwind.

**Evidence**:
- `flush` sets `in_reclaim` (`guard.rs:1784`) and then calls `tid()` (`guard.rs:1785`). After a
  caught panic `in_reclaim` stays set: every later `flush` returns at `guard.rs:1781-1783`,
  `leave_cold` never drains (`guard.rs:510-512`), and a retire never drains
  (`guard.rs:1143`, `1258`). (D-4)
- `cleanup` claims an ID for a thread that retired without pinning (`guard.rs:1821-1823`); it
  runs in a thread-local destructor, where a panic aborts the process. (D-5)
- `enqueue_due` calls `increment_era(self.tid())` after it raised `alloc_counter`
  (`guard.rs:1250-1252`): the first retire of a thread that never pinned claims an ID.
- Same root as D-1.

**Affected code paths**: `flush`, `enqueue_due`, `cleanup`, `retire_after_exit`.

**Suggested modeling approach**: the ID-exhaustion fault of Scenario 1, applied at each
`tid()` call the model has. `in_reclaim` is not modeled (see 3.2), so D-4 and D-5 are checked
by code review and tests.

**Priority**: Medium
**Rationale**: needs every ID handed out (65,536); consequences are memory held or an abort.

### Scenario 3: first use, the table and its pages (the code this pull request changes)

**Mechanism**: lazily built shared memory published by compare-exchange: racing builders, one
winner, the losers free theirs; a reader must never see memory that is not whole.

**Evidence**:
- Historical (reference only): R17 (the first use ran off a small stack, fixed by this pull
  request); its tests in `kovan/src/slot/tests.rs` and `kovan/tests/first_use.rs`.
- Code analysis (no defect suspected; the contracts to model):
  - `global()` (`slot.rs:861-863`): `OnceBox::get_or_init(ASMRState::boxed)`. Every racer
    builds a zeroed table; one is published; a loser's is dropped. A table holds no page until
    it is published, so a dropped table frees everything it owns.
  - `ensure_page` (`slot.rs:719-737`): load, build (`SlotPage::boxed` writes every group
    inactive, `slot.rs:379-403`, `569-589`), compare-exchange from null, the loser frees.
  - `alloc_tid` (`slot.rs:789-831`): one pass over the released bits (claim by `fetch_and`),
    else `ensure_page` for the page of `next_tid` and then a compare-exchange of `next_tid`,
    retried when another thread took that ID. The page is ensured before the ID is visible
    (`slot.rs:814-817`).
  - Scans read `max_threads()` = `next_tid` and then `thread_slots(i)` for every `i` below it
    (`guard.rs:1443-1447`, `946-952`); `thread_slots` dereferences the page pointer with only
    a debug assertion (`slot.rs:741-750`).

**Affected code paths**: `global`, `ASMRState::boxed`, `SlotPage::boxed`,
`ThreadSlots::write_inactive`, `ensure_page`, `alloc_tid`, `release_tid`, `thread_slots`,
`max_threads`.

**Suggested modeling approach**:
- Variables: `table` (null or a table id), per thread a private table and a private page being
  built with a per-group "written" flag, `pages[p]`, `nextTid`, `released`, the set of freed
  tables and pages.
- Actions: `TableLoad`, `TableBuild`, `TablePublish` (CAS, loser frees); `PageLoad`,
  `PageBuild` (one group at a time is not needed: one action that writes all), `PagePublish`
  (CAS, loser frees); `TidClaim` (per released bit), `TidFresh` (load, ensure, CAS).
- Granularity: every load / CAS its own action; the build of a page one action.

**Priority**: High
**Rationale**: the requested scope.

### Scenario 4: an ID handed from an exited thread to a new one, under a retire in flight

**Mechanism**: a slot outlives its owner. A retire that scanned the slot under the old owner
inserts under the new one, or finds the slot left and rolls back; the new owner's activation
must take whatever is in the list word.

**Evidence**:
- `activate` exchanges, never stores, because "the slot left INVPTR may hold a node a retire
  exchanged in and has not rolled back yet" (`slot.rs:599-604`).
- `try_retire` insert: check `INVPTR` (`guard.rs:1537`), re-check the era (`1543`), exchange
  (`1551`), rollback when it displaced `INVPTR` (`1555-1576`), link (`1582-1599`), read the
  tag and undo (`1610-1618`), count (`1620`), adjust (`1625-1633`).
- `cleanup` releases the ID last, "after every destructor this exit ran"
  (`guard.rs:1855-1860`).
- A new owner's first pin activates with the old owner's era still in the word
  (`slot.rs:607-617`) and a zero `cached_epoch`, so it always publishes (`guard.rs:665`).

**Affected code paths**: `ThreadSlots::activate`, `ThreadSlots::leave`, `try_retire`,
`reclaim::traverse`, `cleanup`, `alloc_tid`, `release_tid`.

**Suggested modeling approach**:
- Variables: per slot `first` (INV, EMPTY or a node), `era`, `tagged`; per node `next`
  (null, INV, or a node), its batch; per batch `refs`, `minBirth`, `freed`.
- Actions: the scan one slot at a time (list word read and era read separate), the insert
  phase one atomic operation per action, `traverse` one node per action.
- Granularity: fine; this is where a lost node or an early free would hide.

**Priority**: High
**Rationale**: the handover is where the table (Scenario 3) and the reservations meet.

### Scenario 5: the order of an exit, and sections that run during it

**Mechanism**: an exit is leave, place, release, in that order; a section a destructor starts
during the place re-enters the exiting ID's slot.

**Evidence**: `cleanup` (`guard.rs:1832-1870`), `place_all` (`guard.rs:1792-1809`); R1 and R2
(reference only).

**Suggested modeling approach**: `Exit` as a sequence of actions (`ExitLeave`, `ExitPlace`,
`ExitRelease`); optionally one section inside `ExitPlace`.

**Priority**: Medium
**Rationale**: covered in depth by the hand-written reclaim model; here as the context of
Scenario 4.

## 3. Modeling recommendations

### 3.1 Model

- **The table and its pages** (Scenario 3): as above. How: per-thread private objects, CAS
  publish, a freed set.
- **Thread IDs** (Scenarios 1 to 4): `alloc_tid` and `release_tid` at the granularity of their
  atomic operations, with `MaxThreads` a model constant so that exhaustion is reachable.
- **The reservation of slot 0**: `PinCount`, `Activate` (tag clear, exchange), the epoch read,
  the publication (`do_update` `guard.rs:568-605`), the re-read loop of `transition`
  (`guard.rs:691-712`) up to the model's epoch bound, `LeaveMark`, `Leave`, the traversal of
  what an exchange took.
- **Protected loads**: the fast path (`guard.rs:357-373`) and the cold path's republication
  (`guard.rs:389-414`).
- **Retire**: the batch (`enqueue_node` `guard.rs:1139-1200`), with `RetireFreq` and
  `EpochFreq` as constants (64 and 128 in the code), `take_batch`, `try_retire` scan and
  insert, `merge_batch` when a batch is not placed, the epoch advance (`guard.rs:1267-1276`).
- **Traversal and free**: `reclaim::traverse` (`reclaim.rs:260-299`) and the free of a batch
  whose count reached zero (`free_batch_list`, the destructors as one action per batch).
- **Exit and what follows it**: `cleanup`, a late pin, a retire after the exit, a guard kept
  past the exit (loads and drop).
- **How they interact**: a thread's first pin runs table, page and ID actions inside `Enter`;
  a scan reads `nextTid` and the pages; an exit releases an ID that a new thread's `Enter`
  claims while a third thread's insert targets that slot.

### 3.2 Do not model

- **The helping slow path and the helper slots** (`slow_path`, `help_read`, `help_thread`,
  `guard.rs:737-1138`): entered only after 16 publications that each met a moved epoch
  (`guard.rs:694-711`). With the model's epoch advances bounded below 16 it is unreachable,
  so leaving it out loses no behavior of the bounded model. It has its own hand-written
  model (`proofs/tla/reclaim`, 177 configurations). The traces must not enter it: the harness
  reports a run that does.
- **Escalation to the unconditional reservation** (`escalate`, `guard.rs:423-428`): the same
  argument, 16 moved epochs inside one load.
- **Memory orderings and fences**: the model is sequentially consistent. The Dekker pairing of
  the publication fence with the scan fence is outside it (the repository's Miri, shuttle and
  loom-style runs are the tools for that).
- **The values of a page's bytes** (alignment, the exact words): a property of one thread's
  writes to private memory, checked by the crate's own tests under Miri. Revised when the
  spec was written, because these writes are what the pull request changes: the model keeps,
  for each group of a page, whether its word pairs, the words of its help states and the
  bytes between them are stale, zero or set (`spec/kovan_firstuse.tla`), and the trace
  harness reads the real bytes at each step (`spec/instrumentation-spec.md`).
- **`in_reclaim` and destructor re-entrancy** (a destructor that flushes or retires inside a
  free): sequential, per-thread logic with tests of its own (`kovan/tests/leave.rs`).
- **The `recycle` feature** (the node cache): outside the requested scope.
- **Fillers as nodes**: a padded batch is modeled as a batch that always has a node for
  every eligible slot; the filler's allocation and free are not tracked.

### 3.3 Fault model

| Fault | Effect in this system | Relevant to |
|-------|-----------------------|-------------|
| Thread interleaving | Any thread can be preempted between two atomic operations; the lists above name them | baseline |
| A thread stops for good | The crate claims every operation completes "whatever other threads do, including threads stopped for good" (`lib.rs:9-12`): safety must hold with any thread stopped anywhere | baseline |
| Thread-ID exhaustion, caught | `alloc_tid` panics when `next_tid` reaches the maximum and no ID is released (`slot.rs:809-813`) and is written to be survivable (`slot.rs:804-805`). It strikes inside `enter`, `protect_load_cold`, `flush`, `enqueue_due`, `cleanup` | Scenarios 1, 2 |
| Thread-local destruction order | Other thread-locals' destructors run after kovan's exit and still pin, load, retire, and drop guards made before it (`guard.rs:72-82`, `433-435`) | Scenarios 1, 5 |
| Losing a publication race | A racer's table or page is not the one published (`slot.rs:729-735`, `OnceBox`) | Scenario 3 |

### 3.4 Assumptions

- 128-bit atomics are lock-free (asserted at the first use, `slot.rs:692-697`).
- An allocation that fails aborts the process (`Box`): no error path to model.
- The caller of `retire` has unlinked the value and retires it once (the function's contract).
- A guard never dropped (`mem::forget`) keeps its section for good: documented
  (`guard.rs:80-82`). That a forgotten or kept guard is never *used* after the exit
  (`guard.rs:1827-1829`) is an assumption about the caller that safe code can break: recorded
  as D-2 and D-3, not assumed.

## 4. Proposed extensions

| Extension | Variables | Purpose | Scope / Contract / Scenario |
|-----------|-----------|---------|------------|
| Lazy table | `table`, `privTable`, `freedTables` | racing first use | Scenario 3 |
| Lazy pages | `pages`, `privPage`, `pageWhole`, `freedPages` | page publish before ID publish | Scenario 3 |
| ID allocator | `nextTid`, `released`, per-thread `tid` | fresh and recycled claims, exhaustion | Scenarios 1 to 4 |
| Left / active slots | `first`, `era`, `tagged` | the tag protocol of leave, activate and insert | Scenario 4 |
| Guard tokens | `guards`, `pinCount`, `late`, `exited` | guards that outlive a section | Scenario 1 |
| Retire lists | `nodeNext`, `batchRefs`, `batchMin`, `freed`, `cache` | lost node, early free | Scenario 4 |
| Reads | `cell`, per-thread `held` | what a guard protects | Scenarios 1, 4 |

## 5. Proposed invariants

| Invariant | Type | Description | Targets |
|-----------|------|-------------|---------|
| TableOne | Safety | every thread that got a table got the published one; it is never freed; every other table built is freed or still private | Scenario 3 |
| PageWholeWhenPublished | Safety | a published page has every group written inactive at its publication; a published page is never replaced or freed | Scenario 3 |
| PageBeforeId | Safety | for every ID below `nextTid` the page of that ID is published | Scenario 3, scans |
| IdUnique | Safety | no two threads hold the same ID; a held ID is not in `released` | Scenarios 3, 4 |
| SlotOwnerOnly | Safety | only the holder of an ID activates or leaves its slot | Scenarios 4, 5 |
| GuardImpliesActive | Safety | a thread that holds a guard token and is not inside `pin` or the exit has its slot active | Scenario 1, D-1 to D-3 |
| NoFreeUnderGuard | Safety | a value a thread loaded through a guard is not freed while the thread still holds that guard | Scenarios 1, 4 |
| FreedOnce | Safety | a batch is freed at most once, and only with its count at zero | Scenario 4 |
| NoLoss | Safety (at rest) | when every thread is done and has exited, every retired value is freed | Scenario 4 |
| IdBack | Safety (at rest) | when every thread is done and has exited, every ID handed out is released | Scenario 1 (D-2) |

No liveness property: the progress questions of this code live in the helping path, which is
out of scope.

## 6. Findings pending verification

### 6.1 Model-checkable

| ID | Description | Expected invariant violation | Scenario |
|----|-------------|----------------------------|------------|
| MC-1 | Can a thread hold a guard while its slot is inactive: after a caught ID-exhaustion panic in its first pin, after its exit with a guard kept in a thread-local, or after such a guard is dropped during a later section? | GuardImpliesActive, NoFreeUnderGuard, IdBack | 1 |
| MC-2 | Can a scan reach an ID whose page is not published, or a page that is not whole? | PageBeforeId, PageWholeWhenPublished | 3 |
| MC-3 | Can two live threads hold one ID (a fresh claim racing a recycled one, two claims of one released bit)? | IdUnique | 3 |
| MC-4 | Across an ID handover, can a node a retire exchanged into the slot be lost, or a batch be freed under the new owner's section? | NoLoss, NoFreeUnderGuard, FreedOnce | 4 |
| MC-5 | Can a section a destructor starts during an exit meet another owner of the ID? | SlotOwnerOnly | 5 |

### 6.2 Defect ledger

| ID | Location | Trigger | Wrong behavior | Evidence | Category | Verification | Scenario | Known |
|----|----------|---------|----------------|----------|----------|--------------|----------|-------|
| D-1 | `guard.rs:631-643` | A thread's first `pin()` panics in `alloc_tid` (every ID handed out), the panic is caught, the thread pins again | `pin_count` stays 1 with no guard; every later `pin()` on the thread is a nested pin that enters nothing, so its guards reserve nothing and what they load can be freed under them | `guard.rs:633` before `637`; `slot.rs:804-813`; scans skip `INVPTR` at `guard.rs:1450-1453`; contract `guard.rs:47-48` | concurrency | MC | 1 | none |
| D-2 | `guard.rs:1827-1830`, `344-415` | A `Guard` kept in a thread-local that is destroyed after kovan's exit is used for a load there | The load publishes an era on a slot that was never activated (unprotected), claims an ID marked late with no section, and that ID is not released unless the thread pins again | `guard.rs:1830`, `1870`, `383`, `402`, `255-257`, `443` | concurrency | MC | 1 | none |
| D-3 | `guard.rs:437-445`, `482-487` | A guard that outlived the exit is dropped while a late section's guard is live | The drop finds the count at 1 and runs `leave()`, which ends the late section: the live guard reserves nothing from then on | `guard.rs:439-441`, `483-486` | concurrency | MC | 1 | none |
| D-4 | `guard.rs:1784-1785` | `flush()` on a thread with a batch and no ID panics in `alloc_tid`, the panic is caught | `in_reclaim` stays set: later flushes return at once and the thread's freed batches are not destructed until it exits | `guard.rs:1781-1785`, `510-512`, `1143`, `1258` | low-level | CR | - | none |
| D-5 | `guard.rs:1821-1823`, `2186-2191` | A thread that retired without pinning exits (or retires after its exit) while every ID is handed out | `claim_tid` panics inside a thread-local destructor: the process aborts | `guard.rs:1822`, `2190`; `slot.rs:809-813` | low-level | CR | - | none |

A sixth defect, D-6 (`slot.rs:789-813`: a claim can panic with an ID free once every ID
has been handed out), is not in this ledger: the code analysis did not see it. The model
checker found it later; it is entry 6 of `confirmed-bugs.md`.

## 7. Reference pointers

- Audit trail: `analysis-report.md`.
- Key source: `slot.rs:363-404` (page), `542-640` (slot group, activate, leave), `643-863`
  (table, IDs, `global`); `guard.rs:104-291` (handle, ID claim), `344-415` (load), `437-529`
  (drop, leave), `568-712` (publish, pin), `1139-1276` (batch, epoch advance), `1422-1635`
  (`try_retire`), `1792-1872` (place, exit), `2186-2191` (retire after exit);
  `reclaim.rs:260-352` (traverse, free).
- Reference: Nikolaev and Ravindran, Crystalline (the algorithm kovan follows).
- Hand-written models in this repository, not used to build this one:
  `proofs/tla/firstuse`, `proofs/tla/reclaim`.
- Ledger of past defects: `docs/REGRESSIONS.md` (R1, R2, R16, R17).
