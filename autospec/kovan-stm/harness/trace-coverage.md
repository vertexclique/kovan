Real coverage: 19/19 (100.0%); 13/19 without event-only actions

Written by `coverage.py` from 19 traces with 26991 events, 7273 of them in an interval that
overlaps one of another thread's. All of them are accepted from the first event to the last:
those of `../traces/` by `../spec/Trace.cfg`, with every invariant, those of
`../traces/findings/` by `../spec/Trace_finding.cfg` (`../traces/RESULTS.txt`).

What an atomic operation leaves behind is fixed by the operation (a swap, a `fetch_add`), so
an event has what the operation found or returned, and what it stored. The next operation on
the same word reads it back, and the validation compares that.

## Actions

| Action | Status | Driven and observed by | Events | Scenarios |
|---|---|---|---|---|
| Begin | covered | `Transaction::new` loads the clock; the value it got | 2376 | blocked, ends, engines, inner, overlap, panics, skew, transfer, undone |
| LoadWord | covered | `load`, first look; the word it got | 3275 | ends, engines, inner, overlap, skew, transfer, undone |
| LoadPtr | covered | `load`; the number of the node it got | 2771 | ends, engines, inner, overlap, skew, transfer, undone |
| LoadAgain | covered | `load`, second look; the word it got | 2771 | ends, engines, inner, overlap, skew, transfer, undone |
| EndOk | covered | entry of `commit`, or its read-only return; the keys of the write set | 1598 | blocked, ends, engines, inner, overlap, panics, skew, transfer, undone |
| EndFail | event only | the closure returned `Err` or unwound; recorded by the closure | 773 | ends, engines, inner, overlap, skew, transfer |
| Nest | event only | the closure calls `try_atomically`; recorded by the closure | 31 | inner, undone |
| LockLoad | covered | `commit`, before a lock; the word it got | 2028 | blocked, ends, engines, inner, overlap, panics, skew, transfer, undone |
| LockCas | covered | `commit`, the compare-exchange; the word it found, whether it won | 1646 | blocked, ends, engines, inner, overlap, panics, skew, transfer, undone |
| AbortUnlock | covered | `unlock`; the word the `fetch_and` found | 250 | ends, inner, overlap, skew, transfer, undone |
| ClockBump | covered | `commit`; the value the `fetch_add` found | 847 | blocked, ends, engines, inner, overlap, panics, skew, transfer, undone |
| Validate | covered | `commit`, one read entry; the word it got | 261 | ends, skew |
| Swap | covered | `Write::commit`; the node that came out, the node that went in | 1278 | blocked, ends, engines, inner, overlap, panics, skew, transfer, undone |
| Retire | covered | `Write::commit`, right before the call; the node handed over | 1278 | blocked, ends, engines, inner, overlap, panics, skew, transfer, undone |
| Destructor | event only | a destructor that kovan runs inside that call starts a transaction; recorded by the destructor | 19 | blocked, inner |
| RetirePanics | event only | a destructor that kovan runs inside that call panics, kovan without `std`; recorded by the destructor | 1 | panics |
| Unlock | covered | `Write::commit`; the version stored | 1276 | blocked, ends, engines, inner, overlap, panics, skew, transfer, undone |
| CommitEnd | event only | `commit` after its hooks; that the commit hook ran, once | 772 | blocked, ends, engines, inner, overlap, panics, skew, transfer, undone |
| AbortEnd | event only | `Drop for Transaction` after its hooks; that the rollback hook ran, once | 1370 | blocked, ends, engines, inner, overlap, panics, skew, transfer, undone |

An event-only action writes nothing that another thread can read, and nothing the code
keeps: only where its thread is.

## Unobservable Fields

| Field | Why it has no code counterpart |
|---|---|
| `owner`, `gone`, `hist`, `odd`, and `bf` of an attempt | history, for the invariants |
| `made`, `inner`, `over` | the bounds of a configuration; without limit in a trace |
| `chain` | the order of the installs of a variable. Its last element is the node installed, which `LoadPtr` and `Swap` read |
| `olds`, `todo` of an attempt | which steps are left; the order of the events checks it |

## Bug-Relevant Paths

The scenarios are those of `../modeling-brief.md`, the STM numbers its defect ledger. STM-5 (a
commit hook that panics) is a question of code reading, not of the model; its test is in
`../repro`.

| Scenario or ledger row | Path | Times | Traces that reach it |
|---|---|---|---|
| 1 | a first look finds the variable locked | 468 | ends, inner, overlap, skew, transfer |
| 1 | a first look finds a version above the read version | 36 | ends, engines, overlap, skew, transfer |
| 1 | a second look finds the variable locked | 217 | ends, inner, overlap, skew, transfer |
| 1 | a second look finds another version | 11 | ends, inner, overlap, skew, transfer |
| 1 | a repeated load is answered | 205 | ends, skew |
| 1 | a closure goes on after a refused load | 31 | ends |
| 2 | a commit meets a held lock, holding none | 350 | blocked, ends, inner, overlap, panics, transfer |
| 2 | a commit meets a held lock and gives back its own | 150 | ends, overlap, transfer |
| 2 | a compare-exchange fails, the word is looked at again | 2 | overlap, transfer |
| 2 | the version locked is newer than the one read | 23 | inner, transfer, undone |
| 2 | a validation finds a lock | 51 | ends, skew |
| 2 | a validation finds a newer version | 22 | ends, skew |
| 2 | a validation passes | 188 | ends, skew |
| 3 | a destructor's transaction inside a commit commits | 18 | inner |
| 3, STM-1 | a destructor's transaction meets a lock of the commit it runs in | 5 | blocked |
| 3, STM-2 | a destructor's panic leaves a commit | 1 | panics |
| 4 | a closure's transaction and the one around it both commit | 18 | inner |
| 4, STM-4 | a transaction is undone by one its closure ran | 5 | undone |
| 5, STM-3 | a transaction meets a version of another engine | 5 | engines |
| 6 | a closure ends with `Err` or a panic of its own | 72 | ends |
| 6 | a read-only transaction commits | 228 | ends, inner, overlap, skew |
