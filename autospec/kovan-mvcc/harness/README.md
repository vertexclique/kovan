# Trace harness

Records what kovan-mvcc's own code does in real runs, as traces that `../spec/Trace.tla` (the
transactions) and `../spec/Trace_lock.tla` (the lock table) check against the model. The crate
in the repository is not changed: the hooks go into a private copy that `run.sh` makes under
`.work`; `kovan` and `kovan-map` are used as they are.

| File | What it is |
|---|---|
| `instrument.py <kovan-mvcc crate> <copy> [defect]` | Copies the crate and adds the hooks. Every hook is an exact-text replacement that has to match as often as it says, so a change to the code under it fails the script instead of drifting. With a defect name it also plants one of ten defects (negative controls). |
| `autospec.rs` | The recorder, added to the copy as `src/autospec.rs`: one buffer a thread, intervals from one monotonic clock, and a short sleep after one event in four, so that short transactions overlap. |
| `scenarios/` | The program that runs the scenarios against the copy (below). |
| `preprocess.py <raw dir> <out.json>` | Joins the threads' files into one trace: random transaction IDs and keys become numbers, clock readings their ranks. Refuses a run that took a path the model leaves out. |
| `run.sh [runs]` | All of the above: writes `../traces/<scenario>-<n>.json`, or `../traces/defects/<defect>-<scenario>-<n>.json` with `DEFECT` set. |
| `coverage.py <results> <trace>...` | Counts which actions of the model the accepted traces reach: the table in `trace-coverage.md`. |

| Scenario | What runs |
|---|---|
| `transfer` | Three threads, RepeatableRead: read two of three keys, write both back. |
| `skew` | Three threads, Serializable: write skew, blind writes, readers of both keys. |
| `levels` | The three levels together, deletes, dropped transactions, a backoff that gives up, in-flight registrations without external apply, one of a transaction that writes nothing. |
| `collect` | Two writers, a reader that keeps its snapshot across collections, a collector of every key. |
| `external` | External apply: two writers that register, commit, apply and mark; three readers that ask for a horizon, one of which waits the full 40 looks and is pinned. |
| `unwind` | An oracle that panics in a begin, a read and a commit of one thread, beside two others. |
| `locks` | `LockTable`: four threads for three transactions, two of them for the same one, until a holder found another transaction's lock in the place of its own (D-6). |
| `queued` | Two threads that take turns: write skew between two Serializable transactions, the second of which commits while the first has the mutex. |
| `late`, `pinned`, `aged` | Threads that take turns, so that each run reaches the interleaving of finding D-3, D-4 or D-8 (`scenarios/src/turns.rs`). |

The events, the code site of each and what is checked are in `../spec/instrumentation-spec.md`.

## Run

```
./run.sh 2                                                        # two traces a scenario
cd ../spec && ./validate.sh ../traces/*.json > ../traces/RESULTS.txt   # each must be PASS
./findings.sh ../traces                                           # the findings' runs break what they should
./controls.sh ../traces                                           # each must be refused
../harness/coverage.py ../traces/RESULTS.txt ../traces/*.json     # what they reach
```

`validate.sh`, `findings.sh` and `controls.sh` need `TLA2TOOLS` and `COMMUNITY` (the two jars of
a Specular checkout, `lib/tla2tools.jar` and `lib/CommunityModules-deps.jar`), and Java or
docker.

## Changing it

- **The code moved.** `instrument.py` stops and names the hook whose text it did not find. Copy the
  new text into that `sub(...)` call; keep the hook around the same one call.
- **A new event.** Add a `sub(...)` with `timed(call, "Name", ...)` for a call or `op("Name", ...)`
  for a step of the thread's own, a line to `Match` in `Trace.tla`, a row to
  `instrumentation-spec.md`, and the action to `ACTIONS` in `coverage.py`. One call, one event:
  an interval that covers two calls of the code would let the model put a step between them.
- **More runs.** `run.sh 20`; `SCENARIOS="skew late"` picks scenarios; `WORK` moves the build
  directory.
- **A new planted defect.** A function in `instrument.py`, its name in `DEFECTS`, and a line with
  the scenario that reaches it in `../spec/controls.sh`.

## Limits

- The resolver of the model has no code in the crate, so nothing of it is recorded.
- The panics come from the oracle's call. Those of a storage of the program's own are
  model-checked and reproduced (`../repro/`), not recorded.
- A trace shows that the runs recorded are behaviours of the model. It says nothing about
  interleavings that did not occur in them; those are what the model checking is for.
