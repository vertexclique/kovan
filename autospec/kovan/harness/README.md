# Trace harness

Records what kovan's own code does in real runs, as traces that `../spec/Trace.tla` checks
against the model. The `kovan` crate of the repository is not changed: the hooks go into a
private copy that `run.sh` makes under `.work`.

| File | What it is |
|---|---|
| `instrument.py <kovan crate> <copy> [defect]` | Copies the crate and adds the hooks. Every hook is an exact-text replacement that has to match once, so a change to the code under it fails the script instead of drifting. With a defect name it also plants one of nine defects (negative controls). With `PAGES=1` the copy's table has one page: 128 thread IDs. |
| `autospec.rs` | The recorder, added to the copy as `kovan/src/autospec.rs`: one buffer a thread, intervals from one monotonic clock. |
| `scenarios/` | The program that runs the scenarios below against the copy. |
| `preprocess.py <raw dir> <out.json>` | Joins the threads' files into one trace. Refuses a run that entered code the model leaves out. |
| `run.sh [runs]` | All of the above, and compresses the trace: writes `../traces/<scenario>-<n>.json.gz`, or `../traces/defects/<defect>-<scenario>-<n>.json.gz` with `DEFECT` set. `SCENARIOS` names the scenarios to run (all of them by default). |

The events, the code site of each and what is checked are in
`../spec/instrumentation-spec.md`.

| Scenario | What runs |
|---|---|
| `first_use` | Three threads race the first use of the process. |
| `id_reuse` | A wave of threads exits, each releasing its ID, while another wave claims. |
| `second_page` | 131 threads: the second page is built under a race. |
| `late_section` | Two threads run a section after kovan's exit, beside a plain one. |
| `replace` | A thread replaces the shared value twice, retires what it replaced and values of its own until a batch is full, flushes and exits; two readers load meanwhile. |
| `kept_guard` | A guard is kept past its thread's exit and loads there, a pin beside it outlives it, and the last drop ends the exit; another thread replaces, retires and flushes meanwhile. |
| `kept_by_destructor` | The exit frees a value whose destructor pins and keeps the guard, which a later destructor loads through and drops. |
| `owed_exit` | A section after the exit: a flush in it frees a value whose destructor drops the section's guard, the thread's last, and the exit this owes runs at the end of the flush. The thread retires once more after it. |
| `no_id` | Every ID is in use. A thread pins (the panic is caught), retires what a guard of another thread holds and a value of its own, flushes, retires again and exits. Then two threads with no ID pin until two of the threads that hold the IDs exit. |
| `id_in_exit` | Every ID is in use. The exit of a thread with no ID frees a value whose destructor pins once another thread has given its ID back; a later destructor retires. |

The last two run against a copy with one page, so that a trace holds about 130 threads and
not 65,539.
With all 65,536 IDs in use the same steps are `kovan/tests/id_exhaustion.rs`, which records
nothing.

## Run

```
./run.sh 3                                      # three traces a scenario
cd ../spec && ./validate.sh ../traces/*.json.gz # each must print PASS
./controls.sh ../traces/first_use-1.json.gz ../traces/kept_guard-1.json.gz # each must print refused
```

The traces are kept compressed, with `gzip -n`: no name and no time in the file, so the same
trace gives the same bytes. The 33 of `../traces` and the 18 of `../traces/defects` are
0.7 MB compressed and 5.8 MB unpacked. `validate.sh` unpacks what it is given into a
temporary directory; `gzip -dc <file>` prints one.

`validate.sh` and `controls.sh` need `TLA2TOOLS` and `COMMUNITY` (the two jars of a
Specular checkout, `lib/tla2tools.jar` and `lib/CommunityModules-deps.jar`), and Java or
docker.

## Limits

- Three steps need another thread inside a window of a few instructions, and most runs have
  none of them: `InsertRollback`, `InsertUndo` and `UpdReadEpoch`. Three traces were picked
  for them out of 640 further runs of `replace` and 40 of `owed_exit`, and keep the number
  they had there: `replace-175`, `replace-419` and `owed_exit-35`. `validate.sh` names the
  steps that none of the traces it is given has (`../traces/RESULTS.txt`).
- A trace shows that the runs recorded are behaviours of the model. It says nothing about
  interleavings that did not occur in them; those are what the model checking is for.
