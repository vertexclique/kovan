# Trace harness

Records what kovan-stm's own code does in real runs, as traces that `../spec/Trace.tla` checks
against the model. The `kovan-stm` crate of the repository is not changed: the hooks go into a
private copy that `run.sh` makes under `.work`, built against the repository's `kovan`.

| File | What it is |
|---|---|
| `instrument.py <kovan-stm crate> <copy> [defect]` | Copies the crate and adds the hooks. Every hook is an exact-text replacement that has to match once, so a change to the code under it fails the script instead of drifting. With a defect name it also plants one of seven defects (negative controls). |
| `autospec.rs` | The recorder, added to the copy as `src/autospec.rs`: one buffer a thread, intervals from one monotonic clock. |
| `scenarios/src/main.rs` | The program that runs the scenarios against the copy: `transfer` (three threads move amounts between three variables), `skew` (two threads read two variables and store one each, a third reads both twice), `overlap` (write sets that overlap pairwise, stored without a read, and a reader), `ends` (every way a closure can end), `inner` (transactions in closures and in destructors, on variables the outer ones do not touch). Each also checks its own result. |
| `scenarios/src/findings.rs` | Four runs that take the path of a finding, on the code as it is: `blocked` (STM-1), `panics` (STM-2, kovan without `std`), `engines` (STM-3), `undone` (STM-4). |
| `preprocess.py <raw dir> <out.json>` | Joins the threads' files into one trace. |
| `run.sh [runs]` | All of the above: writes `../traces/<scenario>-<n>.json`; `../traces/defects/<defect>-<scenario>-<n>.json` with `DEFECT` set; `../traces/findings/<scenario>-<n>.json` with `FINDINGS=1`. |
| `coverage.py <trace.json> ...` | Counts what the traces reach; writes `trace-coverage.md`. |

The events, the code site of each and what is checked are in
`../spec/instrumentation-spec.md`.

## Run

```
./run.sh 3                                    # three traces a scenario
FINDINGS=1 ./run.sh 1                         # the runs of the findings
FINDINGS=1 STD_FREE=1 ./run.sh 1              # the one that needs kovan without std
python3 coverage.py ../traces/*.json ../traces/findings/*.json > trace-coverage.md
cd ../spec && ./validate.sh ../traces/*.json  # each must print PASS
./findings.sh                                 # each must print as-expected
./controls.sh ../traces/skew-1.json           # each must print refused
```

The three scripts of `../spec` need `TLA2TOOLS` and `COMMUNITY` (the two jars of a Specular
checkout, `lib/tla2tools.jar` and `lib/CommunityModules-deps.jar`), and Java or docker.

## Change a hook

- **A hook no longer matches.** `instrument.py` stops and names the event and the text it
  looked for. Put the new text of the code in the `sub(...)` call of that event, and look at
  the line numbers in `../spec/instrumentation-spec.md`.
- **A new field.** Add it to the format string of the event's `emit(...)` or `op(...)` in
  `instrument.py`. A number that means something only within its run (an address, a node, a
  version) also needs its row in `preprocess.py`. Then compare it in `Match` of `Trace.tla`: a
  field that is recorded and not compared checks nothing.
- **A new event.** `sub(file, event, old text, new text)`, with `T0` before the operation, `T1`
  right after it and `emit(...)` last; `op(...)` for something that is not one operation on
  shared memory. Then one more case in `Match`, one more row in `coverage.py`, and a change in
  `tamper.py` that the validation has to refuse.
- **What a field was before or after the operation** is decided by where the text between `T0`
  and `T1` reads it: nothing but the operation itself belongs there.

## Limits

- A trace shows that the runs recorded are behaviours of the model. It says nothing about
  interleavings that did not occur in them; those are what the model checking is for.
- The runs are on x86-64, with a fence around every operation. Memory orderings are not
  checked by them.
- What a load clones, and when kovan frees a node, is not recorded: nodes are followed by
  their number. The scenarios check the values they read.
