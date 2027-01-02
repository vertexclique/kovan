# Trace harness

Records what kovan-channel's own code does in real runs, as traces that `../spec/Trace.tla`
and `../spec/ClockTrace.tla` check against the models. The crate of the repository is not
changed: the hooks go into a private copy that `run.sh` makes under `.work`.

| File | What it is |
|---|---|
| `instrument.py <kovan-channel crate> <copy> [defect]` | Copies the crate and adds the hooks. Every hook is an exact-text replacement that has to match a stated number of times, so a change to the code under it fails the script instead of drifting. With a defect name it also plants one of nine defects (negative controls); `instrument.py --defects` lists them, each with the scenario that shows it. |
| `autospec.rs` | The recorder, added to the copy as `src/autospec.rs`: one buffer a thread, intervals from one monotonic clock, and gates that stop a thread after a chosen operation. |
| `scenarios/` | The program that runs one scenario against the copy: `src/free.rs` (18 scenarios whose threads run as they like), `src/gated.rs` (20 that a gate puts into a narrow window), `src/timed.rs` (16 on the clocks of `after` and `tick`), `src/party.rs` (the threads, their operations, their wakers). |
| `preprocess.py <raw dir> <out.json>` | Joins the threads' files into one trace. |
| `run.sh [runs]` | All of the above: writes `../traces/<scenario>-<n>.json`, or `../traces/defects/<defect>-<scenario>-<n>.json` with `DEFECT` set. `SCENARIOS` names some of the scenarios. |
| `coverage.py <validation logs> <traces>` | Counts which steps of the models the accepted traces took: writes `trace-coverage.md`. |

The events, the code site of each and what is checked are in
`../spec/instrumentation-spec.md`.

## Run

```
./run.sh 3                                          # three traces a scenario
cd ../spec && ./validate.sh ../traces/*.json        # each must print PASS
./controls.sh                                       # each must print refused
../harness/coverage.py out ../traces                # the coverage of what validated
```

`validate.sh` and `controls.sh` need `TLA2TOOLS` and `COMMUNITY` (the two jars of a
Specular checkout, `lib/tla2tools.jar` and `lib/CommunityModules-deps.jar`), and Java or
docker.

## Limits

- The channel's own code has the hooks, kovan's has none: pins, retirement and reclamation are
  not in the traces.
- The scenarios are small: one to eleven threads, a few operations each, 11 to 422 events.
- Free scenarios show the interleavings that happened. The gated ones force the windows named
  in `scenarios/src/gated.rs`; other windows are what the model checking is for.
- All runs were made on one x86-64 machine. Its memory order hides most missing orderings, so
  no trace shows the need for one.
- A `select!` that waits with no due time (CH-11) is not recorded; the model checking and the
  reproduction reach it.
