# Trace harness

Records what kovan-map's own code does in real runs, as traces that `../spec/chained/Trace.tla`
and `../spec/hopscotch/Trace.tla` check against their models. The `kovan-map` crate of the
repository is not changed: the hooks go into a private copy that `run.sh` makes under `.work`.
The `kovan` it runs on is the repository's, as it is.

| File | What it is |
|---|---|
| `instrument.py <kovan-map crate> <copy> [defect]` | Copies the crate and adds the hooks. Every hook is an exact-text replacement that has to match once, so a change to the code under it fails the script instead of drifting. With a defect name it also plants one of twelve defects (negative controls). |
| `hooks_chained.py`, `hooks_hopscotch.py` | The replacements and the planted defects of each map. |
| `autospec.rs` | The recorder, added to the copy as `kovan-map/src/autospec.rs`: one buffer a thread, intervals from one monotonic clock. `after` lets a scenario hold a thread right after one of its events. |
| `scenarios/` | The program that runs the scenarios against the copy (`src/scenarios.rs`: what each thread does; `src/maps.rs`: one trait over both maps, which records each call and its answer). |
| `preprocess.py <raw dir> <out.json>` | Joins the threads' files into one trace. Refuses a run that took a path the model leaves out. |
| `run.sh [runs]` | All of the above: writes `../traces/<map>/<scenario>-<n>.json`, or `../traces/defects/<map>/<defect>-<scenario>-<n>.json` with `DEFECT` set. |
| `coverage.py` | Which actions of the models the accepted traces drive: writes the table of `trace-coverage.md`. |

The events, the code site of each and what is checked are in `../spec/instrumentation-spec.md`.

## Scenarios

| Scenario | Maps | What the threads do |
|---|---|---|
| `conditional` | both | three threads race `get_or_insert` of an absent key, then make every kind of write on two keys of one bucket |
| `churn` | both | writes and reads of five keys, four of one bucket |
| `grow`, `shrink` | both | the table is replaced under inserts (or removes) while other keys are written and read |
| `clear` | both | a clear beside writes, reads and a `fold` |
| `iterate`, `iterate_grow` | both | walks by `next` and `fold` beside writes; a walk that stands still while its table is replaced |
| `clone_panic` | both | a clone panics in a resize's copy: the undo |
| `held` | chained | a removed node stays linked behind a held link: lookups and walks step over it |
| `displace`, `displace_two` | hopscotch | inserts into full neighborhoods move entries that others write, read and walk over |
| `iterate_moved` | hopscotch | a walk stands still while an entry behind it moves ahead of it |
| `reserved` | hopscotch | an insert looks for room beside a compute whose closure runs with a slot reserved, and comes back to that slot until the closure is done (D-10) |
| `shrink_fails` | hopscotch | a shrink whose copy does not fit |
| `late_write` | both | calls that have begun in a table go on after a resize has replaced it; chained: each write finds a frozen link, and the resizer loses the freeze of one |
| `late_read` | both | a read stands in a bucket while the entries it has reached are removed, retired or moved |
| `late_grow` | both | an insert asks for the next size after others have doubled the table twice (D-9) |
| `late_move` | hopscotch | the entry to move is written, and the slot to move it to is taken, between two steps of the move |
| `late_clear` | hopscotch | a lookup and a walk while a clear stands after the second home (D-13) |

The `late_*` scenarios hold a thread between two steps of the code (`after`), so that an order comes
up in every run that is rare otherwise. They are recorded once, the others `runs` times.

A run counts only if the case it is there for happened. `run.sh` takes it again with another seed,
at most 20 times, when an event or an outcome the scenario exists for is missing (a published table,
a step of another thread during a resize, a move, a panic, a write that lost its link to a resize:
`needs` in the script), when fewer than ten pairs of neighbouring events of two threads overlap (not
asked of `late_*` and `iterate_moved`), or, with `DEFECT`, when the planted line did not run. After 20
it fails.

## Run

```
./run.sh 2                                                # two traces a scenario, one of each late_*
cd ../spec
./validate.sh chained ../traces/chained/*.json            # each must print PASS
./validate.sh hopscotch ../traces/hopscotch/*.json
./controls.sh chained; ./controls.sh hopscotch            # each line must say refused
python3 ../harness/coverage.py                            # after ../traces/RESULTS.txt is written
```

`validate.sh` and `controls.sh` need `TLA2TOOLS` and `COMMUNITY` (the two jars of a Specular
checkout, `lib/tla2tools.jar` and `lib/CommunityModules-deps.jar`), and Java or docker.

## Limits

- Hooks cover every load, store and read-modify-write the models have an action for. `len`, `capacity`,
  `keys`, `values`, `extend`, `force_remove`, the drop of a map and `into_iter` have none.
- A trace shows that the runs recorded are behaviours of the model. It says nothing about
  interleavings that did not occur in them; those are what the model checking is for.
- Every reading of the clock is a full fence, so a recorded run shows no effect of a weak memory order
  (D-11 is checked under Miri instead, `../repro/gated/`), and the hooks change which interleavings
  come up.
- Keys and values are numbers, and a key is its own hash.
