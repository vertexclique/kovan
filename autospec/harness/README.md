# Trace harness

Records what kovan's own code does in real runs, as traces that `../spec/Trace.tla` checks
against the model. The `kovan` crate of the repository is not changed: the hooks go into a
private copy that `run.sh` makes under `.work`.

| File | What it is |
|---|---|
| `instrument.py <kovan crate> <copy> [defect]` | Copies the crate and adds the hooks. Every hook is an exact-text replacement that has to match once, so a change to the code under it fails the script instead of drifting. With a defect name it also plants one of three defects (negative controls). |
| `autospec.rs` | The recorder, added to the copy as `kovan/src/autospec.rs`: one buffer a thread, intervals from one monotonic clock. |
| `scenarios/` | The program that runs the scenarios against the copy: `first_use` (three threads race the first use), `id_reuse` (a wave of threads exits while another claims), `second_page` (131 threads, the second page is built under a race), `late_section` (sections started after kovan's exit). |
| `preprocess.py <raw dir> <out.json>` | Joins the threads' files into one trace. Refuses a run that entered code the model leaves out. |
| `run.sh [runs]` | All of the above: writes `../traces/<scenario>-<n>.json`, or `../traces/defects/<defect>-<scenario>-<n>.json` with `DEFECT` set. |

The events, the code site of each and what is checked are in
`../spec/instrumentation-spec.md`.

## Run

```
./run.sh 3                                   # three traces a scenario
cd ../spec && ./validate.sh ../traces/*.json # each must print PASS
./controls.sh ../traces/first_use-1.json     # each must print refused
```

`validate.sh` and `controls.sh` need `TLA2TOOLS` and `COMMUNITY` (the two jars of a
Specular checkout, `lib/tla2tools.jar` and `lib/CommunityModules-deps.jar`), and Java or
docker.

## Limits

- Hooks cover the first use, thread IDs, pages, pin, the protected load, the drop of a
  guard and the exit. Retirement and reclamation have no hooks: that part of the model is
  model-checked only.
- A trace shows that the runs recorded are behaviours of the model. It says nothing about
  interleavings that did not occur in them; those are what the model checking is for.
