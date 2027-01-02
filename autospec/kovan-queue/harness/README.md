# Trace harness

Records what `kovan-queue`'s own code does in real runs, as traces that `../spec/Trace_array.tla`,
`../spec/Trace_seg.tla` and `../spec/Trace_disruptor.tla` check against the models. The crate of
the repository is not changed: the hooks go into a private copy that `run.sh` makes under
`.work`. The copy is built against the repository's `kovan`, unchanged.

| File | What it is |
|---|---|
| `instrument.py <kovan-queue crate> <copy> [defect]` | Copies the crate and adds the hooks. Every hook is an exact-text replacement that has to match as often as expected, so a change to the code under it fails the script instead of drifting. With a defect name it also plants one of eight defects (negative controls). |
| `autospec.rs` | The recorder, added to the copy: one buffer a thread, intervals from one monotonic clock, pauses at random from a seed. |
| `scenarios/` | The program that runs the scenarios against the copy. |
| `preprocess.py <raw dir> <out.json>` | Joins the threads' files into one trace. Refuses a run that entered code the models leave out. |
| `run.sh [runs]` | All of the above: writes `../traces/<scenario>-<n>.json`, or `../traces/defects/<defect>-<scenario>-<n>.json` with `DEFECT` set. |
| `coverage.py <traces>` | How often each action and each of its outcomes is in the traces: the first half of `trace-coverage.md`. |

The events, the code site of each and what is checked are in `../spec/instrumentation-spec.md`.

## Scenarios

| Scenario | What runs |
|---|---|
| `array_cap1`, `array_cap2`, `array_cap4` | capacities 1, 2 and 4: two pushers and one popper; two and two; one pusher, two poppers and a thread that calls `is_empty` and `is_full` |
| `array_wrap` | capacity 2, the positions start eight before the wrap of `usize` |
| `array_never_full` | capacity 2, one thread pushes and pops in turn, another asks `is_full` and is stopped between its two loads (D-1) |
| `seg_full`, `seg_full_try` | segments of 32 cells, the first one nearly used up, so that the run crosses into the next |
| `seg_small`, `seg_small_try`, `seg_small_ask`, `seg_small_push` | segments of two cells: two pushers and two poppers; `pop` and `try_pop`; `is_empty` and `len` beside them; three pushers |
| `seg_small_wrap` | segments of two cells, the ids start three before their wrap at 2^44 |
| `seg_small_pointer`, `seg_small_link`, `seg_small_write` | segments of two cells, one thread stopped for 150 microseconds at the tail pointer's move, at the link of a segment, at the write of a cell |
| `disruptor_spin`, `disruptor_yield`, `disruptor_block`, `disruptor_size1` | the facade, one producer: each wait strategy, two or three consumers, rings of 4, 2, 2 and 1 slots, then the producer's drop |
| `disruptor_multi`, `disruptor_multi_block` | the raw ring with two producers and two consumers, yielding and blocking (D-9) |
| `disruptor_chain`, `disruptor_chain_block` | the raw ring, a consumer behind another one, yielding and blocking; in the second the one in front takes 150 microseconds for an event (D-5) |
| `disruptor_handler_panic` | the facade, one of two handlers panics at the second of four events (the first half of D-2: its thread ends and nobody is told) |
| `disruptor_claim_panic` | all 65,536 thread IDs are in use, a publish panics after its claim, the caller catches it and publishes again once an ID is free (D-3) |
| `disruptor_late_publish` | a consumer is alerted while another producer has claimed and not published; it runs on until the publish (D-4) |
| `disruptor_give_up` | one producer claims a sequence, never publishes it, and publishes the next one (the remark under D-4) |
| `disruptor_over_answer` | a wait strategy in safe code that answers one sequence too much (D-7) |
| `disruptor_no_gate` | two producers and no consumer, one of them holds its claim until the other has come round to the same slot (D-11) |

## Run

```
./run.sh 3                                   # three traces a scenario
cd ../spec && ./validate.sh ../traces/*.json # each must print PASS
./controls.sh                                # each must print refused
```

`validate.sh` and `controls.sh` need `TLA2TOOLS` and `COMMUNITY` (the two jars of a Specular
checkout, `lib/tla2tools.jar` and `lib/CommunityModules-deps.jar`), and Java or docker.

## Limits

- A trace shows that the runs recorded are behaviours of the models. It says nothing about
  interleavings that did not occur in them; those are what the model checking is for.
- All traces are from one x86-64 machine.
- The hooks and the pauses change the timing of the code. They add no fence to it; the recorder
  makes one at the end of each thread, behind its last operation.
- The segments of two cells, the starts near a wrap and the stopped threads exist only in the
  copy. `seg_full` and `seg_full_try` run with the crate's own segment size.
- A run may miss the path of its finding. In a longer run (12 a scenario) one of the twelve of
  `disruptor_chain_block` broke nothing: the consumer behind never had to sleep. If that happens
  to a first trace, `controls.sh` says NOT REFUSED for its copy without the name: record it again.
- A run that hangs has no end to validate. So no trace shows the second half of D-2 (a publish
  that never returns) or a consumer that never stops (D-3 with many producers; D-4 is recorded
  with a publish that comes late).
- `disruptor_over_answer` and `disruptor_no_gate` run into the data races of D-7 and D-11 on
  purpose. Their events are one `u64`, which this machine reads and writes whole.
