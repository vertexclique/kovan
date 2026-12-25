# perf-ab

Is a later tree of kovan worse than an earlier one in instructions, page faults or TLB
misses? A fixed amount of work per workload, counted with `perf stat`, the two trees compared.

## Run it

```sh
tools/perf-ab/run.sh 0.2.6 <tree of the earlier kovan>
tools/perf-ab/run.sh head  <tree of the later kovan>
tools/perf-ab/compare.py tools/perf-ab/results/0.2.6.csv tools/perf-ab/results/head.csv
```

`run.sh` copies this directory into `<tree>/tools/perf-ab` and builds it there, so one source
measures every tree; it uses only API that kovan 0.2.6 has. It needs `perf`, a machine whose
CPU counters `perf` can read, `setarch`, `taskset` and `python3`. `CPU`, `RUNS`, `ROUNDS`
and `PERF` change the pinned CPU, the runs of a batch, the batches of a workload and the
`perf` binary.

The workloads are in `src/main.rs`. `none` (the process alone) is taken from each of the
others; `threads` has `idle-threads` (the same threads, doing nothing) taken instead.
`disruptor-publish` is 1,000,000 publishes into a disruptor with no handler, and
`disruptor-publish-multi` the same with the many-producer sequencer, on one thread.

## The numbers

- `instructions`, `cycles` and the `*-misses` events are user space only (`:u`), on one CPU of
  one machine. Page faults are the process's. Compare two files from the same machine and
  compiler, never across machines.
- Address space randomization is off while measuring, so the layout, and with it the page
  faults, does not move between runs. A user's process runs with it on.
- Each row is the median of `ROUNDS` batches, and its spread is the range between them.
  `compare.py` marks a counter WORSE when it rose by more than the larger spread plus
  0.5 percent. The table prints that tolerance: a rise below it was not resolved, which is not
  the same as no rise.
- Instruction and page fault counts repeat between runs. Cycles, TLB, instruction cache and
  branch misses do not repeat exactly; where a net count is small (tens), its percent means
  little.
- A counter the machine does not have, or that was multiplexed, is `not measured`, never 0.

## Results here

`results/0.2.6.csv` (kovan 0.2.6), `results/pr53.csv` (pull request #53) and `results/pr54.csv`
(pull request #54 with its channel fixes) were taken one after another on 2026-12-25 on an AMD
Ryzen 7 5800H, Linux 7.3.8, rustc 1.100.0, with other jobs running on the machine (load average
about 30 on 16 threads). That CPU does not count `dTLB-store-misses`.

Against 0.2.6, `pr54.csv` has fewer instructions in every workload (the channels 3 percent, the
disruptor 4, stm 6, mvcc 2, the first pin 67) and as many page faults or fewer. Against #53 no
workload has more page faults; three have more instructions, by less than a tenth of a percent
(the first pin 5,815 against 5,811, `atom-load` 671 more of 62,006,574, the idle threads 19 more).
At that load the cycle, TLB, cache and branch counts did not repeat: `compare.py` marks one
of them, the instruction cache misses of `mvcc` against 0.2.6 (176,660 to 272,112), while the
same run counts 257,999 for #53 and a run of the day before counted 162,154 for this tree. Those
counters are not resolved here; they need a quiet machine.
