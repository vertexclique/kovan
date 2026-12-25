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

## Retained bytes

```sh
tools/perf-ab/retained.sh 0.2.6 <tree of the earlier kovan>
tools/perf-ab/retained.sh head  <tree of the later kovan>
```

`retained.sh` builds as `run.sh` does and runs `src/bin/retained.rs`: on each structure one
thread produces and another consumes, the producer never more than 64 values ahead, under an
allocator that counts, each workload in a process of its own. `map-hopscotch-level` keeps the
producer within 32, so that the map never changes its table. It writes
`results/<label>-retained.csv`: the highest count of allocated bytes over the count before the
structure was made, and the rate, each the highest of five runs. What is counted beyond the
structure and its 64 values is what the reclamation had retired and not yet freed. The peak
depends on how the two threads fall against each other, so compare several runs of each tree,
not one number of each; the rate means something only on a quiet machine.

On a machine with other work, count instead: `COUNT_ROUNDS=3 tools/perf-ab/retained.sh <label>
<tree>` also runs each workload under `perf stat` and writes
`results/<label>-retained-counts.csv`, the user-mode instructions and cycles of each round.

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

`results/0.2.6-retained.csv`, `results/pr53-retained.csv` and `results/pr54-retained.csv` are
one run each of twelve taken in turn on a second machine (AMD EPYC 7R13, 16 threads, Linux 6.18,
rustc 1.99.1, the two threads on two processors of their own, another job running beside them).
Peak bytes over the twelve runs:

| workload | 0.2.6 | #53 | #54 |
|---|---:|---:|---:|
| `seg-queue` | 201,648 | 201,648 | 201,648 |
| `channel-unbounded` | 57,744 to 60,624 | 56,784 to 60,504 | 57,864 to 60,864 |
| `channel-bounded` | 56,008 to 61,048 | 58,528 to 61,168 | 58,648 to 61,168 |
| `map-chained` | 4,255,712 to 4,256,224 | 4,255,968 to 4,256,224 | 4,255,968 to 4,256,224 |
| `map-hopscotch` | 571,472 to 573,904 | 570,192 to 573,520 | 570,064 to 572,880 |
| `map-hopscotch-level` | 58,752 to 59,136 | 58,752 to 59,136 | 58,752 to 59,136 |
| `atom` | 52,640 to 58,256 | 52,744 to 56,696 | 52,952 to 58,048 |
| `stm` | 52,960 to 53,480 | 52,960 to 53,480 | 53,080 to 53,912 |
| `mvcc` | 2,684,486 to 2,686,744 | 2,684,486 to 2,687,800 | 2,684,486 to 2,686,880 |

No tree holds more than another beyond what one tree's own runs differ by. A workload's count
starts in a new process, so it includes what kovan allocates at its first use.

The rates on that machine do not separate the trees: the medians of #54 against 0.2.6 are
between -2.4 and +4.1 percent for the channels, the maps, `atom` and mvcc, and for `seg-queue`
and `stm` the sign changes from one set of twelve runs to the next (-7.5, +6.7 and +2.8 for the
first, -4.7, +1.1 and +3.9 for the second).

`results/0.2.6-retained-counts.csv`, `results/pr53-retained-counts.csv` and
`results/pr54-retained-counts.csv` are the counts of the same workloads (`COUNT_ROUNDS=3`, the
trees in turn, on the AMD Ryzen 7 5800H of the counts above while it ran other work at a load
of 20 to 40). User-mode instructions in millions, lowest and highest of the three rounds; the waiting of
one thread for the other is counted with the work:

| workload | 0.2.6 | #53 | #54 | lowest of #54 against lowest of 0.2.6 |
|---|---:|---:|---:|---:|
| `seg-queue` | 1,604 to 1,610 | 1,605 to 1,610 | 1,606 to 1,612 | +0.2% |
| `channel-unbounded` | 3,553 to 3,556 | 3,547 to 3,555 | 3,382 to 3,393 | -4.8% |
| `channel-bounded` | 3,938 to 3,950 | 3,935 to 3,949 | 3,905 to 3,942 | -0.8% |
| `map-chained` | 3,447 to 3,499 | 3,439 to 3,449 | 3,400 to 3,427 | -1.4% |
| `map-hopscotch` | 7,064 to 7,449 | 6,390 to 7,445 | 6,204 to 7,363 | -12.2% |
| `map-hopscotch-level` | 3,878 to 3,910 | 3,875 to 3,905 | 3,883 to 3,893 | +0.1% |
| `atom` | 2,531 to 2,536 | 2,523 to 2,533 | 2,533 to 2,539 | +0.1% |
| `stm` | 9,377 to 9,444 | 9,402 to 9,441 | 8,915 to 8,929 | -4.9% |
| `mvcc` | 2,207 to 2,217 | 2,205 to 2,218 | 2,157 to 2,166 | -2.3% |

`map-hopscotch` moves by a sixth within one tree, with how often its table is grown and cut
back as the two threads fall; `map-hopscotch-level` is the same work without that. Where #54
is above 0.2.6 (`map-hopscotch-level`, `atom`, `seg-queue`) the two ranges overlap. In cycles
the range of #54 lies below that of 0.2.6 for `channel-unbounded`, `map-hopscotch-level`, `stm`
and `mvcc`, and the two overlap for the other five, whose rounds differ by 3 to 19 percent
within one tree.
