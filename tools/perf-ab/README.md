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
`disruptor-pass` is 1,000,000 events through a ring of the raw types on one thread: each is
claimed, published, asked for through a consumer's barrier, and the consumer's sequence, which
gates the ring, is stored. The event is there when the barrier is asked, so it is what an event
costs a producer and a consumer with no wait in it. `-yield` and `-block` are the same with the
yielding and the blocking strategy, `-own` with a wait strategy written in the tool, which a
barrier checks, and `-multi` and `-multi-block` with the many-producer sequencer.
A map's workload is 100,000 inserts, 1,000,000 gets and 100,000 removes; `-fill` is the
inserts alone, `-small` a map of 1,000 keys made, filled and dropped 1,000 times, and
`-small-get` 1,000,000 gets on one such map. `mvcc` is 10,000 transactions that each write
one key and commit; `mvcc-read` is those and then 1,000,000 reads of the key's newest version
by one transaction, so its count less that of `mvcc` is the reads'. `mvcc-committed` is
1,000,000 calls of the storage's own `read_committed` on a key with one version.
`mvcc-serializable` is
10,000 Serializable transactions that each read one key and write another, so every commit
validates a key: its count less that of `mvcc` is the read's and the validation's.
`mvcc-fill` puts 1,000 committed versions under each of 100 keys by the storage's own calls,
and `mvcc-collect` then collects every key's versions but its newest: its count less that of
`mvcc-fill` is the collection's. `mvcc-keys` puts the same 100,000 versions one under a key.
`mvcc-watermark` is a million calls of `gc_watermark` beside four open transactions, and
`mvcc-watermark-flight` the same with a writer registered in flight; `mvcc-horizon` is a
million calls of the database's `safe_read_ts` with no writer in flight, and
`mvcc-horizon-held` of the transaction's own, which holds its answer.
The keys of `mvcc`, `mvcc-read` and `mvcc-serializable` lie at the start of a page (`KEYS` in
`src/main.rs`): libc compares two short keys by one path when either lies in the last 32 bytes
of a page and by another when neither does, 9 instructions and about 6 cycles apart, and where
a string literal lies is the linker's choice, so two trees whose reads ran the same code
counted differently for that alone.
`WORKLOADS="none map-chained-fill"` runs a part of the list.

## The trees in turn

```sh
tools/perf-ab/in-turn.sh 0.2.6=<tree of the earlier kovan> head=<tree of the later kovan>
```

`run.sh` measures one tree after the other, so on a machine with other work its cycles say more
about the minute than about the tree. `in-turn.sh` builds as `run.sh` does, runs each workload
in every tree in turn, `RUNS` times, and writes the lowest count of each tree to
`results/cycles.csv`: the user-mode cycles and instructions of the whole process, and the
events named in `EXTRA`. The lowest of several runs is the one the other work disturbed least;
a count has settled when more runs give it again. With `WALL=1` it counts nothing and needs no
`perf`: it writes `results/wall.csv`, the nanoseconds of each process from its start to its
end, for a quiet machine without counters.

Take the cycles with every count. A change can run fewer instructions in more cycles, and the
instruction count does not show it: a structure copied sixteen bytes at a time over the eight
byte writes that just filled it waits for those writes to leave the store buffer (AMD Zen counts
that as `ls_bad_status2.stli_other`, an event for `EXTRA`), and a loop that takes two jumps a
turn where it took one runs longer.

## One workload at several places

```sh
BASE=mvcc UNITS=1000000 tools/perf-ab/placements.sh mvcc-read before=<tree> after=<tree>
```

The cycles of a short loop over one key move with where its data lies by more than two trees
that run the same instructions differ, so a count taken at one place says which tree drew the
better place. `placements.sh` runs one workload in every tree in turn with the heap begun 0 to
2,088 bytes later and the stack 0 to 48 bytes lower, 24 places, `RUNS` times each, keeps the
lowest count of a place, and prints each tree's least, median and greatest cycles over the
places and its instructions. `BASE` names a workload whose counts at the same place are taken
off first, and `UNITS` divides what is left. It does not move the code: a build of a tree has
one place for that, and two builds of one source can differ by more than the 24 places do
(see "The commit of `kovan-mvcc`").

```sh
tools/perf-ab/layouts.sh mvcc,mvcc-read before=<tree> after=<tree>
```

`layouts.sh` moves the code. It builds each tree's tool once for every length of `PADS`
(twelve by default), with that many bytes ahead of the program's functions, and runs the
workloads in every binary, the trees in turn, `RUNS` rounds, keeping of a binary the run
with the fewest of the first event of `EVENTS` (the data TLB misses by default). It prints
each tree's least, median and greatest count of every event over the builds, and at how
many placements the builds are: a pad moves every function by its length, rounded up to 16
bytes.

Its first form put the pad into the read-only data, as a static. That moves the code and
the statics by whole pages only (a page-aligned table of the tool lies behind the pad, and
the linker keeps each section's place in its page), so pads within one page gave one
placement, built twice. The results below that name the first form are of that kind: the
build of a tree with no pad took 2,467 page walks in a workload where its 35 builds with
one, at three placements, took 1,657 to 1,779 (see "The read of `kovan-mvcc`").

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

`mvcc-collected` and `mvcc-collected-large` are the store of `kovan-mvcc` under eight writers
with a key each, eight readers and one collector, with values of 100 bytes and of one
mebibyte. A writer is never more than 64 commits (4, for the mebibyte) ahead of what the
collector has removed from its key, so what is counted beyond those versions and the values
the sixteen transactions hold is what the collections removed and the store had not yet
freed. `retained mvcc-collected mvcc-collected-large` runs the two alone.

On a machine with other work, count instead: `COUNT_ROUNDS=3 tools/perf-ab/retained.sh <label>
<tree>` also runs each workload under `perf stat` and writes
`results/<label>-retained-counts.csv`, the user-mode instructions and cycles of each round.

## One operation of the hopscotch map

```sh
tools/perf-ab/hopscotch-ops.sh 0.2.6 <tree of the earlier kovan>
tools/perf-ab/hopscotch-ops.sh head  <tree of the later kovan>
```

`hopscotch-ops.sh` builds the tree's own bench (`kovan-map/benches/hopscotch_ops.rs`) and runs
each of its one-thread workloads in the bench's probe mode, where `perf stat` counts only while
the measured operations run. It writes `results/<label>-hopscotch-ops.csv`: the user-mode
instructions, branches, branch misses and cycles of one operation, and its nanoseconds, each the
lowest of `RUNS` runs. With `BIN` it counts a bench binary built before.

A count with `u64` keys and the fixed hasher (`u64-fold`) repeats to a hundredth of an
instruction. One with the hasher seeded at random (`rapid`) moves by a few tenths. One with
`String` keys moves by up to six instructions with the addresses the process's strings get,
which change with the length of the binary's path: give the binaries compared paths of one
length (`BIN`).

## The numbers

- `instructions`, `cycles` and the `*-misses` events are user space only (`:u`), on one CPU of
  one machine. Page faults are the process's. Compare two files from the same machine and
  compiler, never across machines.
- Address space randomization is off while measuring, so the layout, and with it the page
  faults, does not move between runs. A user's process runs with it on.
- Every tree's binary is copied to one path (`$TMPDIR/kovan-perf-ab/perf-ab`) and run from
  there with an empty environment. The same binary started from a path of another length runs
  another number of instructions: `atom-store` and `stm` by 0.4 percent between a path of 16
  characters and one of 35, `queue-seg` and `pin-loop` by nothing. Compare two files taken
  with one `TMPDIR`.
- The tool is built with the tree, as one program, so a change to the tool's own source moves
  a workload it did not touch: when the map workloads were added, `queue-seg` of 0.2.6 went
  from 266.33 to 265.45 million instructions and that of the branch from 266.31 to 266.47,
  the queue's source the same in each. Compare trees only by files taken with one source of
  the tool, and read a difference under half a percent as not resolved.
- The cycles of a workload also move with where a build puts its loop.
  `map-hopscotch-small-get` took 31.4, 31.5, 31.5 and 32.5 million cycles in four builds of one
  tree whose only difference is the source of kovan-stm, which that workload does not run:
  the loop of the last is that of the third instruction for instruction, 144 bytes further on.
  Read a few percent in the cycles of one workload as not resolved, unless another binary
  shows it too (`hopscotch-ops.sh` counts the cycles of one operation in the map's own bench).
- The page faults of two trees can differ by one in the binary's own image, by where its
  sections fall on pages. What kovan allocates is on the heap: `perf record -e page-faults -d`
  gives the address of each fault.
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
(pull request #54) were taken one after another on 2026-12-28 on an AMD Ryzen 7 5800H, Linux
7.3.8, rustc 1.100.0, with other jobs running on the machine (load average 7 to 13 on 16
threads). That CPU does not count `dTLB-store-misses`.

With the process's start taken out, `pr54.csv` has fewer instructions than 0.2.6 in every
workload but two: `queue-array` runs 11 more of 87 million, and `queue-seg` 1.02 million more of
265 million (0.39 percent), which is the tool's source and not the queue's (see "The numbers").
A fix made after those files were taken adds a third: `disruptor-publish-multi`, a ring of many
producers that no consumer gates, runs 140 instructions a claim where 0.2.6 runs 135 ("The
disruptor's waits and its claim without a consumer").
A pin and its drop run 65 instructions for 68, the channels 2 and 4 percent fewer, the
disruptor 4, mvcc 3, stm 19, the first pin 66; the maps are in a table below. The process alone
runs 65 more (630,320). It takes 7 to 9 page faults fewer than 0.2.6 in every workload that
pins, 260 fewer for the eight threads, and as many in the other three.

Against #53 it has more instructions in four workloads: the first pin (5,870 for 5,865),
`atom-load` (15 more of 62 million), `queue-array` (12 more) and `queue-seg` (as above). Five
take one page fault more than #53 (`pin-first`, `map-chained`, `map-chained-small`,
`map-hopscotch-small-get`, `disruptor-publish-multi`) and the other eighteen as many. That
fault is in the measuring binary's own image and not on the heap: counted by address, the heap
takes the same number of faults in the two trees in each of the five, and the image one more
(this tree's binary is larger, and the data its loader relocates at the start lies on three
pages where #53's lies on two).

`compare.py` marks one row against 0.2.6, the branch misses of `map-chained-small` (1,535,406
to 2,164,769, 0.6 more for each key of a map): where the walk of a mostly empty table leaves
a group of eight buckets to find the chain in it, it guesses wrong once more than a walk of
every bucket did. That workload runs a third of the instructions in under half the cycles.
Against #53 it marks that row, the page faults above, and two more: the data TLB misses of
`map-hopscotch-small` (6,080 to 7,316, with 6,297 for 0.2.6, whose rounds differ by 366
percent) and the branch misses of `mvcc` (123,809 to 133,349, with 124,808 for 0.2.6). The
second repeats with the trees in turn (128,703, 130,508 and 139,527 with the process's start
in): mvcc guesses 8 percent more branches wrong, in 3 percent fewer instructions and cycles.

`results/0.2.6-hopscotch-ops.csv`, `results/pr53-hopscotch-ops.csv` and
`results/pr54-hopscotch-ops.csv` are one operation of the hopscotch map (`hopscotch-ops.sh`,
`RUNS=3`), taken one after another on 2026-12-28 on the same AMD Ryzen 7 5800H (rustc 1.100.0,
load average about 10), the three binaries at paths of one length. User-mode instructions of one
operation, `u64` keys, the fixed hasher:

| operation | 0.2.6 | #53 | #54 | #54 against 0.2.6 |
|---|---:|---:|---:|---:|
| `get`, present (10,000 keys) | 146.90 | 146.91 | 145.90 | -1.00 |
| `get`, absent (10,000 keys) | 130.53 | 130.53 | 129.53 | -1.00 |
| `insert`, new key | 455.38 | 455.37 | 409.63 | -45.75 |
| `insert`, replacing | 484.93 | 484.93 | 426.93 | -58.00 |
| `insert_if_absent`, present | 152.07 | 152.07 | 149.05 | -3.02 |
| `insert_if_absent`, absent | 548.01 | 548.00 | 526.95 | -21.06 |
| `get_or_insert`, present | 151.07 | 151.07 | 146.05 | -5.02 |
| `get_or_insert`, absent | 543.97 | 543.97 | 519.92 | -24.05 |
| `remove`, present | 359.87 | 359.88 | 359.88 | +0.01 |
| `remove`, absent | 142.94 | 142.94 | 142.94 | +0.00 |
| `remove_if`, refused | 162.97 | 162.97 | 162.97 | +0.00 |
| `compare_and_remove`, present | 362.88 | 362.88 | 362.89 | +0.01 |
| `replace_if` | 395.76 | 395.76 | 392.74 | -3.02 |
| `compute`, present | 392.64 | 392.64 | 391.61 | -1.03 |
| `compute`, absent | 400.09 | 400.09 | 398.06 | -2.03 |
| a walk, an entry (10,000 keys) | 61.39 | 61.39 | 61.39 | +0.00 |
| growing to a million keys, a key | 951.06 | 951.05 | 900.86 | -50.20 |

Of the 120 workloads, #54 runs fewer instructions than 0.2.6 in 86 and more in 5; the sum of
all is 2.55 percent lower. Two of the five are a `remove` of an absent `String` key (185.19
against 184.18 with the fixed hasher, 177.09 against 176.15 with the random one): the compiler
pads a loop of that path with one `nop` more. The other three are of the random hasher and
within 0.12 of an instruction, below what its counts repeat to. #53 is within 0.01 of 0.2.6 in
every workload of the fixed hasher. The `+0.01` of the removes is the request for a smaller
table, which a remove makes once in many thousands.

The map workloads of the three full files: user-mode instructions with the process's start
taken out, and the page faults of the process.

| workload | 0.2.6 | #53 | #54 | #54 against 0.2.6 | page faults 0.2.6 | #53 | #54 |
|---|---:|---:|---:|---:|---:|---:|---:|
| `map-chained` | 210,300,627 | 210,293,622 | 206,925,073 | -1.6% | 2,173 | 2,165 | 2,166 |
| `map-chained-fill` | 52,118,058 | 52,106,440 | 50,633,482 | -2.8% | 2,173 | 2,165 | 2,165 |
| `map-chained-small` | 5,407,614,709 | 5,407,603,033 | 1,772,058,835 | -67.2% | 1,263 | 1,255 | 1,256 |
| `map-chained-small-get` | 139,430,489 | 139,418,865 | 135,783,326 | -2.6% | 240 | 232 | 232 |
| `map-hopscotch` | 377,830,220 | 377,818,604 | 374,398,885 | -0.9% | 7,554 | 7,546 | 7,546 |
| `map-hopscotch-fill` | 156,243,362 | 156,231,744 | 153,518,066 | -1.7% | 7,554 | 7,546 | 7,546 |
| `map-hopscotch-small` | 1,266,911,940 | 1,266,900,324 | 1,244,824,295 | -1.7% | 283 | 275 | 275 |
| `map-hopscotch-small-get` | 128,216,176 | 128,204,563 | 128,182,427 | -0.0% | 283 | 275 | 276 |

An insert of the chained map's fill is 506.3 instructions for 521.2, a get on its small map
135.8 for 139.4, and a key of a small map made, filled and dropped 1,772 for 5,408.

`results/cycles.csv` is every workload with the trees in turn (`in-turn.sh`, `RUNS=45`,
`EXTRA=ls_bad_status2.stli_other:u,branch-misses:u`), taken on 2026-12-28 on the same AMD Ryzen
7 5800H at a load average of about 8. User-mode cycles of the whole process, the lowest of the
45 runs of each tree:

| workload | 0.2.6 | #53 | #54 | #54 against 0.2.6 |
|---|---:|---:|---:|---:|
| `none` | 672,753 | 651,215 | 651,025 | -3.2% |
| `idle-threads` | 1,471,109 | 1,488,067 | 1,438,404 | -2.2% |
| `pin-first` | 680,778 | 661,650 | 647,445 | -4.9% |
| `pin-loop` | 16,539,110 | 16,727,237 | 16,613,401 | +0.4% |
| `atom-load` | 23,413,424 | 22,164,819 | 21,951,834 | -6.2% |
| `atom-store` | 9,406,281 | 9,317,110 | 9,367,673 | -0.4% |
| `threads` | 1,754,848 | 1,552,063 | 1,489,446 | -15.1% |
| `map-chained` | 81,835,673 | 79,761,698 | 79,309,711 | -3.1% |
| `map-hopscotch` | 233,389,323 | 242,979,362 | 234,391,926 | +0.4% |
| `map-chained-fill` | 33,160,824 | 32,869,883 | 30,700,229 | -7.4% |
| `map-hopscotch-fill` | 71,628,974 | 71,410,472 | 71,655,460 | +0.0% |
| `map-chained-small` | 1,415,230,353 | 1,410,619,833 | 607,902,398 | -57.0% |
| `map-hopscotch-small` | 382,238,535 | 381,448,411 | 372,950,155 | -2.4% |
| `map-chained-small-get` | 33,315,037 | 33,024,111 | 33,071,176 | -0.7% |
| `map-hopscotch-small-get` | 31,315,672 | 31,673,265 | 32,464,053 | +3.7% |
| `queue-array` | 22,785,216 | 21,717,412 | 21,729,146 | -4.6% |
| `queue-seg` | 68,655,601 | 68,608,572 | 68,774,250 | +0.2% |
| `disruptor-publish` | 34,053,127 | 33,726,143 | 33,191,702 | -2.5% |
| `disruptor-publish-multi` | 37,490,966 | 36,755,255 | 36,490,204 | -2.7% |
| `channel-unbounded` | 134,710,156 | 132,293,816 | 127,539,361 | -5.3% |
| `channel-bounded` | 159,799,701 | 156,676,828 | 153,629,116 | -3.9% |
| `stm` | 37,160,151 | 37,540,216 | 29,302,553 | -21.1% |
| `mvcc` | 55,548,444 | 55,836,644 | 53,954,840 | -2.9% |

Five rows are above 0.2.6. Four are within half a percent (`pin-loop`, `map-hopscotch`,
`map-hopscotch-fill`, `queue-seg`). The fifth, `map-hopscotch-small-get`, is the layout of the
measuring binary described under "The numbers": its instructions are the same, and in the
map's own bench a get takes 64.25 cycles for 66.00 in #53. `map-hopscotch` needs the 45 runs
at that load: with 15 runs the lowest of the three trees were 228, 235 and 284 million, and
with 12 runs minutes later 424, 429 and 430 million, a second copy of the first binary 419.

`results/wall.csv` is the wall time of the same processes on a second machine while it was
quiet (`WALL=1 RUNS=15 CPU=6 in-turn.sh`; AMD EPYC 7R13, 16 threads, Linux 6.18, rustc 1.99.1,
load average 0.0). Milliseconds from the start of a process to its end, the lowest of the 15
runs of each tree:

| workload | 0.2.6 | #53 | #54 | #54 against 0.2.6 |
|---|---:|---:|---:|---:|
| `none` | 4.71 | 4.63 | 4.76 | +1.2% |
| `idle-threads` | 7.14 | 7.25 | 7.05 | -1.3% |
| `pin-first` | 4.81 | 4.85 | 4.78 | -0.5% |
| `pin-loop` | 9.26 | 9.30 | 9.20 | -0.7% |
| `atom-load` | 11.13 | 10.59 | 10.89 | -2.2% |
| `atom-store` | 6.92 | 6.77 | 6.86 | -0.9% |
| `threads` | 8.02 | 7.32 | 7.10 | -11.4% |
| `map-chained` | 38.94 | 33.29 | 33.19 | -14.8% |
| `map-hopscotch` | 87.15 | 87.32 | 87.16 | +0.0% |
| `map-chained-fill` | 16.91 | 16.05 | 15.90 | -5.9% |
| `map-hopscotch-fill` | 41.36 | 41.31 | 41.21 | -0.4% |
| `map-chained-small` | 467.09 | 462.48 | 242.43 | -48.1% |
| `map-hopscotch-small` | 121.79 | 123.03 | 122.03 | +0.2% |
| `map-chained-small-get` | 15.87 | 15.69 | 15.69 | -1.1% |
| `map-hopscotch-small-get` | 13.58 | 13.57 | 13.97 | +2.9% |
| `queue-array` | 10.77 | 10.84 | 10.91 | +1.3% |
| `queue-seg` | 23.97 | 23.96 | 24.05 | +0.3% |
| `disruptor-publish` | 14.28 | 14.12 | 13.90 | -2.7% |
| `disruptor-publish-multi` | 15.19 | 15.04 | 14.94 | -1.6% |
| `channel-unbounded` | 39.68 | 39.36 | 36.18 | -8.8% |
| `channel-bounded` | 46.74 | 46.86 | 43.63 | -6.6% |
| `stm` | 16.03 | 16.24 | 14.10 | -12.1% |
| `mvcc` | 29.03 | 29.04 | 28.56 | -1.6% |

The process alone takes 4.7 milliseconds there, with the three programs that start it
(`setarch`, `env`, `taskset`). Three rows are above 0.2.6 by more than half a percent: the
process alone (0.06 milliseconds; its three trees are 4.71, 4.63 and 4.76), `queue-array`
(0.14) and `map-hopscotch-small-get` (0.39), the workload whose cycles move with a build's
layout.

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
| `mvcc` | 2,684,486 to 2,686,744 | 2,684,486 to 2,687,800 | 2,684,486 to 2,686,880 (3,098,595 to 3,101,013 with the lock-free store, below) |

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

### The store of `kovan-mvcc`

The lock-free version store came into #54 after the numbers above. Its own workloads on four
trees in turn, #54 before the store and with it, are `results/mvcc-store.csv` (`in-turn.sh`
with `EXTRA=page-faults:u,dTLB-load-misses:u,branch-misses:u`, nine runs, the lowest of each;
the AMD Ryzen 7 5800H, rustc 1.100.0, beside other work, so the instructions and the page
faults are the tree's and the other three counts are the least that machine gave):

| workload | counter | 0.2.6 | #53 | #54 before | #54 | #54 against before |
|---|---|---:|---:|---:|---:|---:|
| `mvcc` | instructions | 179,065,749 | 179,054,127 | 174,114,423 | 165,466,647 | -5.0% |
| | cycles | 55,743,111 | 56,010,769 | 54,240,054 | 48,532,651 | -10.5% |
| | page faults | 636 | 628 | 629 | 689 | +9.5% |
| | data TLB misses | 1,631 | 1,659 | 1,774 | 1,681 | -5.2% |
| | branch misses | 130,067 | 130,029 | 143,287 | 80,483 | -43.8% |
| `mvcc-read` | instructions | 1,717,067,628 | 1,717,056,016 | 1,716,116,241 | 716,468,411 | -58.3% |
| | cycles | 431,453,588 | 453,148,699 | 423,796,661 | 205,710,370 | -51.5% |
| | page faults | 636 | 628 | 629 | 689 | +9.5% |
| | data TLB misses | 1,733 | 1,686 | 1,814 | 1,722 | -5.1% |
| | branch misses | 131,032 | 130,431 | 143,918 | 81,161 | -43.6% |
| `mvcc-fill` | instructions | 143,558,140 | 143,546,522 | 141,577,232 | 108,764,428 | -23.2% |
| | cycles | 49,384,723 | 48,801,828 | 48,693,922 | 29,339,028 | -39.7% |
| | page faults | 4,331 | 4,323 | 4,323 | 4,912 | +13.6% |
| | data TLB misses | 9,764 | 10,226 | 10,044 | 10,205 | +1.6% |
| | branch misses | 485,836 | 484,243 | 478,791 | 85,151 | -82.2% |
| `mvcc-collect` | instructions | 185,223,113 | 185,211,484 | 183,242,160 | 162,468,194 | -11.3% |
| | cycles | 70,241,997 | 69,054,318 | 69,272,911 | 50,228,368 | -27.5% |
| | page faults | 4,331 | 4,323 | 4,324 | 4,912 | +13.6% |
| | data TLB misses | 12,581 | 14,149 | 13,422 | 14,922 | +11.2% |
| | branch misses | 509,065 | 507,541 | 499,343 | 93,438 | -81.3% |
| `mvcc-keys` | instructions | 595,952,749 | 595,940,937 | 601,100,788 | 356,817,216 | -40.6% |
| | cycles | 409,366,839 | 415,496,587 | 430,294,231 | 170,492,235 | -60.4% |
| | page faults | 39,031 | 39,023 | 39,023 | 18,056 | -53.7% |
| | data TLB misses | 779,842 | 822,855 | 785,209 | 155,439 | -80.2% |
| | branch misses | 915,906 | 915,923 | 914,692 | 620,568 | -32.2% |

By one operation, before the store and with it: a read of a key's newest version runs 551
instructions where it ran 1,542 (`mvcc-read` less `mvcc`), a transaction that writes one key
16,547 where it ran 17,411, a version put by the storage's calls 1,088 where it ran 1,416,
and a key with one version 3,568 where it ran 6,011. The collection is what the store costs:
538 instructions for each version it removes where it ran 417 (`mvcc-collect` less
`mvcc-fill`), in 209 cycles where it ran 206; the versions' whole life, put and collected, is
162 million instructions where it was 183. A version takes 104 bytes where it took 83, and a
key 282 with its one version where it took 796 (`kovan-mvcc/tests/store_memory.rs`), so the
page faults are 14 percent more for keys of a thousand versions and 54 percent fewer for
keys of one. `mvcc-keys` runs 0.9 percent more instructions on #54 before the store than on
0.2.6; that row was not measured before the store took its place.

Retained bytes of the store, five runs of each tree in turn on the same machine
(`results/mvcc-store-retained.csv`):

| workload | 0.2.6 | #53 | #54 before | #54 |
|---|---:|---:|---:|---:|
| `mvcc` | 2,686,096 to 2,687,800 | 2,685,542 to 2,687,800 | 2,686,533 to 2,687,808 | 3,100,717 to 3,101,013 |
| `mvcc-collected` | 297,580 to 350,174 | 290,373 to 332,409 | 300,991 to 340,612 | 475,869 to 614,606 |
| `mvcc-collected-large` | 42,067,136 to 42,082,664 | 42,063,322 to 42,075,416 | 42,058,493 to 42,078,725 | 129,097,150 to 132,220,858 |

`mvcc` collects nothing: its 20,000 versions take 104 bytes each where they took 83. In the
other two the earlier trees free a version inside the collection that removes it, and the
store hands it to kovan, which frees it when the collecting thread has retired 64 and every
thread that was in a critical section has left it. At its peak that is 0.1 to 0.3 MB of
100-byte values, and 83 to 86 MiB of mebibyte values beside the 40 MiB the eight keys keep
(the 63 versions that wait in the collector's batch, and about twenty handed over). With a
collector that calls `kovan::flush()` after each pass that removed a record, five further
runs peak at 67,221,050 to 73,543,403 bytes with the mebibyte values and at 540,142 to
586,554 with the 100-byte ones (that collector is not in the tool).

### The commit of `kovan-mvcc`

The commit without a mutex came into #54 after the store. The mvcc workloads on four trees in
turn, #54 before that commit and with it, are `results/mvcc-commit.csv` (`in-turn.sh` with
`EXTRA=page-faults:u,dTLB-load-misses:u,branch-misses:u`, nine runs, the lowest of each, the
same machine beside other work). The tool's keys lie at the start of a page from here on, so
the rows of the two earlier trees are not those of the table above:

| workload | counter | 0.2.6 | #53 | #54 before | #54 | #54 against before |
|---|---|---:|---:|---:|---:|---:|
| `mvcc` | instructions | 180,495,928 | 180,484,314 | 167,126,841 | 158,197,268 | -5.3% |
| | cycles | 55,499,199 | 55,387,502 | 48,600,798 | 45,269,389 | -6.9% |
| | page faults | 636 | 628 | 688 | 688 | +0.0% |
| | data TLB misses | 1,707 | 1,761 | 1,701 | 1,742 | +2.4% |
| | branch misses | 130,294 | 130,801 | 81,018 | 70,230 | -13.3% |
| `mvcc-read` | instructions | 1,730,497,849 | 1,730,486,235 | 733,128,710 | 721,198,774 | -1.6% |
| | cycles | 445,443,089 | 445,422,979 | 316,823,707 | 203,394,881 | -35.8% |
| | page faults | 636 | 628 | 688 | 688 | +0.0% |
| | data TLB misses | 1,782 | 1,786 | 1,740 | 1,763 | +1.3% |
| | branch misses | 131,330 | 131,133 | 81,128 | 70,491 | -13.1% |
| `mvcc-serializable` | instructions | 264,275,979 | 264,264,375 | 243,975,151 | 237,501,315 | -2.7% |
| | cycles | 81,694,622 | 80,806,269 | 71,162,455 | 68,526,076 | -3.7% |
| | page faults | 635 | 628 | 688 | 688 | +0.0% |
| | data TLB misses | 1,932 | 2,049 | 2,086 | 2,884 | +38.3% |
| | branch misses | 146,797 | 146,444 | 111,057 | 106,245 | -4.3% |
| `mvcc-fill` | instructions | 143,550,281 | 143,538,658 | 108,716,589 | 108,712,133 | -0.0% |
| | cycles | 49,203,237 | 49,735,025 | 29,392,636 | 29,592,925 | +0.7% |
| | page faults | 4,331 | 4,323 | 4,910 | 4,910 | +0.0% |
| | data TLB misses | 11,231 | 11,513 | 10,164 | 10,195 | +0.3% |
| | branch misses | 473,625 | 473,438 | 85,249 | 85,433 | +0.2% |
| `mvcc-collect` | instructions | 185,215,443 | 185,203,836 | 162,420,352 | 162,415,899 | -0.0% |
| | cycles | 68,801,040 | 69,132,910 | 49,409,297 | 49,548,274 | +0.3% |
| | page faults | 4,331 | 4,323 | 4,910 | 4,910 | +0.0% |
| | data TLB misses | 15,067 | 15,889 | 14,202 | 14,901 | +4.9% |
| | branch misses | 498,123 | 497,161 | 93,179 | 92,886 | -0.3% |
| `mvcc-keys` | instructions | 595,953,259 | 595,941,582 | 356,792,352 | 356,787,893 | -0.0% |
| | cycles | 416,822,097 | 416,165,464 | 172,631,636 | 170,531,123 | -1.2% |
| | page faults | 39,031 | 39,023 | 18,054 | 18,054 | +0.0% |
| | data TLB misses | 747,006 | 842,954 | 121,033 | 159,422 | +31.7% |
| | branch misses | 909,481 | 908,533 | 614,692 | 614,663 | -0.0% |

By one operation, before the commit and with it: a transaction that writes one key runs 15,820
instructions where it ran 16,713, a Serializable transaction that reads one key and writes
another 23,750 where it ran 24,398, and a read 563 where it ran 566 (a read's wait for a lock's
holder is a function of its own now). The page faults are the same. The three workloads of the
storage alone run the same code in both trees.

The other three counters, on this machine: the data TLB misses of `mvcc-keys` differ by 32
percent between two trees that run the same instructions, so the 38 percent of
`mvcc-serializable`, 0.29 a transaction where it was 0.21, is within what two runs differ by.
The cycles of `mvcc-read` are the place's and the build's more than the tree's. At 24 places
of the heap and the stack (`placements.sh`, 2026-12-29, beside other work), in one build of
the tool for each tree:

| by one | tree | cycles, least | median | greatest | instructions |
|---|---|---:|---:|---:|---:|
| read | before | 211.3 | 213.8 | 214.6 | 566.0 |
| | with the commit | 199.6 | 199.9 | 200.5 | 563.0 |
| transaction | before | 5,033.6 | 7,760.9 | 7,844.9 | 16,717.7 |
| | with the commit | 4,682.4 | 6,775.4 | 6,828.7 | 15,824.7 |
| Serializable transaction | before | 11,346.8 | 11,373.0 | 11,453.6 | 24,402.5 |
| | with the commit | 10,335.1 | 10,371.9 | 10,464.8 | 23,755.1 |

Another build of the same two trees read at 148.0 cycles in both, and three builds of the tree
before at 152, 197 and 265: a read's cycles move with where the linker puts its code by more
than the two trees differ. The crate's benchmark, a third build, has the read at 31.7 ns with
the commit where it was 31.0 (`CHANGELOG.md`).

Retained bytes, five runs of each tree in turn (`results/mvcc-commit-retained.csv`): the
commit holds what the store held.

| workload | 0.2.6 | #53 | #54 before | #54 |
|---|---:|---:|---:|---:|
| `mvcc` | 2,684,486 to 2,687,808 | 2,684,486 to 2,687,808 | 3,098,957 to 3,100,853 | 3,099,399 to 3,099,511 |
| `mvcc-collected` | 248,760 to 329,544 | 292,569 to 329,142 | 405,853 to 685,096 | 539,008 to 647,519 |
| `mvcc-collected-large` | 42,060,820 to 42,077,209 | 42,057,765 to 42,073,125 | 131,152,794 to 132,209,201 | 130,107,555 to 131,156,160 |

### The read of `kovan-mvcc`

The read as one call of its storage came into #54 after the commit without a mutex and the
disruptor's fixes. The mvcc workloads on four trees in turn, #54 before the read and with it,
are `results/mvcc-read.csv` (`in-turn.sh` with
`EXTRA=page-faults:u,dTLB-load-misses:u,branch-misses:u`, nine runs, the lowest of each, the
same machine beside other work, 2026-12-30):

| workload | counter | 0.2.6 | #53 | #54 before | #54 | #54 against before |
|---|---|---:|---:|---:|---:|---:|
| `mvcc` | instructions | 180,495,898 | 180,484,265 | 158,195,163 | 158,175,221 | -0.0% |
| | cycles | 56,326,890 | 55,897,533 | 45,934,254 | 45,834,015 | -0.2% |
| | page faults | 636 | 627 | 688 | 687 | -0.1% |
| | data TLB misses | 1,710 | 1,738 | 1,663 | 2,396 | +44.1% |
| | branch misses | 133,311 | 128,148 | 80,606 | 80,258 | -0.4% |
| `mvcc-read` | instructions | 1,730,497,823 | 1,730,486,193 | 721,196,680 | 693,176,721 | -3.9% |
| | cycles | 471,928,857 | 469,380,792 | 248,237,616 | 183,822,970 | -25.9% |
| | page faults | 636 | 627 | 688 | 687 | -0.1% |
| | data TLB misses | 1,739 | 1,867 | 1,693 | 2,375 | +40.3% |
| | branch misses | 133,467 | 133,548 | 80,946 | 80,902 | -0.1% |
| `mvcc-serializable` | instructions | 264,275,948 | 264,264,315 | 237,499,212 | 236,729,269 | -0.3% |
| | cycles | 81,403,636 | 80,843,821 | 69,109,208 | 68,096,670 | -1.5% |
| | page faults | 635 | 627 | 688 | 687 | -0.1% |
| | data TLB misses | 2,206 | 2,163 | 1,881 | 2,428 | +29.1% |
| | branch misses | 159,932 | 159,456 | 137,626 | 116,984 | -15.0% |
| `mvcc-fill` | instructions | 143,702,085 | 143,690,462 | 108,710,031 | 108,710,077 | +0.0% |
| | cycles | 49,680,961 | 48,693,401 | 29,372,743 | 29,429,481 | +0.2% |
| | page faults | 4,331 | 4,322 | 4,910 | 4,909 | -0.0% |
| | data TLB misses | 10,529 | 11,691 | 10,199 | 10,236 | +0.4% |
| | branch misses | 476,074 | 474,844 | 85,623 | 85,707 | +0.1% |
| `mvcc-collect` | instructions | 185,367,401 | 185,355,713 | 162,413,791 | 162,413,835 | +0.0% |
| | cycles | 69,103,990 | 68,234,884 | 49,472,757 | 49,421,764 | -0.1% |
| | page faults | 4,331 | 4,322 | 4,910 | 4,909 | -0.0% |
| | data TLB misses | 14,406 | 15,882 | 14,427 | 14,913 | +3.4% |
| | branch misses | 499,136 | 498,896 | 93,094 | 92,446 | -0.7% |
| `mvcc-keys` | instructions | 595,953,293 | 595,941,435 | 356,785,786 | 356,785,831 | +0.0% |
| | cycles | 407,369,224 | 408,288,701 | 165,317,356 | 167,064,712 | +1.1% |
| | page faults | 39,031 | 39,022 | 18,054 | 18,053 | -0.0% |
| | data TLB misses | 775,651 | 843,827 | 142,110 | 161,547 | +13.7% |
| | branch misses | 912,742 | 911,797 | 613,141 | 613,713 | +0.1% |

By one operation, at 24 places of the heap and the stack (`placements.sh`, five runs a place,
`results/mvcc-read-places.csv`), in one build of the tool for each tree:

| by one | tree | cycles, least | median | greatest | instructions |
|---|---|---:|---:|---:|---:|
| read | before | 156.5 | 157.0 | 157.7 | 563.0 |
| | with the read | 137.2 | 137.7 | 140.4 | 535.0 |
| transaction | before | 4,537.6 | 4,564.1 | 4,592.4 | 15,824.7 |
| | with the read | 4,521.0 | 4,541.2 | 4,568.5 | 15,822.7 |
| Serializable transaction | before | 6,915.7 | 6,943.9 | 7,027.0 | 23,755.1 |
| | with the read | 6,794.4 | 6,829.9 | 6,918.7 | 23,678.1 |

A read runs 28 instructions fewer in 19 cycles fewer: the storage is called once where it was
called twice, and one guard is entered and left where two were (the entry is an atomic
exchange). The form of the method matters as much as its count. Two other forms were measured at the same 24 places and
dropped. One that answered the lock met through a parameter ran 544 instructions a read in a
median of 188.7 cycles, 31 more than before: with something left to do after the storage's
call, `Txn::read` copied the 48 bytes of the answer on their way out, sixteen at a time
behind the eight-byte stores that had just written them (`ls_bad_status2.stli_other`). In
the form kept the storage's call is the last thing `Txn::read` does, and the storage writes
the answer where the caller reads it. One that answered an enum ran 559 instructions.

In the table of counts the three workloads that commit take 29 to 44 percent more data TLB
misses (page walks) with the read, `mvcc` among them, which runs none of the changed code.
That is where one build of the tool put its code, and not the read. The first form of
`layouts.sh` built each tree's tool with a static of 0 to 11,500 bytes in its read-only
data, which moves what the linker lays after it: 36 builds of each of the two trees and 12
of 0.2.6, every workload in every binary, the trees in turn, nine rounds, the fewest walks
of a binary kept (`results/mvcc-read-layouts.csv`). Such a pad moves the code and the
statics by whole pages, so the 36 builds of a tree are four placements and not 36: no pad,
and one, two and three pages on (1, 16, 12 and 7 builds, read from the section addresses of
the binaries); the 12 of 0.2.6 are two (8 and 4). The builds of one placement repeat its
measurement.

| workload | tree | builds | page walks, least | median | greatest | page faults |
|---|---|---:|---:|---:|---:|---:|
| `mvcc` | 0.2.6 | 12 | 1,684 | 1,792 | 1,868 | 635 |
|  | before | 36 | 1,675 | 1,742 | 1,803 | 687 to 688 |
|  | with the read | 36 | 1,657 | 1,730 | 2,467 | 686 to 687 |
| `mvcc-read` | 0.2.6 | 12 | 1,773 | 1,852 | 2,029 | 635 |
|  | before | 36 | 1,701 | 1,761 | 1,855 | 687 to 688 |
|  | with the read | 36 | 1,687 | 1,761 | 2,450 | 686 to 687 |
| `mvcc-serializable` | 0.2.6 | 12 | 2,029 | 2,266 | 2,539 | 634 |
|  | before | 36 | 2,178 | 2,331 | 2,691 | 686 to 687 |
|  | with the read | 36 | 2,210 | 2,370 | 2,977 | 685 to 686 |

The greatest of `mvcc` and of `mvcc-read` with the read is one build of the 36, the one with
no pad, a placement of its own and the build the table of counts was taken with: the other
35, at three placements, take 1,657 to 1,779 and 1,687 to 1,862. It took that many in every run of it, and in each of three further
builds from the same source. The million reads of `mvcc-read` take no walk of their own in
either tree (a median of 1,761 in both, beside `mvcc`'s 1,742 and 1,730). In that one build
the walks more are reloads of 4 KiB pages (2,336 for 1,605 to 1,671 in seven other builds of
the two trees), with the reloads of 2 MiB pages, the TLB flushes and the branch misses of
the others; which page it walks for was not found (the processor gives no data address for
the event). It is also the slowest of its tree's 36 builds in `mvcc` (47.57 million cycles
for a median of 45.39), as the build with no pad of the tree before is slower than most of
its own (47.18 for a median of 45.99): over the builds the read's tree takes 1.3 percent
fewer cycles in `mvcc` where the table of counts, of the two builds with no pad, has 0.2.

`mvcc-serializable` is not told apart by this run. The fewest walks of a binary's nine
rounds are more with the read at 23 of the 36 pads (by 64 at the median of the differences,
of 2,300 walks, or 0.006 a transaction), and the median of a binary's nine rounds is fewer
(2,480 for 2,503 at the median build). The nine rounds of one binary differ by more than
the two trees do: the machine ran other work (load average 10 to 13), and a program on the
processor's second thread shares its TLB. Page faults are as before, and the least cycles of
a build lie within those of before (68.96 to 70.59 million for 68.72 to 73.49). To be taken
again on a machine that runs nothing else and has the counters.

Retained bytes, five runs of each tree in turn (`results/mvcc-read-retained.csv`): the read
holds what the commit held.

| workload | 0.2.6 | #53 | #54 before | #54 |
|---|---:|---:|---:|---:|
| `mvcc` | 2,685,904 to 2,687,352 | 2,686,744 to 2,686,752 | 3,099,431 to 3,099,516 | 3,099,431 to 3,099,511 |
| `mvcc-collected` | 275,160 to 329,595 | 301,644 to 345,549 | 516,781 to 619,736 | 532,584 to 618,585 |
| `mvcc-collected-large` | 42,062,213 to 42,073,551 | 42,050,257 to 42,072,118 | 130,100,956 to 132,191,605 | 126,957,681 to 132,267,919 |

The crate's criterion benchmark, nanoseconds an operation, nine rounds of the two trees in
turn on eight processors of the same machine beside other work (the method of
`tools/bench-ab.py`, each tree's bench executable built once and started from a path of the
same length; the rounds are `results/mvcc-read-bench.csv`). Against #54 before the read:

| row | before, least | median | greatest | with the read, least | median | greatest | median against median |
|---|---:|---:|---:|---:|---:|---:|---:|
| `mvcc_read_newest/1` | 31.1 | 32.4 | 33.1 | 29.4 | 30.1 | 33.4 | -7.3% |
| `mvcc_read_newest/16` | 31.1 | 31.6 | 34.4 | 29.1 | 29.6 | 31.7 | -6.4% |
| `mvcc_read_newest/1000` | 31.0 | 32.2 | 34.4 | 29.1 | 29.4 | 31.6 | -8.5% |
| `mvcc_read_back/10` | 38.6 | 39.5 | 42.3 | 35.5 | 36.3 | 39.9 | -8.0% |
| `mvcc_read_back/100` | 46.0 | 46.9 | 48.5 | 42.7 | 43.6 | 47.1 | -7.1% |
| `mvcc_read_back/500` | 53.2 | 54.3 | 59.6 | 50.3 | 51.6 | 56.3 | -5.0% |
| `mvcc_read_absent` | 17.0 | 17.4 | 18.0 | 14.6 | 14.8 | 16.6 | -14.6% (apart) |
| `mvcc_commit/1` | 1,087 | 1,139 | 1,339 | 1,102 | 1,130 | 1,225 | -0.7% |
| `mvcc_commit/10` | 3,889 | 4,021 | 4,317 | 3,775 | 3,882 | 4,326 | -3.4% |
| `mvcc_serializable_commit/1` | 1,651 | 1,702 | 1,840 | 1,654 | 1,711 | 1,786 | +0.5% |
| `mvcc_serializable_commit/10` | 2,482 | 2,558 | 2,888 | 2,442 | 2,508 | 2,594 | -1.9% |
| `mvcc_serializable_commit/100` | 22,426 | 22,736 | 25,132 | 21,703 | 22,246 | 22,806 | -2.2% |
| `mvcc_read_beside_writer` | 492.2 | 501.4 | 624.1 | 479.8 | 493.6 | 583.1 | -1.6% |

Every read row's median and least round are lower with the read; the rounds of the two trees
overlap in all but the read of an absent key, so no other row is told apart by this run
alone. It agrees with the counted cycles above, which do not overlap at any of the 24 places.
The commit rows are within the spread of their rounds.

The read rows had been above the tree before the commit without a mutex by 2 to 4 percent
("The commit of `kovan-mvcc`"). Against that tree, the same nine rounds in turn:

| row | before the commit, least | median | greatest | with the read, least | median | greatest | median against median |
|---|---:|---:|---:|---:|---:|---:|---:|
| `mvcc_read_newest/1` | 30.9 | 31.9 | 32.8 | 29.0 | 30.1 | 32.8 | -5.7% |
| `mvcc_read_newest/16` | 31.1 | 31.6 | 32.4 | 29.1 | 30.1 | 34.8 | -4.7% |
| `mvcc_read_newest/1000` | 30.6 | 31.0 | 36.6 | 29.1 | 30.1 | 32.2 | -2.9% |
| `mvcc_read_back/10` | 37.7 | 38.2 | 39.3 | 35.6 | 36.7 | 41.1 | -4.1% |
| `mvcc_read_back/100` | 45.5 | 46.1 | 53.2 | 43.7 | 44.5 | 48.8 | -3.5% |
| `mvcc_read_back/500` | 53.2 | 53.8 | 63.6 | 50.8 | 52.4 | 56.4 | -2.7% |
| `mvcc_read_absent` | 17.1 | 17.6 | 28.5 | 14.7 | 15.2 | 16.2 | -13.5% (apart) |
| `mvcc_read_beside_writer` | 814 | 883 | 1,068 | 483 | 508 | 563 | -42.4% (apart) |

`mvcc_read_beside_writer` differs between the two runs (494 and 508 ns with the read): a
writer thread runs beside the read, and the row follows what else the machine does.

### The lock of `kovan-mvcc`, taken a second time

A fix in pull request #54 (D-6 of `autospec/kovan-mvcc`): a transaction that locked a key it
held could overwrite another transaction's lock. `LockTable::try_lock` and
`InMemoryStorage::put_lock` take a lock by one function now, and its second write is a
conditional replace, out of line. A commit locks each key once: that path lost the plain
insert it never ran, and nothing was added to it.

The tree before against the tree with the fix, with `layouts.sh` in its second form: twelve
builds of each at twelve placements of the code, every workload in every binary, the trees
in turn, seven rounds, of a binary the run with the fewest cycles kept
(`results/mvcc-lock-layouts.csv`; AMD Ryzen 7 5800H beside other work):

| workload | tree | instructions, median | cycles, least | median | greatest | branch misses, median |
|---|---|---:|---:|---:|---:|---:|
| `mvcc` | before | 158,174,974 | 44.23 M | 45.50 M | 48.40 M | 81,802 |
|  | with the fix | 158,074,962 | 44.37 M | 45.33 M | 48.20 M | 81,481 |
| `mvcc-serializable` | before | 236,729,021 | 68.16 M | 68.88 M | 73.38 M | 119,994 |
|  | with the fix | 236,628,998 | 67.66 M | 68.72 M | 72.66 M | 117,462 |
| `mvcc-keys` | before | 356,785,588 | 160.69 M | 161.78 M | 162.71 M | 616,611 |
|  | with the fix | 356,785,589 | 161.69 M | 163.33 M | 164.60 M | 615,614 |

A transaction runs 10 instructions fewer: 15,745 for 15,755 with one key, 23,600 for 23,610
at the Serializable level. The cycles of the two workloads that commit are not told apart:
the tree with the fix takes more at 4 and at 6 of the twelve placements, and the placements
of one tree differ by 9 and by 8 percent.

Much of what the placements differ by is branch misses. In each tree one or two placements
of the twelve take some 25,000 more of them than the rest in `mvcc`, two or three a
transaction (111,797 for 71,491 to 84,355 before; 109,677 and 107,080 for 69,313 to 87,586
with the fix), and about a million cycles with them (46.46 M at both such placements of the
tree with the fix, for its median of 45.33 M). The slowest build of each tree is the one
with the longest pad (48.40 M and 48.20 M), with no more misses than the median.

The script's first form shows what a count of builds is worth without that: eight builds of
each tree a page apart (`results/mvcc-lock-pages.csv`), in which every function keeps its
place in its page, so the seven with a pad share one draw. There the tree with the fix took
2.4 and 2.1 percent more cycles at the median of the two workloads, and in `mvcc` 100,535
to 117,792 branch misses in the seven builds with a pad for 72,839 in the one without;
before took 80,770 to 82,703 in seven of its eight and 102,749 in one. One placement,
measured seven times.

`mvcc-keys` runs none of the changed code (`put_data` and `put_write`; a profile of it
holds no function of the lock) and the same instructions, and takes 0.8 percent more cycles
at the median with the fix, more at 11 of the 12 placements, with the same branch misses.
The fix makes the code 688 bytes shorter, so in every build of its tree the functions
behind the changed one lie that much nearer to those ahead of it, and the statics 512 bytes
lower in their page: one draw for a tree, which a pad ahead of all functions does not
vary. Which of the two it is was not found. It is the size of what this comparison cannot
tell.

### `kovan-mvcc` with its `std` feature

Pull request #54 gives the crate the features `std`, on by default, and `no-std`. The build
with `std` before and after that change, the two trees in turn, the fewest of five runs
(`results/mvcc-std-feature-count.csv`):

| workload | instructions before | after | difference |
|---|---:|---:|---:|
| `none` | 627,778 | 627,775 | -3 |
| `mvcc` | 158,074,948 | 158,074,916 | -32 |
| `mvcc-read` | 693,076,422 | 693,076,456 | +34 |
| `mvcc-serializable` | 236,628,962 | 236,629,037 | +75 |
| `mvcc-keys` | 356,785,572 | 356,785,603 | +31 |
| `mvcc-fill` | 108,709,786 | 108,709,783 | -3 |
| `mvcc-collect` | 162,413,659 | 162,413,597 | -62 |

A run is 10,000 transactions or a million reads, so the totals differ by less than one
instruction in a hundred transactions, in both directions: what the process does before
`main` moves by as much. The cycles in that file were counted while the machine ran other
builds, and are not compared.

### The end of a `kovan-mvcc` transaction

A fix in pull request #54 (D-11 of `autospec/kovan-mvcc`): a transaction that ended on a
thread kovan had no thread ID for stayed in the active registry. The end now holds a value
across the removal of its entry and forgets it after the removal; only an unwind runs the
value's code, which marks the entry with two stores. The tree before against the tree with
the fix, the two in turn, the fewest of five runs (`results/mvcc-end-count.csv`):

| workload | instructions before | after | difference |
|---|---:|---:|---:|
| `none` | 627,791 | 627,791 | 0 |
| `mvcc` | 158,074,934 | 158,074,906 | -28 |
| `mvcc-read` | 693,076,457 | 693,076,413 | -44 |
| `mvcc-serializable` | 236,628,967 | 236,609,285 | -19,682 |
| `mvcc-keys` | 356,785,565 | 356,785,561 | -4 |
| `mvcc-fill` | 108,709,801 | 108,709,800 | -1 |
| `mvcc-collect` | 162,413,567 | 162,413,565 | -2 |

A run is 10,000 transactions or a million reads. An end that takes its entry out runs what
it ran: six rows differ by less than one instruction in two hundred transactions. A
Serializable transaction runs two instructions fewer, which the fix did not aim at and
whose cause was not looked for. The registries moved to a file of their own in the commit
before, which changed none of the three rows counted for it by more than 12 instructions
(`results/mvcc-end-move-count.csv`, three runs; its last column is the tree with the fix). The cycles in the file were
counted while the machine ran other work, and are not compared.

A first form of the value held two references, to the transaction's word and to the
registry's flag. With it a commit ran one instruction more (9,975 more in the 10,000
transactions of `mvcc`; the file of that count was not kept): the word's address was loaded
before the removal so that the unwind had it. The value holds the transaction now, which
the end has in a register already.

### The read of `kovan-mvcc` under a collection's floor

A fix in pull request #54 (D-8 of `autospec/kovan-mvcc`): a read that finds no commit at or
below its timestamp loads the key's floor, and answers an error where a collection took
records of the key. A read that finds its version loads nothing more. With one more exit in
the function the compiler built the answer of every read aside and copied it out, 8
instructions more a read. The storage's two reads now take the key's chain out of the map's
lookup and walk it after the lookup, and the walk has one exit for its two errors. The tree
before against the tree with the fix, the two in turn, the fewest of five runs
(`results/mvcc-floor-count.csv`):

| workload | instructions before | after | difference |
|---|---:|---:|---:|
| `none` | 627,459 | 627,473 | +14 |
| `mvcc` | 158,074,571 | 158,074,597 | +26 |
| `mvcc-read` | 693,076,077 | 680,076,098 | -12,999,979 |
| `mvcc-committed` | 390,638,016 | 382,638,027 | -7,999,989 |
| `mvcc-serializable` | 236,608,951 | 236,478,974 | -129,977 |
| `mvcc-keys` | 356,772,740 | 356,772,753 | +13 |
| `mvcc-fill` | 108,701,462 | 108,701,479 | +17 |
| `mvcc-collect` | 162,405,236 | 162,405,242 | +6 |

A run is 10,000 transactions or a million reads. A transaction's read runs 13 instructions
fewer (522 where it ran 535, `mvcc-read` less `mvcc`), the storage's `read_committed` 8
fewer, and a Serializable transaction, which reads one key, 13 fewer. `mvcc-committed` is
new with this change; the tree before was counted with the tool of the tree after. The other
rows differ by less than one instruction in three hundred transactions. The cycles in the
file were counted while the machine ran other work, and are not compared.

Forms that were counted and not kept (the files of those counts were not kept either): the
new exit alone, or in a function of its own that the read calls, 8 more a read; one function
for the lookup and the walk of both reads, 16 more a read and 19 more a committed read; the
committed read's answer written by the lookup's closure into the value it returns, 16 more a
call; a guard taken before the committed read's lookup, the count of the tree before, and a
guard for a key without a chain too; an exit for each of the walk's two errors, 2 more a
read than now.

### The Serializable validation of `kovan-mvcc` over a key's floor

A change in pull request #54: a Serializable commit that finds every commit of a key it read
above its `commit_ts` asks the key's floor, and passes the key where no collection took a
record of it. With the question inside the commit's function, a commit that validates
nothing ran 2 instructions more (3 with the question alone in a function of its own): the
compiler placed the function's values in other registers and moved them more. The second
look and the question are now one function out of line, which a commit calls only for a key
with a commit above its `commit_ts`. The tree before against the tree with the change, the
two in turn, the fewest of five runs (`results/mvcc-validate-count.csv`; its third column,
named `floor`, is the tree after):

| workload | instructions before | after | difference |
|---|---:|---:|---:|
| `none` | 627,366 | 627,370 | +4 |
| `mvcc` | 158,074,491 | 158,064,540 | -9,951 |
| `mvcc-read` | 680,076,010 | 680,066,139 | -9,871 |
| `mvcc-committed` | 382,638,051 | 382,637,932 | -119 |
| `mvcc-serializable` | 236,479,047 | 236,348,875 | -130,172 |
| `mvcc-keys` | 356,772,658 | 356,772,657 | -1 |
| `mvcc-fill` | 108,701,386 | 108,701,386 | 0 |
| `mvcc-collect` | 162,405,159 | 162,405,150 | -9 |

A run is 10,000 transactions or a million reads. A commit runs 1 instruction fewer, and a
Serializable transaction, which validates one key, 13 fewer. The other rows differ by less
than one instruction in a thousand transactions. The two forms that were not kept were
counted once each, and their files were not kept. The cycles in the file were counted while
the machine ran other work, and are not compared.

### The watermark and the read horizon of `kovan-mvcc`

A fix in pull request #54: a transaction that asks for its read horizon holds the answer
(`Txn::safe_read_ts`), and `gc_watermark`, once a writer was registered in flight, also walks
the writers in flight and the active registry a second time. Four workloads were added for it
(`mvcc-watermark`, `mvcc-watermark-flight`, `mvcc-horizon`, `mvcc-horizon-held`). The tree
before against the tree with the change, the two in turn, the fewest of nine runs
(`results/mvcc-horizon-count.csv`); a call is the count by the workload's million calls:

| workload | instructions before | after | difference | a call before | after |
|---|---:|---:|---:|---:|---:|
| `mvcc-watermark` | 3,739,661,504 | 3,481,659,200 | -258,002,304 | 3,740 | 3,482 |
| `mvcc-watermark-flight` | 3,739,662,095 | 10,192,660,418 | +6,452,998,323 | 3,740 | 10,193 |
| `mvcc-horizon` | 3,202,656,253 | 3,202,653,775 | -2,478 | 3,203 | 3,203 |
| `mvcc` | 158,065,680 | 158,063,357 | -2,323 | | |
| `mvcc-read` | 680,067,193 | 680,064,868 | -2,325 | | |
| `mvcc-committed` | 382,639,112 | 382,636,795 | -2,317 | | |
| `mvcc-serializable` | 236,350,061 | 236,347,750 | -2,311 | | |
| `mvcc-fill` | 108,702,563 | 108,700,245 | -2,318 | | |
| `mvcc-collect` | 162,406,327 | 162,404,009 | -2,318 | | |
| `mvcc-keys` | 356,773,843 | 356,771,523 | -2,320 | | |

- `mvcc-watermark`, no writer ever registered in flight: one load, one compare and one branch
  were added after the walk, and the call runs 258 instructions fewer. The walk of the active
  registry is a function of its own now, with two callers, where it was compiled into
  `gc_watermark`; why that form runs fewer was not looked into.
- `mvcc-watermark-flight`, a writer in flight: three walks where there was one, 6,453
  instructions a call more. A walk runs about 3,400 beside four entries and about 3,200
  beside none (`mvcc-horizon` walks the writers of an empty registry): most of it is the
  map's table, whatever it holds.
- `mvcc-horizon`, the database's `safe_read_ts`: what it ran. Its loop moved into the registry
  of writers, and as first moved it ran 1 instruction a call more: the walk of the writers,
  which the watermark calls too now, was a call where it had been part of the loop. The loop
  has the walk in its place again.
- The seven older workloads run 2,311 to 2,325 instructions fewer in a whole process, a
  quarter of an instruction a transaction or less.
- `Txn::safe_read_ts` is in the tree after alone (`results/mvcc-horizon-held-count.csv`, the
  tool as it is, where `mvcc-horizon` has a branch of the tool's own in its loop):
  3,209,654,042 instructions for 3,202,654,124 of the database's call, 7 a call more for the
  word's load, its two stores and the fence.

Cycles of the whole process, in millions, by `layouts.sh`: twelve builds of each tree at
twelve placements, the fewest of five rounds of each build
(`results/mvcc-horizon-layouts.csv`):

| workload | before: least | median | greatest | after: least | median | greatest |
|---|---:|---:|---:|---:|---:|---:|
| `mvcc-watermark` | 777.8 | 794.7 | 822.2 | 759.2 | 766.0 | 852.3 |
| `mvcc-watermark-flight` | 779.0 | 796.2 | 822.0 | 2,277.7 | 2,328.0 | 2,460.7 |
| `mvcc-horizon` | 760.5 | 763.8 | 850.7 | 759.9 | 763.3 | 850.5 |
| `mvcc-read` | 181.4 | 182.5 | 183.5 | 180.1 | 181.9 | 233.2 |
| `mvcc` | 45.1 | 45.7 | 46.7 | 44.6 | 45.4 | 46.6 |

A call of `gc_watermark` with a writer in flight takes about 2,330 cycles where it took 800.
Of the read's twelve builds of the tree after, ten take 180.1 to 182.6 million cycles, one
194.6 and one 233.2, with the same instructions. Fourteen more builds of each tree at other
placements (`results/mvcc-horizon-layouts-read.csv`): the tree before 181.1, 181.7 and 271.6
(least, median, greatest; one build at 271.6, the next 184.6), the tree after 181.8, 182.4
and 188.4 (two builds at 188). Both trees have placements where the read takes a third more,
and the two medians change sides between the two sets: the read is not told apart. The
cycles of `results/mvcc-horizon-count.csv`, of one build a tree while the machine ran other
work, are about twice those of the placements and are not compared.

### The disruptor's waits and its claim without a consumer

Four fixes of the disruptor in pull request #54: a consumer of the blocking strategy behind
another consumer, a wait strategy of the program's own that answers too much, a consumer that
asked again while its event was written, and many producers in a ring that no consumer gates.
By one event (the workload less the process alone, by 1,000,000), `in-turn.sh`, nine runs, the
laptop, four trees: instructions, the cycles of #54 before the fixes and with them, and the
page faults of the workload above those of the process alone (`results/queue-waits.csv`).

| workload | 0.2.6 | #53 | #54 before | #54 | change | cycles before | with | page faults before | with |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `disruptor-publish` | 129.03 | 129.02 | 124.02 | 124.02 | -0.0% | 33.4 | 32.0 | 16 | 16 |
| `disruptor-publish-multi` | 135.04 | 135.03 | 130.03 | 140.02 | +7.7% | 36.1 | 37.3 | 16 | 16 |
| `disruptor-pass` | 198.02 | 198.01 | 193.01 | 193.01 | +0.0% | 48.4 | 47.2 | 14 | 14 |
| `disruptor-pass-yield` | 203.02 | 203.01 | 198.01 | 198.01 | +0.0% | 50.3 | 50.4 | 14 | 14 |
| `disruptor-pass-block` | 252.02 | 252.01 | 247.01 | 246.01 | -0.4% | 228.9 | 226.8 | 14 | 14 |
| `disruptor-pass-own` | 198.02 | 198.01 | 193.01 | 238.01 | +23.3% | 46.3 | 58.8 | 14 | 14 |
| `disruptor-pass-multi` | 220.03 | 220.02 | 215.02 | 215.01 | -0.0% | 53.2 | 52.1 | 15 | 15 |
| `disruptor-pass-multi-block` | 274.03 | 274.02 | 269.02 | 268.01 | -0.4% | 235.4 | 231.5 | 15 | 15 |

- The crate's three strategies run the instructions they ran, on both sequencers (the
  blocking one 1 fewer): how a barrier tells its own strategies from another crate's is
  decided when the barrier is made, and its wait for a publish is a call that is not made
  while events are there.
- `disruptor-pass-own`, a strategy written in the tool: 45 instructions and about 12 cycles a
  wait more. That is the check: one call more to reach the strategy, each of its reads of a
  sequencer through the view that can only be read, and the dependent cursor read once more
  for the cut. A consumer waits once a batch, so with more than one event in a batch it is
  less an event.
- `disruptor-publish-multi`, many producers and no consumer: 10 instructions a claim more.
  Each claim now looks whether its slot's turn before is published; nothing looked before,
  which was the defect. With a consumer (`disruptor-pass-multi`) a claim is as it was.
- The cycles are the lowest of nine runs on a machine that ran other work (load average 10
  to 12). `queue-array`, whose code is the same in the four trees, read 21.2, 21.3, 21.3 and
  22.0 in the same runs, and `queue-seg` 69.0, 68.8, 69.1 and 69.4.

### Every workload on the tree with all of the above

The files of "Results here" were taken before the store, the commit and the read of
`kovan-mvcc` and before the disruptor's fixes. Every workload again on the tree as it is
(2026-12-30), kovan 0.2.6 and #53 beside it:

- `results/final-counts.csv`: `in-turn.sh` with
  `EXTRA=page-faults:u,dTLB-load-misses:u,branch-misses:u`, nine runs, the lowest of each, on
  the AMD Ryzen 7 5800H beside other work (load average 7 to 16). The instructions and the
  page faults are the tree's; the cycles are the least that machine gave in nine runs.
- `results/final-wall.csv`: `WALL=1 RUNS=15 in-turn.sh` on the second machine while it ran
  nothing else (AMD EPYC 7R13, load average 0.0), milliseconds from the start of a process to
  its end, the lowest of 15. The process alone is 4.9 of them.

Instructions and page faults with the process alone taken out; cycles and milliseconds of the
whole process:

| workload | instructions 0.2.6 | #53 | this branch | against 0.2.6 | cycles against 0.2.6 | page faults 0.2.6 | #53 | this branch | milliseconds 0.2.6 | #53 | this branch | against 0.2.6 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `none` | 632,271 | 632,257 | 628,151 | -0.7% | -2.0% | 198 | 197 | 197 | 5.03 | 4.83 | 4.88 | -3.0% |
| `idle-threads` | 481,196 | 481,196 | 481,158 | -0.0% | -2.3% | 5 | 5 | 5 | 7.28 | 7.61 | 7.38 | +1.5% |
| `pin-first` | 17,473 | 5,866 | 5,869 | -66.4% | -2.0% | 19 | 11 | 11 | 4.69 | 4.95 | 4.74 | +1.0% |
| `pin-loop` | 68,017,455 | 68,005,846 | 65,005,851 | -4.4% | -0.6% | 19 | 11 | 11 | 9.21 | 9.45 | 9.31 | +1.0% |
| `atom-load` | 62,017,527 | 62,005,920 | 62,005,934 | -0.0% | +0.9% | 19 | 11 | 11 | 11.00 | 11.03 | 11.03 | +0.3% |
| `atom-store` | 38,662,506 | 38,650,897 | 38,284,364 | -1.0% | -7.0% | 20 | 12 | 12 | 6.86 | 6.76 | 6.74 | -1.9% |
| `threads` | 538,747 | 524,287 | 524,018 | -2.7% | -16.1% | 276 | 16 | 16 | 8.11 | 7.40 | 7.45 | -8.2% |
| `map-chained` | 210,299,596 | 210,289,001 | 206,920,908 | -1.6% | -2.2% | 1,975 | 1,967 | 1,967 | 36.23 | 33.13 | 32.96 | -9.0% |
| `map-hopscotch` | 377,828,787 | 377,817,800 | 374,398,181 | -0.9% | -4.4% | 7,356 | 7,348 | 7,348 | 88.32 | 87.73 | 86.47 | -2.1% |
| `map-chained-fill` | 52,118,048 | 52,106,442 | 50,633,479 | -2.8% | -6.6% | 1,975 | 1,967 | 1,967 | 16.87 | 15.97 | 15.74 | -6.7% |
| `map-hopscotch-fill` | 156,243,336 | 156,231,732 | 153,518,061 | -1.7% | +0.1% | 7,356 | 7,348 | 7,348 | 41.47 | 41.27 | 41.30 | -0.4% |
| `map-chained-small` | 5,407,614,386 | 5,407,602,777 | 1,772,058,534 | -67.2% | -56.5% | 1,065 | 1,057 | 1,057 | 456.13 | 448.51 | 230.09 | -49.6% |
| `map-hopscotch-small` | 1,266,911,934 | 1,266,900,323 | 1,244,824,292 | -1.7% | -3.3% | 85 | 77 | 77 | 125.17 | 122.63 | 122.95 | -1.8% |
| `map-chained-small-get` | 139,430,472 | 139,418,865 | 135,783,327 | -2.6% | -4.5% | 42 | 34 | 34 | 15.70 | 15.84 | 16.08 | +2.4% |
| `map-hopscotch-small-get` | 128,216,172 | 128,204,563 | 128,182,420 | -0.0% | -4.2% | 85 | 77 | 77 | 13.86 | 13.97 | 13.73 | -1.0% |
| `queue-array` | 87,018,388 | 87,018,390 | 87,018,389 | +0.0% | +0.1% | 4 | 4 | 4 | 10.86 | 11.12 | 10.85 | -0.1% |
| `queue-seg` | 265,836,868 | 265,825,261 | 265,982,415 | +0.1% | +0.1% | 29 | 21 | 21 | 23.94 | 23.96 | 23.98 | +0.2% |
| `disruptor-publish` | 129,031,259 | 129,019,654 | 124,019,681 | -3.9% | +0.8% | 23 | 15 | 16 | 14.42 | 14.50 | 14.20 | -1.5% |
| `disruptor-publish-multi` | 135,038,187 | 135,026,579 | 140,021,987 | +3.7% | +1.3% | 24 | 16 | 17 | 15.09 | 15.03 | 15.22 | +0.9% |
| `disruptor-pass` | 198,020,420 | 198,008,812 | 193,008,837 | -2.5% | -0.3% | 21 | 13 | 14 | 18.17 | 18.28 | 18.04 | -0.7% |
| `disruptor-pass-yield` | 203,020,326 | 203,008,717 | 198,008,741 | -2.5% | +0.0% | 21 | 13 | 14 | 18.94 | 19.12 | 18.94 | +0.0% |
| `disruptor-pass-block` | 252,020,614 | 252,009,007 | 246,009,018 | -2.4% | -1.0% | 21 | 13 | 14 | 399.82 | 401.39 | 402.44 | +0.7% |
| `disruptor-pass-own` | 198,020,310 | 198,008,703 | 238,009,630 | +20.2% | +28.3% | 21 | 13 | 14 | 17.85 | 18.07 | 21.48 | +20.3% |
| `disruptor-pass-multi` | 220,027,208 | 220,015,602 | 215,011,008 | -2.3% | -2.2% | 22 | 14 | 15 | 19.44 | 19.71 | 19.27 | -0.9% |
| `disruptor-pass-multi-block` | 274,027,588 | 274,015,979 | 268,011,399 | -2.2% | +2.7% | 22 | 14 | 15 | 402.93 | 401.00 | 405.69 | +0.7% |
| `channel-unbounded` | 558,981,129 | 558,969,521 | 539,250,441 | -3.5% | -6.0% | 21 | 13 | 13 | 38.15 | 41.02 | 36.85 | -3.4% |
| `channel-bounded` | 640,419,696 | 640,408,090 | 625,180,709 | -2.4% | -4.4% | 21 | 13 | 13 | 46.75 | 47.70 | 43.76 | -6.4% |
| `stm` | 138,898,894 | 138,887,287 | 113,180,598 | -18.5% | -19.7% | 22 | 14 | 14 | 15.88 | 15.89 | 13.90 | -12.5% |
| `mvcc` | 179,863,709 | 179,852,095 | 157,547,155 | -12.4% | -18.9% | 438 | 430 | 490 | 29.48 | 29.23 | 25.98 | -11.9% |
| `mvcc-read` | 1,729,865,632 | 1,729,854,018 | 692,548,654 | -60.0% | -60.9% | 438 | 430 | 490 | 141.45 | 143.97 | 67.75 | -52.1% |
| `mvcc-serializable` | 263,643,758 | 263,632,141 | 236,101,199 | -10.4% | -16.5% | 437 | 430 | 490 | 36.89 | 36.35 | 32.50 | -11.9% |
| `mvcc-fill` | 143,069,897 | 143,058,287 | 108,082,007 | -24.5% | -40.8% | 4,133 | 4,125 | 4,712 | 27.27 | 26.85 | 22.75 | -16.6% |
| `mvcc-collect` | 184,735,513 | 184,723,728 | 161,785,774 | -12.4% | -27.6% | 4,133 | 4,125 | 4,712 | 29.72 | 29.14 | 25.98 | -12.6% |
| `mvcc-keys` | 595,320,850 | 595,309,138 | 356,157,766 | -40.2% | -61.3% | 38,833 | 38,825 | 17,856 | 252.48 | 250.44 | 106.86 | -57.7% |

Above 0.2.6:

- Instructions, four rows. `queue-array` runs 1 more of 87 million and `queue-seg` 0.05
  percent, which is the tool's source ("The numbers"). `disruptor-publish-multi` (3.7 percent:
  140 a claim where 0.2.6 runs 135) and `disruptor-pass-own` (20 percent: 238 a wait where
  0.2.6 runs 198) are the two checks of "The disruptor's waits and its claim without a
  consumer": a ring of many producers that no consumer gates, and a wait strategy that is not
  the crate's. Both were wrong without the check; the crate's own strategies and a ring with
  a consumer run fewer instructions than 0.2.6.
- Page faults, five of the six mvcc rows: a version takes 104 bytes where it took 83 ("The
  store of `kovan-mvcc`"). `mvcc-keys`, keys of one version, takes less than half. Against
  #53 the eight disruptor rows take one page fault more, and seven fewer than 0.2.6; they
  took it before the disruptor's fixes too, and where it lies was not counted by address as
  the one of "Results here" was.
- Cycles beyond half a percent, besides those two: `atom-load` (0.9 percent), `disruptor-publish`
  (0.8) and `disruptor-pass-multi-block` (2.7), each with the instructions of 0.2.6 or fewer,
  in nine runs on a machine that ran other work.
- Data TLB misses beyond 5 percent, four rows: `mvcc`, `mvcc-read` and `mvcc-serializable`
  (2,384, 2,376 and 2,579 for 1,755, 1,712 and 2,155 of 0.2.6) and `map-hopscotch-small`
  (7,268 for 4,265). The first three are this one build of the tool ("The read of
  `kovan-mvcc`"): over 36 builds of it, at four placements, they take a median of 1,730,
  1,761 and 2,370, for 1,792, 1,852 and 2,266 of 0.2.6 over 12 builds at two, the last with
  685 page faults for 634.
  `map-hopscotch-small` is not one build: over the twelve pads both trees have (three
  placements of this tree and two of 0.2.6), the fewest of nine rounds
  (`results/final-layouts.csv`, which has `map-chained` and `queue-seg` too) are 1,533,
  4,693 and 4,807 (least, median, greatest) for 0.2.6 and 4,858, 6,702 and 7,935 here, and
  run for run in turn this tree took more in 87 of 108, by 2,136 at the median, in fewer
  cycles (a median of 377.3 million for 382.7). `queue-seg` took
  more in 85 of 108 by 303, with the same fewest (758 and 760), and `map-chained` in 52 of
  108. The machine ran other work throughout, and a count there follows what the
  processor's second thread runs (the two share the TLB): one binary of 0.2.6 took 1,561 to
  77,287 in 24 runs one after another. What this tree does that loses more of the
  hopscotch workload's pages to that was not found. To be taken on a machine that runs
  nothing else and has the counters.
- Milliseconds beyond half a percent, besides those two: `idle-threads` (1.5 percent),
  `pin-first` and `pin-loop` (1.0), `map-chained-small-get` (2.4), `disruptor-pass-block` and
  `disruptor-pass-multi-block` (0.7). Each runs the instructions of 0.2.6 or fewer. The rows
  that are a percent or two above change from one build of the tool to the next: in
  `results/wall.csv`, taken two days earlier on the same machine, `pin-loop` was 0.7 percent
  below 0.2.6 and `map-chained-small-get` 1.1 below, and `map-hopscotch-small-get` 2.9 above
  where it is 1.0 below here. The process alone moves by 4 percent between the three trees.
