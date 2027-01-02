# The first use (`FirstUse.tla`)

One family of [kovan's TLA+ models](../README.md), which says how to run them. The
[reclaim family](../reclaim/README.md) takes the table and its pages as given: a thread's slots
are there when it has its ID. This family checks that the code makes them so, at its atomic
steps, when threads race their first pins.

## What is transcribed from the code

`kovan/src/slot.rs`:

- `global()`: the load of the table pointer and, null, a table built in an allocation of its own
  (`ASMRState::boxed`, zeroed, so whole when it exists), then the compare-and-swap of the pointer
  from null; the thread that loses frees its table and takes the one the pointer holds
  (`once_cell`'s `OnceBox`).
- `alloc_tid`: a released ID when the pass over the release words finds one; else the load of the
  count, the page of that ID ensured, and the compare-and-swap of the count, which failed starts
  again at the load. With no ID left the assert on the count fires.
- `ensure_page`: the load of the page word and, null, a page built in an allocation of its own
  (`SlotPage::boxed`), one slot group after the other each written where it stays
  (`SlotPage::write_inactive`), then the compare-and-swap of the page word from null; the thread
  that loses frees its page.
- `thread_slots`: a read of an ID's slot group through the table, the page word and then the
  group: a thread's read of its own group, and a retire's scan, which loads the count
  (`max_threads`) and reads the group of an ID below it.
- `release_tid`, at a thread's exit.

What is left out, and why it changes nothing: every step is sequentially consistent (the orders
are the [ordering family](../ordering/README.md)'s and Lean's `ThreadCount.lean`'s); the pass
over the release words is one step that takes a released ID or none, its grain being the reclaim
family's (`TidClaim`); what a slot group holds after its first values is the reclaim family's;
a group is written in one step, where the code writes its words one by one, in memory no other
thread reaches before the publish (`PublishedWhole` and `ReadsWhole` say so of every page a
thread can reach); a read through the table is one step, where the code loads the page word
and then reads the group: a page the table holds is never replaced or freed and its groups
stay written (`OnePagePerIndex`, `PublishedLive`, `PublishedWhole`), so the group a later
step would read is the one this step reads. That every byte of a page is written, and that a page and the table are
built without passing over the stack, are not properties of the interleaving: the tests of
`kovan/src/slot/tests.rs` check them, under Miri too.

## Properties

- `OneTable`: every thread past the table's race works on the table the pointer holds, which is
  never freed.
- `PublishedWhole`: a page the table holds has every group written.
- `PublishedLive`: a page the table holds is never freed.
- `OnePagePerIndex`: a page word is written once: the first page published at an index stays.
- `TidHasPage`: the count covers no ID whose page is not there.
- `ReadsWhole`: no read through the table, a thread's own or a scan's, finds a missing page, a
  freed page or an unwritten group.
- `OneOwner`: an ID has one owner at a time.
- `NothingLost`: with every thread at its end, no table and no page is left that nothing points
  to: each is the one the pointer or the table holds, or it was freed.
- `Fits`: every thread found an ID, so the configurations are complete for their programs.
- `Termination` (`FU_live`): scheduled fairly, every first pin, claim and exit ends.

No step waits for another thread, so every configuration checks for deadlock as well.

## Configurations and mutations

| configuration | threads, groups a page, pages, rounds | expected |
|---|---|---|
| `FU_two` | two threads, a page for every ID, four pages, two rounds | pass |
| `FU_race` | three threads, two IDs a page, two pages, one round | pass |
| `FU_reuse` | two threads, two IDs a page, three pages, three rounds | pass |
| `FU_three` | three threads, a page for every ID, three pages, one round | pass |
| `FU_live` | `FU_two`, scheduled fairly | pass, `Termination` too |
| `FU_wit_out_of_ids` | witness: two threads and one ID | `Fits` broken: the assert on the count is reached |
| `FU_wit_page_loser` | witness: two threads build a page for one index | `NoPageLoser` broken: the losing page is freed |
| `FU_wit_table_loser` | witness: two threads build a table | `NoTableLoser` broken: the losing table is freed |
| `FU_wit_reuse` | witness: an ID given back is taken again | `NoReuse` broken |
| `FU_mut_publish_first` | a page is published when it is allocated, and written after | `PublishedWhole` broken |
| `FU_mut_publish_first_read` | the same, checking the reads alone | `ReadsWhole` broken: a group is read before it is written |
| `FU_mut_count_first` | the count takes an ID before the ID's page is ensured | `TidHasPage` broken |
| `FU_mut_count_first_read` | the same, checking the reads alone | `ReadsWhole` broken: a scan finds no page |
| `FU_mut_loser_keeps` | a thread whose page lost the publish does not free it | `NothingLost` broken |
| `FU_mut_store_page` | the publish is a store, not a compare-and-swap from null | `OnePagePerIndex` broken |
| `FU_mut_free_winner` | a thread whose page lost the publish frees the page the table holds | `PublishedLive` broken |
| `FU_mut_own_table` | a thread whose table lost the publish goes on with its own | `OneTable` broken |

## Code map

| label | function | step |
|---|---|---|
| `G1`, `G2`, `G3` | `global`, `ASMRState::boxed` | the table pointer's load, the table's allocation, the compare-and-swap from null and the loser's free |
| `A1` | `alloc_tid` | the pass over the release words (`TidClaim`) |
| `F1`, `C1` | `alloc_tid` | the count's load with its assert (`TidFresh`), and its compare-and-swap (`TidFresh2`) |
| `E1`, `P1` | `ensure_page` | the page word's load, and its compare-and-swap from null with the loser's free |
| `B0`, `B1` | `SlotPage::boxed`, `SlotPage::write_inactive` | the page's allocation, and each slot group written in it |
| `U1` | `thread_slots` | a thread's read of its own slot group |
| `S1`, `S2` | `max_threads`, `thread_slots` | a scan's load of the count, and its read of a group below it |
| `R1` | `release_tid` | the ID given back |

`F2` is no step of the code: it is where `count_first` takes the ID early.

## TLC results

The run recorded in `tlc-run.txt` (every worker of a 16-thread machine for a passing
configuration, one for a violation): 17 of 17 configurations match `EXPECTED.txt`. The largest
passing one is `FU_three` (3,475,401 distinct states, 12 s); the others pass in 6 s or less, and
every witness and mutation is found in 1 s or less.
