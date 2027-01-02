# Changelog

Every change to what a public item does is listed here, under the release that makes it, with the
test that pins the new behaviour. "Changed behaviour" names the changes that keep their signature:
`cargo semver-checks` cannot see those, so a user learns of them here or not at all.

## 0.2.7

Every crate goes to 0.2.7.

### Fixed

- kovan: the first use of kovan no longer needs a large stack. The table a process makes once
  (12 KB) and each page of slot groups (32 KB, one for every 128 thread IDs) were built as values
  and moved into their boxes, so the thread that made one, at its first `pin()`, held it on its
  stack first: a first use went 203 KB deep in a debug build and 33 KB in a release build, and a
  thread with less stack than that ran off it and the process aborted. Both are built in their
  allocations now: a first use goes 5 KB deep in a debug build and under 1 KB in a release
  build (x86-64 Linux, where it ran on a thread of 16 KB and needed one of 208 KB and of 38 KB
  before). Tests:
  `kovan/src/slot/tests.rs` (`a_page_is_built_on_a_stack_no_larger_than_a_page`,
  `a_table_is_built_on_a_stack_no_larger_than_a_table`) and `kovan/tests/first_use.rs`.
- kovan: a `pin()` that found no thread ID left the thread unprotected for good. A process has
  65,536 thread IDs, a thread takes one at its first `pin()` and its exit gives it back; with
  every one in use the pin panics. When the caller caught that panic, the thread's count of live
  guards stayed raised, so every later `pin()` of the thread was taken for a nested one and
  entered no critical section: what its guards loaded could be freed while they were live. The
  count is put back, and the next `pin()` claims an ID and enters as a first pin does. Present
  since thread IDs were bounded; found by the Specular check in `autospec/kovan` (D-1). Test:
  `kovan/tests/id_exhaustion.rs` (`a_pin_that_found_no_id_leaves_the_thread_as_it_was`).
- kovan: `retire()`, `flush()` and a thread's exit no longer panic when every thread ID is in
  use. Each claimed an ID, to help the pending slow paths before it advances the epoch, and
  panicked with none left: in a retire or a flush on a thread that had never pinned, and in the
  exit of such a thread, which runs in a thread-local destructor, where the panic ended the
  process. A flush whose panic was caught also left the thread's later flushes doing nothing.
  With no ID left they now place what the thread retired and leave the epoch where it is; what
  the thread allocates is still stamped with the epoch the other threads have reached. Found by
  the same check (D-4, D-5). Tests: `kovan/tests/id_exhaustion.rs`
  (`a_retire_and_a_flush_need_no_thread_id`, `a_thread_that_retired_exits_with_no_id_left`,
  `a_retire_after_the_exit_needs_no_thread_id`,
  `a_thread_with_no_id_stamps_births_with_the_epoch_others_reached`).
- kovan: a guard that outlives its thread's exit goes on protecting. A guard kept in a
  thread-local that is destroyed after kovan's own was still live when the thread's exit ran;
  the exit left the reservation and gave the thread ID back all the same, so what the guard had
  loaded, and what it loaded from then on, could be freed while it was live. A `pin()` in a
  later thread-local destructor then opened a critical section of its own, which the drop of
  the older guard ended under it. The exit of a thread with a live guard now submits what the
  thread retired and leaves the critical section as it is; a later `pin()` nests in it, and the
  drop of the thread's last guard ends it and gives the ID back. The same holds for a guard that
  a destructor run by the exit takes and keeps or never drops, where the exit used to give the
  ID back under it. Present since guards could be kept in thread-locals; found by the same check
  (D-2, D-3). Tests: `kovan/tests/guard_outlives_exit.rs`, `kovan/src/guard/tests/held.rs`,
  `kovan/tests/id_exhaustion.rs`
  (`a_guard_forgotten_inside_the_exit_of_a_thread_with_no_id_keeps_its_section`).
- kovan: a destructor that drops its thread's last guard inside a `retire()` or a `flush()` of
  that thread, in a critical section that began after the thread's exit, no longer gives the
  thread ID back under the call that is still running with it. The critical section ends there
  as before, and the ID is given back when the call is done. Tests:
  `kovan/src/guard/tests/held.rs` (`a_last_guard_dropped_inside_a_flush_leaves_the_exit_to_its_end`,
  `a_last_guard_dropped_inside_a_retire_leaves_the_exit_to_its_end`).
- kovan: a claim of a thread ID no longer gives up after one pass over the released IDs. Once
  all 65,536 IDs had been handed out a claim made one pass; when another thread took the ID the
  pass had seen, and a third thread gave its own back into a part the pass was already past,
  the claim found nothing and `pin()` panicked with an ID free. The pass is now repeated while
  other threads take what it saw, and the claim gives up only after a pass that found no
  released ID at all. That is exact while the released IDs share one word of 64 IDs. Across
  words a pass is not a snapshot: finding none with an ID free still takes, within that one
  pass, a release behind it and as many claims by other threads ahead of it as IDs were free
  when it began. While an ID never handed out is left, nothing changes. Found by the model
  checker of the same check (D-6). Tests: `kovan/src/slot/tests/claim.rs`.
- kovan: with every thread ID in use, a store into an `Atom` on a thread that had none leaked the
  value it was given. `Atom::store`, `Atom::swap` and `AtomOption::store_some` moved the value
  into a node and then panicked in their `pin()`, with the node never freed. They pin first now,
  and the value is dropped as the panic unwinds. `Atom::into_inner` pinned too, though it owns
  the atom alone, and so panicked there: it reads without a pin, as the drops of `Atom` and
  `AtomOption` do, and needs no thread ID. Test: `kovan/tests/id_exhaustion.rs`
  (`an_atom_needs_a_thread_id_only_to_enter_a_section`).
- kovan-stm: dropping a transactional variable on a thread with no thread ID left panicked. The
  drop pinned to read the variable's value, which it owns alone; it reads through its exclusive
  access now (`Atomic::load_mut`) and needs no thread ID. Test: `kovan-stm/tests/no_id.rs`.
- kovan: `drop_node` left the node allocated when its value's destructor panicked: the drop of
  an `Atom` or an `AtomOption`, of a `NodeBox`, the node a lost `Atom::rcu` round discards and,
  under `recycle`, every retired node whose destructor panics lost its block. The node is freed
  while the panic unwinds, and the fields after the one that panicked are dropped. Test:
  `kovan/tests/node.rs` (`a_node_whose_destructor_panics_is_freed`).
- kovan-queue: with every thread ID in use, dropping a `SegQueue` on a thread that had none
  panicked, and the values still in it and its segments were leaked. The drop owns the queue
  alone and reads it without a pin now, so it needs no thread ID. Test:
  `kovan-queue/tests/no_id.rs` (`a_seg_queue_with_no_id_left`).
- kovan-queue: with every thread ID in use, a publish on a thread that had none claimed its
  sequence and then panicked in its `pin()`. With a single producer the next publish handed the
  handlers a slot that nobody wrote; with many producers no handler got past the lost sequence,
  and the producer's drop did not return. Both sequencers pin before they claim now, and read
  the gating sequences under that pin: nothing is claimed, the closure is dropped unrun and the
  panic continues. Tests: `kovan-queue/tests/no_id.rs` (`a_single_producer_with_no_id_left`,
  `a_multi_producer_with_no_id_left`).
- kovan-queue: when a value's destructor panicked while an `ArrayQueue` or a `SegQueue` was
  dropped, the values behind it were never dropped, and a `SegQueue` also leaked its segments.
  They are dropped once each and the memory is freed now, and the panic continues; a second
  panic during it aborts, as in `std`. Test: `kovan-queue/tests/drop_panic.rs`.
- kovan-channel: dropping a channel needs no thread ID. The drops of a channel and of its wait
  lists pinned, and so did the drop of the last receiver when it emptied the queue, so with every
  thread ID in use a channel dropped on a thread that had none panicked. They read without a pin
  now, and the last handle to an unbounded channel drops what is queued along with the channel.
  A drop that has a waiter to wake, or empties a queue that senders still hold, still pins, and
  the crate docs name these drops ("Drops and thread IDs"). Test:
  `kovan-channel/tests/no_id.rs` (`a_channel_needs_no_thread_id_to_be_dropped`).
- kovan-channel: with every thread ID in use, a send on a thread that had none lost more than
  the send. An unbounded send leaked its value, a bounded send and `send_async` kept their slot
  reserved, so the channel held one value less for good (a rendezvous channel none at all), and
  `register_signal` or a send that had to wait left an entry counted and never freed. They pin
  before they take anything now: the value is dropped as the panic unwinds and the channel is as
  it was. Test: `kovan-channel/tests/no_id.rs`
  (`an_operation_with_no_thread_id_changes_nothing`).
- kovan-channel: a `send_async` on a bounded channel could wait with room left. A send whose
  reservation was taken by another sender twice within one poll went to wait, and only a
  receive wakes a waiting sender: three sends into room for three, received once all three
  were done, could wait for good. A reservation that is lost is now made again while there is
  room, and only a full channel sends the future to wait. In 0.2.6 as well. Test:
  `kovan-channel/tests/shuttle_channel.rs`
  (`shuttle_channel_send_async_with_room_does_not_wait`), which ends in a deadlock on the code
  before the change.
- kovan-channel: a send on a rendezvous channel (`bounded(0)`) could stay waiting after a
  receiver had taken its value. A receive woke one waiting send, the oldest; with two sends
  under way that one could be the other send, whose value was not the one taken: it went back
  to wait and the send whose value was taken slept until another receive or a disconnect. A
  send now waits under its own number, and a receive wakes the send whose value it counts as
  taken, and no other. `send_async` on such a channel had the same wait. In 0.2.6 as well. Tests:
  `kovan-channel/tests/shuttle_channel.rs`
  (`shuttle_channel_every_rendezvous_send_returns_once_its_value_is_taken`, the same for
  `send_async` and beside a sender of two values), which end in a deadlock on the code before
  the change.
- kovan-channel: a task that awaits `recv_async` or `send_async` and is polled with another
  waker (a future moved to another task, a combinator that makes a waker for each poll) could
  miss its wakeup. A send or a receive that came between the start of that poll and the moment
  it stored its waker woke the waker of the earlier poll and took the wait off the list; the
  poll went on as if it were still registered, and later sends woke nobody. A poll now looks at
  its signal again once its waker is stored, and wakes that waker when the wakeup went to an
  earlier one: the task is polled again and registers anew. In 0.2.6 as well. Tests:
  `kovan-channel/src/waitlist.rs`
  (`a_wakeup_that_went_to_an_earlier_waker_wakes_the_new_one`, the same with a ticket,
  `a_wait_that_ends_after_a_wakeup_to_an_earlier_waker_passes_it_on`,
  `a_new_waker_on_a_waiting_entry_is_the_one_woken`) and `kovan-channel/tests/shuttle_channel.rs`
  (`shuttle_channel_a_receive_polled_with_another_waker_is_woken_by_the_next_value`), which
  ends in a deadlock on the code before the change.
- kovan-channel: a timeout written as an arm of a `select!` (`_ = after(limit) => ..`) ends it
  at its time. A `select!` that waits wrote an arm's channel expression out at each of its
  steps, so an expression that makes a channel made a new one each time: the `after` it waited
  for was never the one it tried, and with nothing on the other arms the `select!` did not
  return. It makes each arm's channel once now, before its first try (see "Changed
  behaviour"). In 0.2.6 as well. Tests: `kovan-channel/tests/select_arms.rs`; property:
  `pbt/ephyra/tests/select.rs` (`a_select_makes_each_arm_channel_once`).
- kovan-channel: with two receivers of one `after` channel, the one that did not get the
  message could wait for good, on a channel that answered `is_disconnected() == true`. A
  receive that found the message not yet due asked whether the channel was over and then, with
  a second read, when the message was due; a message that came due and was taken between the
  two reads read as one that never comes: `recv` parked with no time to wake at, `recv_async`
  stayed pending with no timer set, and `select!` waited for a wakeup nobody sends. One read
  now answers both, and `select!` reads the due times before its last look at the channels.
  In 0.2.6 as well. Tests: `kovan-channel/tests/clock_taken.rs`
  (`a_recv_returns_once_another_receiver_took_the_message`, the same for `recv_async` and
  `select!`, and, in the build without `std`,
  `a_receive_finds_the_end_wherever_another_receiver_takes_the_message`).
- kovan-channel: a task that awaits a channel of `after` or `tick` on a runtime's timer
  (`set_timer`) and is polled with another waker before the message is due was never woken.
  The future remembered the due time it had handed the timer and not the waker, so a poll with
  another waker handed the timer nothing, and the timer woke the waker of the first poll. It
  remembers which waker went with the due time now, and hands the timer the waker of a poll
  that brings another. In 0.2.6 as well. Test: `kovan-channel/tests/timer_new_waker.rs`
  (`a_clock_receive_is_woken_through_the_waker_of_its_latest_poll`).
- kovan-channel: a bounded channel kept the values queued in it when its last receiver was
  dropped, until its last sender was dropped too; an unbounded channel dropped them with the
  receiver. A request queued for a server that had gone kept the sender of its answer alive,
  and its client waited for an answer that could not come. The last receiver of a bounded
  channel now drops what is queued, as the unbounded one does (see "Changed behaviour"). On a
  rendezvous channel that is the value of a send that waits. In 0.2.6 as well. Tests:
  `kovan-channel/tests/ownership.rs`
  (`a_bounded_channel_drops_what_is_queued_with_its_last_receiver`,
  `a_rendezvous_drops_a_parked_value_with_its_last_receiver`,
  `a_client_whose_server_is_gone_is_not_left_waiting`).
- kovan-channel: a value whose destructor panics no longer keeps the values after it in the
  channel. A channel's drop stopped at it and leaked every value still queued, the drop of the
  last receiver left them queued while a sender lived, and a wait list's drop left the waiters
  after a panicking one. Each drops the rest now, once, frees the memory and lets the panic go
  on. Tests: `kovan-channel/tests/ownership.rs`
  (`a_channel_whose_value_panics_on_drop_drops_the_rest`,
  `a_waiter_that_panics_on_drop_leaves_the_others_dropped`,
  `a_rendezvous_drops_a_parked_value_that_panics`).
- kovan-queue: a ring, a sequencer or an `ArrayQueue` asked for more slots than the largest
  power of two a `usize` holds panics where it is made, naming the size. In a release build
  the rounding wrapped to 0: a ring with no slot whose first publish never returned or wrote
  outside of the ring, and an array queue whose push panicked. In 0.2.6 as well. Test:
  `kovan-queue/tests/disruptor_sizes.rs`
  (`a_size_no_power_of_two_holds_is_refused_where_it_is_given`).
- kovan-queue: `ArrayQueue::is_full` no longer answers `true` for a queue that was not full at
  any moment of the call. It read the head before the tail, and a pop and a push between the
  two reads put the tail one lap ahead of the head it had read. It reads the tail first: the
  same two loads. In 0.2.6 as well. Test: `kovan-queue/tests/shuttle_array_queue.rs`
  (`shuttle_array_queue_is_full_answers_no_for_a_queue_that_never_was`).
- kovan-queue: a `Disruptor::start` or `start_with` that panics half way ends the consumers it
  had started. They were left running for the rest of the process, each on a whole processor
  with the default wait strategy, when the system refused a thread, the program's `spawn`
  failed, or the starting thread got no thread ID. The producer is now made before the first
  consumer is started, so the unwinding alerts and joins them, and the step that needs a thread
  ID comes before any consumer runs. In 0.2.6 as well. Tests:
  `kovan-queue/tests/disruptor_start_with.rs`
  (`a_start_that_panics_half_way_ends_the_tasks_it_started`) and `kovan-queue/tests/no_id.rs`.
- kovan-queue: a handler that panics stops its disruptor. The panic ended the handler's
  consumer and nothing else heard of it: once the ring was full, `publish` waited for that
  consumer for good, and the drop of the `Producer` returned as if nothing had happened. Now a
  `publish` that finds the ring full panics, and the drop of a producer made by
  `Disruptor::start` panics with the handler's own panic once it has joined every consumer
  (not while its thread unwinds already). With `start_with` the panic leaves the closure the
  program spawned. A `publish` that finds room does nothing more than before. A processor that
  the program runs itself with `BatchEventProcessor::run` is as it was: the program may run it
  again, and a producer that waits for it waits on. In 0.2.6 as well. Tests: `kovan-queue/tests/disruptor_handler_panic.rs`.
- kovan-queue: with the many-producer sequencer, an alerted consumer stops behind a sequence
  that was claimed and never published. It was told that events were left, found none it could
  read and asked again for good, so the drop of a `Producer` that joins its consumers did not
  return. An alerted consumer that is given nothing to read now looks whether the next sequence
  is published, and stops if it is not. In 0.2.6 as well. Tests:
  `kovan-queue/tests/disruptor_shutdown.rs`
  (`an_alerted_consumer_stops_behind_a_sequence_that_is_never_published`, and its control).
- kovan-queue: a wait strategy of the program's own can no longer make a handler read an event
  while it is written. `WaitStrategy` is a safe trait, and with one producer a consumer read
  every slot up to the strategy's answer: one sequence too many, an ordinary off-by-one, was a
  data race in a program without `unsafe`, and a strategy could also publish through the
  sequencer it is handed. A barrier now takes the answer of the crate's three strategies as it
  is and checks any other: the answer is cut at the dependent sequencer's cursor, read after
  it, and the sequencers such a strategy is handed can only be read. The crate's own strategies
  run the instructions they ran. In 0.2.6 as well. Tests:
  `kovan-queue/tests/disruptor_wait.rs` (`an_answer_that_is_too_high_is_cut_at_the_cursor`,
  `an_answer_that_is_too_high_is_cut_at_the_consumer_in_front`,
  `no_handler_gets_an_event_that_is_still_written`,
  `a_strategy_can_only_read_the_sequencers_it_is_handed`); model:
  `proofs/tla/disruptor` (`DR_over_answer`, `DR_mut_answer_trusted`).
- kovan-queue: a consumer of `BlockingWaitStrategy` behind another consumer (the raw types)
  gets an event as soon as the one in front is done with it. It slept on the sequence of the
  consumer in front, which nobody signals, until the next publish, and once the ring was full
  there was none: the pipeline stood still. The strategy sleeps on the ring's cursor now, and
  then looks for the consumer in front with a yield between two looks. In 0.2.6 as well.
  Tests: `kovan-queue/tests/disruptor_wait.rs`
  (`a_blocking_consumer_behind_another_gets_what_the_other_is_done_with`,
  `an_alerted_blocking_consumer_behind_another_stops_while_the_other_is_at_work`); model:
  `DR_chain_block`, `DR_live_chain_block`, `DR_mut_sleep_on_dependent`.
- kovan-queue: with the many-producer sequencer, a consumer of `BlockingWaitStrategy` sleeps
  while its next event is claimed and still written. It asked again at full speed until the
  publish, a whole processor for as long as the publishing closure took. A barrier that has
  nothing to hand on now waits the strategy's way for that publish or an alert: the blocking
  strategy sleeps, the yielding one yields every hundredth look (it never yielded there, which
  without `std` and with one thread of control left the producer no turn), the busy-spin one is
  asked again as before. In 0.2.6 as well. Tests: `kovan-queue/tests/disruptor_wait.rs`
  (`a_blocking_consumer_sleeps_while_its_event_is_written`) and, without `std`,
  `kovan-queue/tests/wait_hook.rs`; model: `BlockingSleeps`, `DR_mut_block_asks_again`.
- kovan-queue: in a ring of the many-producer sequencer that no consumer gates (the raw types),
  a claim waits for the publish of its slot's turn before. Every claim passed at once, so two
  producers a turn of the ring apart were handed one slot and both wrote it. A ring with a
  consumer registered claims as it did. In 0.2.6 as well. Tests:
  `kovan-queue/tests/disruptor_no_consumer.rs` and, without `std`,
  `kovan-queue/tests/wait_hook.rs`; model: `DR_ungated`, `DR_mut_ungated_passes`.
- kovan-map: the claim of a slot in `HopscotchMap` acquires as well as releases. By the rules
  of the language a `get` could miss a key that was in the map throughout, when the slot the
  key had moved out of was taken by a `compute` during the lookup: the compute fills its slot
  with a plain store, and its claim had not acquired the move that emptied the slot. By
  reasoning on their memory models, not by a run, x86-64, ARMv8, RISC-V and POWER do not show
  this for the instructions the old order compiled to; on x86-64 the instruction is the same.
  In 0.2.6 as well. Shown under Miri by `autospec/kovan-map/repro/gated/run.sh`.
- kovan-map: what a map drops, it drops with no writer guard and no resize latch held, so a
  destructor of a key or a value may write to the map it was in. Before, such a destructor
  waited for a guard or the latch its own thread held, and the call never returned. In
  `HopscotchMap`: the key and value of an `insert_if_absent` or `get_or_insert` that lost its
  key to another call, and those of an `insert`, `insert_if_absent` or `get_or_insert` whose
  key's `==` panics in the scan under the guard (they are dropped as the panic unwinds, after
  the guard); the copies of a resize that did not fit (an entry is now cloned only
  once a slot for it is found, and a table that did not fit is freed when the resize ends,
  where it was freed at once) and of a resize whose clone panics; and the entry an `insert`,
  `replace_if` or `compute` replaced is retired after the guard. In `HashMap`: a resize and a
  `clear` let the latch go before they retire the old table and drop their guard, and the
  copies of a migration whose clone panics are freed after the latch. In 0.2.6 as well.
  Tests: `kovan-map/tests/drops_after_the_guard.rs`,
  `kovan-map/tests/chained_frees_after_the_latch.rs`.
- kovan-map: a resize asked for a table that has been replaced since is given up. A write
  works out the capacity it asks for from the table it wrote to and asks once its guard is
  released; when other writes had grown the table further in between, an insert's late
  request for twice the buckets it saw replaced the table by a smaller one (every entry kept,
  the copies down and back up wasted). Both maps. In 0.2.6 as well. Test:
  `kovan-map/tests/late_resize.rs`; in the model, `HS_late_grow` and `HS_mut_late_resize`.
- kovan-map: an insert into a full neighborhood of `HopscotchMap` no longer waits for the
  closure of a `compute` of another home. The slot a `compute` of an absent key keeps for its
  answer was taken for a free one by the insert's displacement, which could not link into
  it and started over for as long as the closure ran. The displacement now passes that slot
  and moves an entry further on; it still waits when no other entry can move, which
  `compute`'s documentation now says. In 0.2.6 as well. Test:
  `an_insert_moves_an_entry_past_a_slot_a_compute_of_another_home_reserved`; in the model,
  `HS_live_beside_compute` and `HS_mut_move_takes_reserved`.
- kovan-map: a map asked for more buckets than the largest power of two a `usize` holds
  panics, naming the capacity. In a release build the rounding wrapped to 0 and
  `with_capacity` returned a map of 64 buckets. In 0.2.6 as well. Test:
  `kovan-map/tests/capacity.rs`.
- kovan-map: `get_or_insert` of the chained `HashMap` clones the value before it links the
  value's node. It cloned out of the node after the link, when another thread may already have
  removed and retired the node, and the guard of the call that linked it did not always cover
  it (a node allocated after a retire of the same walk is born later than the guard's epoch).
  A clone that panicked there also left an entry in the map that `len` and `is_empty` did not
  count. Now the node is not read once it is linked, and a clone that panics leaves the key
  absent. A call that loses the key to another call after its clone drops that clone and
  clones the value it finds. In 0.2.6 as well. Tests: `kovan-map/tests/get_or_insert_test.rs`
  (`the_chained_map_clones_its_answer_before_the_key_is_there`,
  `a_clone_that_panics_in_the_chained_map_leaves_the_key_absent`).
- kovan-map: while a `clear` of a `HopscotchMap` runs, a walk no longer yields a key that a
  `get` before it did not find. The clear took a home's hop bits with the home's own slot, up
  to 31 slots before it emptied the last slot of that home's entries. It takes them once that
  last slot is emptied: the same loop and the same writes. In 0.2.6 as well. Test:
  `kovan-map/tests/clear_walk.rs`.
- kovan-map: the chained `HashMap` is invariant in its key and value types. It was covariant
  although a value goes in through `&self`, so safe code could take a
  `&HashMap<K, for<'a> fn(&'a str)>` for a `&HashMap<K, fn(&'static str)>`, put a function of
  static strings in, and call it through the map with a string that is freed afterwards. The
  compiler refuses that conversion now, as it always did for `HopscotchMap`. In 0.2.6 as well.
  Tests: the two programs on `Invariant` in `kovan-map/src/hashmap.rs`.
- kovan-map: dropping a map needs no thread ID. The drop of `HashMap` and of `HopscotchMap`, and
  the destructor of a table a resize replaced, pinned to read their own pointers, so with every
  thread ID in use a drop on a thread that held none panicked and left the map's entries
  allocated. They read through exclusive access now (`kovan::Atomic::load_mut`). Tests:
  `kovan-map/tests/no_id.rs`.
- kovan-map: a `clear` or a resize that found no thread ID no longer blocks later writes. `clear`
  of both maps, and the resize a write starts, took the resize latch and then pinned: the pin
  panicked, the latch stayed taken, and a later `clear` or write waited for good. The latch is let
  go now when what was done under it panics, so an operation that panics for want of an ID leaves
  the map as it was. Tests:
  `kovan-map/tests/no_id.rs`, `kovan-map/src/hashmap/tests.rs` and
  `kovan-map/src/hopscotch/tests.rs` (`a_resize_with_no_thread_id_leaves_the_latch_free`).
- kovan-map: a key or value whose destructor panics while its map is dropped no longer leaks the
  rest. The drop of either map, of a table a resize replaced and of an owning iterator stopped at
  the panic and left the entries past it and the table allocated. The others are dropped now,
  each once, the memory is freed and the panic goes on to the caller. Tests:
  `kovan-map/tests/drop_panic.rs`.
- kovan-map: `into_iter` of either map needs no thread ID. It pinned after it had taken the map
  apart, so with every thread ID in use on a thread that held none it panicked and left the map's
  entries and table allocated. The owning iterators read through exclusive access now and hold no
  guard. Test: `kovan-map/tests/no_id.rs`.
- kovan-stm: a destructor that ran a transaction could hang its thread and every transaction on
  the variables of a commit. A commit retired the value it replaced before it unlocked the
  variable, with the variables after it locked too; kovan may run destructors inside that
  retire, and a transaction of a destructor on one of them retried for good. A commit now
  publishes and unlocks every variable first, and retires what it replaced after. Present in
  0.2.6. Tests: `kovan-stm/tests/commit_order.rs`
  (`a_destructor_that_runs_a_transaction_ends`,
  `a_retire_of_a_commit_finds_every_variable_published_and_unlocked`).
- kovan-stm: a commit or rollback hook that panicked dropped the hooks registered after it
  without running them. They run now, each once, and then the panic goes on; a second hook that
  panics aborts the process. Present in 0.2.6. Tests: `kovan-stm/tests/hooks.rs`.
- kovan-stm: a rollback hook that panicked leaked the error the closure had answered. The
  transaction is now rolled back before the error is returned, so the panic drops it. Present
  in 0.2.6. Test: `rollback_hooks_after_one_that_panics_run` under the AddressSanitizer job.
- kovan-stm: a variable used through two `Stm` engines (two `Stm::new()`, or one beside the
  global `STM` of the free functions) could lose a store, show a transaction a torn state, or
  keep a lone transaction from ever committing. Each engine had its own version clock and a
  variable's version does not say whose it is. There is one clock for the process now, and no
  signature changes. The commits of different engines now move one shared word. Present in
  0.2.6. Tests: `kovan-stm/tests/engines.rs`.
- kovan-mvcc: a Serializable transaction could commit over a stale read. Its validation
  looked at the records of each key it read and not at the key's lock, so it missed a writer
  that had its `commit_ts` and had not written its record yet: a writer of a weaker level,
  which did not take the commit mutex, or one of another `KovanMVCC` over the same storage. The
  validation looks at the lock first now, then at the holder's `commit_ts`, then at the
  records, for writers of every level. Present in 0.2.6; found by the Specular check in
  `autospec/kovan-mvcc` (D-3). Tests: `kovan-mvcc/tests/commit_order.rs`
  (`a_writer_without_its_record_is_seen_by_its_lock`, `a_lock_of_another_database_refuses`),
  `kovan-mvcc/tests/shuttle_commit.rs`, and the property
  `histories_on_several_threads_have_a_serial_order` of `pbt/ephyra/tests/mvcc_threads.rs`.
- kovan-mvcc: a panic of the program's storage or timestamp oracle inside `commit` left the
  transaction's locks for good, with half of the commit readable and collection stopped below
  it. The drop that follows such a panic now finishes the commit: with the primary key's record
  written the other keys are committed too, without it every key is rolled back, and the
  transaction leaves both registries either way. A storage that panics again inside that drop
  no longer ends the process: the first panic reaches the caller. Present in 0.2.6; found by
  the same check (D-1). Tests: `kovan-mvcc/tests/commit_panics.rs`.
- kovan-mvcc: a panic of the oracle inside `begin` left the transaction registered, which held
  `gc_watermark` back for good. The entry goes when the panic unwinds. Present in 0.2.6; found
  by the same check (D-2). Test: `a_begin_whose_oracle_panics_leaves_no_entry`.
- kovan-mvcc: a `commit` of a transaction that wrote nothing kept it in the in-flight write
  registry of a program that registered it there. Every commit leaves the registry now, a
  refused one too; with external apply a committed writer stays until `mark_txn_applied`, as
  before. Present in 0.2.6; found by the same check (D-5). Test: `a_commit_ends_its_writer` of
  `kovan-mvcc/tests/commit_order.rs`.
- kovan-mvcc: `LockTable::try_lock` and `InMemoryStorage::put_lock`, called by a transaction
  for a key it held, looked the lock up and then put the new record with a plain insert. A
  lock released between the two (by `unlock` or `delete_lock`, which any caller may use) and
  taken by another transaction was overwritten, and both transactions had been answered
  `Ok`. The record now goes over the transaction's own lock only: taken by another, the key
  answers `LockConflict`; released and free, it is claimed again. A first lock of a key, which
  is all a commit does, runs 10 instructions fewer, the second write being out of line
  (`tools/perf-ab/README.md`, "The lock of `kovan-mvcc`, taken a second time"). Present in
  0.2.6; found by the same check (D-6). Tests: `shuttle_a_second_lock_overwrites_no_other_*`
  of `kovan-mvcc/tests/shuttle_lock_table.rs` and the unit tests of `lock_table.rs`; model:
  `proofs/tla/mvcc/Locks.tla`.
- kovan-mvcc: the docs of `mark_txn_applied` said it does nothing without `external_apply`
  (it removes the transaction's in-flight registration in either mode), and those of
  `safe_read_ts` named an `is_empty` check the function does not make. Both sentences now say
  what the code does. Found by the same check (D-10).
- kovan-mvcc: a transaction that was committed or dropped on a thread with no kovan thread ID
  (all 65,536 in use) stayed in the active registry for good, and `gc_watermark()` never
  passed its `start_ts` again. Its end takes its entry out with a call of the map, which pins
  and so panics there. The unwinding now marks the transaction's own word as ended, which
  needs no thread ID: no watermark counts a marked entry, and the registry's next walk
  (`gc_watermark`, `min_active_ts`, `min_active_ts_bounded`, `len`, `is_empty`) takes it out.
  The other half of the finding, a process that ended there, went with the map's drop that
  needs no thread ID (above). Present in 0.2.6; found by the same check (D-11). Tests:
  `kovan-mvcc/tests/no_id.rs` and the unit tests of `percolator/registry.rs`; model:
  `proofs/tla/mvcc/Ended.tla`.
- kovan-mvcc: a transaction that a collection did not wait for (one
  `min_active_ts_bounded` left out, or one below a watermark of the program's own) read
  `Ok(None)` for a key that had a value in its snapshot, once the collection had taken that
  version. Such a read now answers `MvccError::StorageError`, "the versions of key ... were
  collected; begin the transaction again". A key's chain keeps the greatest `commit_ts` a
  collection kept with records under it (its floor, raised before the cut), and a read that
  finds no commit looks at it after its walk. A read that finds its version, and every read
  under a collection at `gc_watermark()`, answers as before. The storage's reads walk the
  key's chain after the map's lookup, not inside it: a transaction's read runs 13
  instructions fewer and `read_committed` 8 fewer (`tools/perf-ab/README.md`).
  New: `Storage::gc_floor`, a provided method (`None` for a storage that does not say), which
  the provided `read_committed` asks too. Present in 0.2.6; found by the same check (D-8).
  Tests: `kovan-mvcc/tests/collected_snapshot.rs`, `tests/version_store.rs`,
  `tests/shuttle_read_at.rs`; model: `NoSilentMiss` and `NoFalseAlarm` of `Versions.tla`,
  the watermark `"any"` of `Mvcc.tla`.
- kovan-mvcc: a Serializable commit no longer answers `SerializationFailure` for a key it read
  that another transaction committed for the first time after it took its `commit_ts`. 0.2.6
  refused every key committed after the transaction's `start_ts`. The validation of this
  release passes a commit above `commit_ts`, and as first written it still refused a key whose
  every commit was above it, since a collection might have taken an older one. It now asks
  the key's floor (`Storage::gc_floor`) after that
  look: 0 says that no collection took a record of the key, and the key is good. Under another
  floor, which takes a collection above the `commit_ts` of an open transaction (one
  `gc_watermark()` never asks for), and over a storage that names no floor, the commit is
  refused as before; a storage that wraps another forwards `gc_floor` to it. The second
  look and the floor's question are a function of their own, out of line: a commit runs 1
  instruction fewer than before the change and a Serializable commit 13 fewer
  (`tools/perf-ab/README.md`). Tests:
  `kovan-mvcc/tests/commit_order.rs`; model: `RefusedExactly`, `MV_mut_none_refused`,
  `MV_mut_floor_ignored`, `MV_mut_floor_before_look`; Lean: `ssi_floor_sound`,
  `ssiConflictFloor_exact`.
- kovan-mvcc: with writers registered in flight (external apply), a collection at
  `gc_watermark()` took the version a reader needed at the horizon `safe_read_ts` had given
  it: the reader read `Ok(None)` for a key that had a value there. The watermark waited for
  the reader's own registration, at its `start_ts`, which is above the horizon, and for no
  writer in flight. A transaction now asks through `Txn::safe_read_ts`, which holds every
  answer until the transaction ends: its word carries the least of them, and a 0 while it
  asks. Once a writer was registered in flight, `gc_watermark()` is also at or below the
  `start_ts` of every writer in flight and every answer held, by a walk of the writers and a
  second walk of the active registry. The model showed that no two of the three walks are
  enough, with external apply or without it. `KovanMVCC::safe_read_ts` stays and answers as
  before; its answer is held only while the writer above it is in flight. Present in 0.2.6;
  found by the same check (D-4). Counted (`tools/perf-ab/README.md`, "The watermark and the
  read horizon of `kovan-mvcc`"): `gc_watermark()` of a program that never registers a
  writer in flight runs 3,482 instructions beside four open transactions where it ran 3,740,
  and with a writer in flight 10,193; `KovanMVCC::safe_read_ts` runs what it ran, and
  `Txn::safe_read_ts` 7 more. Tests: `kovan-mvcc/tests/held_horizon.rs`,
  `tests/shuttle_horizon.rs`, the unit tests of `percolator/horizon_tests.rs` and the
  property `a_transaction_reads_at_every_horizon_it_was_answered`; model: `PinnedRead` with
  the `MV_pin*`, `MV_mut_pin_*` and `MV_mut_gc_*` configurations of `Mvcc.tla`; Lean:
  `holds_le_answer`, `under_keeps_held_read`, `under_keeps_read_below_writer`.
- kovan-mvcc: the Rollback record a refused Serializable commit left under each key it wrote
  was never collected while it was above the key's latest commit, and every read of the key
  walked those records. A refused commit writes no record now and leaves nothing behind.
  Present in 0.2.6; found by the same check (D-7). Test: `a_refused_commit_leaves_nothing`.

### Added

- kovan builds without the standard library, for targets that have none: the new feature
  `no-std`, with the default features off (`default-features = false, features = ["no-std"]`).
  `std` stays on by default and wins: a manifest that only turns the default features off, and
  a program in which any crate turns `std` on, get the build with the standard library, so
  every manifest written for 0.2.6 builds as it did. `std` gave kovan a place for each thread's state and the moment a thread ends; without it
  the program gives both: a `kovan::Local` a thread, named once with `kovan::local!(unsafe <an
  expression that gives the calling thread's Local>)`, and a call of `kovan::Local::exit()`
  before a thread ends. A program with one thread turns the new feature `single-thread` on and
  writes neither. With `std` the same lines build and name nothing, and `Local::exit()` does
  nothing, so one source serves both. A program without the line does not link (the symbol
  `_kovan_local` is missing). Once `Local::exit()` has ended, the `Local` is as a new one and
  may serve the next thread (a kernel that reuses a task's slot); a thread that calls kovan
  again after its exit calls `Local::exit()` again before it ends. Without `std` a destructor
  that panics while kovan frees its value ends the program, and the `recycle` feature is not
  available. A process's first `pin()` takes
  17,213 instructions in the `single-thread` build and 17,659 in the `std` build (the whole
  process, the C library's part included, counted by callgrind on x86-64 Linux); the `std`
  build's own counts are unchanged. Tests: the crate's whole suite runs through the
  std-free paths (`.github/workflows/no-std.sh`), and `kovan/tests/local.rs`,
  `kovan/tests/local_std.rs`, `kovan/tests/single_thread.rs`, `kovan/tests/destructor_panic.rs`,
  `kovan/src/guard/tests/local.rs`.
- kovan: `kovan::yield_now()`, what a thread runs while it waits for another thread: the
  operating system's yield with `std`, and without it the function named in the program's
  `kovan::local!` line after `yield:`, or a spin hint. Test: `kovan/tests/local.rs`
  (`a_wait_runs_the_function_named_after_yield`).
- kovan: `kovan::AtomicU64` and `kovan::AtomicI64`, the standard library's types where the target
  has 64-bit atomics and `portable-atomic`'s elsewhere, so that kovan builds for 32-bit microcontrollers
  (`thumbv7em-none-eabihf` in CI). An operation takes a lock inside `portable-atomic` there.
- kovan: `Atomic::load_mut()`, the pointer an `Atomic` holds, read through `&mut self`: no guard,
  so no `pin()` and no thread ID. For a destructor and for a method that consumes its structure,
  which own it alone. Tests: its doc test, and `kovan/tests/id_exhaustion.rs`.
- kovan: `Atom::load_with(&guard)`, the value of an `Atom` read under a guard the caller holds,
  with no pin of its own: for a caller that has to be inside its critical section before a step
  it cannot take back. Tests: its doc test, and `kovan/tests/atom.rs`
  (`atom_load_with_reads_under_the_callers_guard`).
- kovan-map builds without the standard library (the new `no-std` feature, with the default
  features off), with an allocator.
  `HashMap::new`/`with_capacity` and `HopscotchMap::new`/`with_capacity`, which needed `std`, are
  there too, with the same hashing. A wait for another thread calls `kovan::yield_now()`, and the
  program names each thread's state with `kovan::local!`. The `shuttle` and `recycle` features
  turn `std` on. With `std` nothing changes. Tests: the crate's suite runs with
  `--no-default-features --features no-std`, and `a_pause_runs_the_wait_hook_once`,
  `a_backoff_runs_the_wait_hook_once` and `the_built_in_hasher_is_fold_hash_with_its_fixed_seed`.
- kovan-mvcc: `Storage::read_committed(key, ts)`, what is committed under a key at a
  timestamp in one call. It is a provided method (the latest commit, then its data), so a
  storage written for 0.2.6 builds as it did; `InMemoryStorage` answers it with one lookup of
  the key, and `Txn::read` calls it. A storage that answers a Rollback record as the latest
  commit gets `MvccError::StorageError` from it, where `Txn::read` panicked.
- kovan-mvcc: `Txn::safe_read_ts(&mut self)`, the timestamp the transaction's snapshot reads
  may use while writers are in flight: `KovanMVCC::safe_read_ts` of its `start_ts`, held
  against every collection at `gc_watermark()` until the transaction is committed or dropped
  ("Fixed").
- kovan-mvcc: `Storage::read_at(key, ts, held)`, a read's two looks in one call: the key's
  lock, which is handed to `held` when its transaction began at or below `ts`, and then what
  `read_committed` answers. `held` waits for the lock's holder, and its error is the read's
  answer. It is a provided method (`get_lock`, then `read_committed`), so a storage written
  for 0.2.6 builds as it did and is asked what it was asked; `InMemoryStorage` answers it
  under one guard, and `Txn::read` calls it.
- kovan-map: `HopscotchMap::get_with(key, f)` and `HopscotchMap::try_for_each(f)` read a map's
  entries where they are. `get_with` answers what the closure makes of the key's value, and
  calls nothing for an absent key; `try_for_each` calls its closure on every entry `iter`
  would yield and stops at the first error, which it answers. Neither clones a key or a value
  (`try_for_each` asks for no `Clone` at all), so a value that is dear to clone, or one a
  reader must not take a count of, is read for the cost of the lookup. The closure runs under
  the map's guard: it should be short, and it may use the map. `get` is the same lookup with
  `V::clone` for its closure. Tests: `kovan-map/tests/by_reference.rs`, and in
  `pbt/ephyra/tests/map.rs` every read by `get` is made by `get_with` too, every walk by
  `try_for_each` too, and a thread beside others that grow and shrink the table walks the
  whole map and meets each of its own entries once.
- kovan-stm builds without the standard library (the new `no-std` feature, with the default
  features off and `alloc`). The new `std` feature, on by default, forwards to kovan and
  kovan-map, and `recycle` and `shuttle` turn it on. Without `std` a transaction that waits to
  retry runs `kovan::yield_now()`; with it nothing changes. Tests: `kovan-stm/src/lib.rs` and
  the crate's suite run with `--no-default-features --features no-std`.
- kovan-queue builds without the standard library (the new `no-std` feature, with the default
  features off). `std` is a new feature, on by default; `recycle` and `shuttle` turn it on.
  Without `std` everything is there but `Disruptor::start`, a waiting thread calls
  `kovan::yield_now()`, and `BlockingWaitStrategy` has no lock and no condition variable: it
  looks, yields and looks again. Tests: the crate's suite in both builds and `kovan-queue/tests/wait_hook.rs`.
- kovan-queue: `Disruptor::start_with(spawn)` runs each handler's processor on a task or thread
  that the program spawns. Dropping its `Producer` ends them without waiting. Test:
  `kovan-queue/tests/disruptor_start_with.rs`.
- kovan-channel builds without the standard library (the new `no-std` feature, with the default
  features off), with every item it has with `std`. A blocking call has no thread to park or to put to sleep: it looks, runs
  `kovan::yield_now()` and looks again. `select!` works in a `no_std` caller, and its expansion
  no longer brings `Arc`, `Ordering`, `fence` and `Signal` into the caller's arms. With `std`
  nothing else changes. Tests: `kovan-channel/tests/without_std.rs`, the crate's whole suite run with
  `--no-default-features --features no-std`, and `kovan-channel/tests/select_test.rs`
  (`a_select_arm_keeps_its_callers_names`).
- kovan-mvcc builds without the standard library (the new `no-std` feature, with the default
  features off and `alloc`), with every item it has with `std`. `std` is a new feature, on by
  default, that forwards to kovan and kovan-map; `recycle` and `shuttle` turn it on, and
  `default-features = false` alone is the build with `std`. Without `std` two things differ.
  `DefaultBackoff` spins and runs `kovan::yield_now()` where it sleeps. A transaction's ID is
  not a random UUID: its high 64 bits are one timestamp the database takes from its oracle at
  its first `begin`, its low 64 bits count the database's transactions, so IDs are unique
  wherever the oracle's timestamps are (`txnId_inj` of `proofs/lean/Kovan/Mvcc.lean`). A second
  panic while one unwinds out of `commit` ends the program, where the build with `std`
  catches it. With `std` nothing changes: a transaction runs the instructions it ran
  (`tools/perf-ab/README.md`, "`kovan-mvcc` with its `std` feature"). Tests:
  `kovan-mvcc/tests/txn_ids.rs` and the crate's whole suite run with
  `--no-default-features --features no-std`.
- kovan-channel: `kovan_channel::Instant` and `kovan_channel::clock!(f)`, the time source of a
  program without `std`: `f: fn() -> core::time::Duration` gives the time since a fixed point.
  Only a program that uses `after`, `tick` or `Instant::now()` needs the line, and one without it
  does not link (the symbol `_kovan_channel_clock` is missing). With `std`,
  `kovan_channel::Instant` is `std::time::Instant` and the line defines nothing. Tests:
  `kovan-channel/tests/without_std.rs`, `kovan-channel/examples/without_a_clock.rs`.

### Changed behaviour

- kovan-mvcc: a commit waits for no other transaction, and Serializable commits run side by
  side (see "Changed"). What a caller can see of it:
  - `Txn::read` is held up only by the lock of a transaction that is committing at or below
    the read's timestamp. It waited for every lock of a transaction that began before it; a
    lock whose holder has not started to commit, or commits above the read, is passed now, and
    the read answers the committed value under it.
  - A Serializable `commit` answers `SerializationFailure` at once when a key it read is
    locked by a transaction that commits between its two timestamps; it waited for that
    transaction and then looked at its record. When that transaction is refused in its turn,
    the first was refused for a commit that never happened: both try again.
    `conflicting_ts` can therefore be a `commit_ts` whose records are not there yet.
  - A Serializable `commit` answers `LockConflict` for a key it only read when the key is
    locked by a transaction its database does not know (another `KovanMVCC` over the same
    storage, or a lock put there by hand). Such a writer went unseen ("Fixed").
  - A commit made after a Serializable transaction took its `commit_ts` is no longer a reason
    to refuse it; 0.2.6 refused for every commit after its `start_ts`. One case is left: a
    key it read whose every commit is above its own `commit_ts`, after a collection took
    records of the key (one above the `commit_ts` of an open transaction, which
    `gc_watermark()` never asks for), or over a storage that names no floor
    (`Storage::gc_floor`). The collection may have taken a commit under them, and the commit
    is refused with the latest as `conflicting_ts`. A key that gets its first commit while
    the transaction commits is good.
  - A refused commit writes no Rollback record, so `MvccError::RollbackRecord` and
    `WriteKind::Rollback` answer only for records a storage still holds or was given through
    `Storage::put_write`. Both stay in the API.
  - A transaction that is dropped without a commit asks the storage nothing: it holds no
    lock. A commit that fails while it takes its locks gives back those it took and looks at
    no other key. A lock an embedder puts under a running transaction's ID by hand has to be
    taken away by hand.
  - A `commit_ts` can be one that another transaction asked the oracle for, and a timestamp a
    thread took can go unused. `TimestampOracle::get_timestamp` documents what the crate
    relied on already: no timestamp twice, and a thread that is answered one sees what other
    threads did before they were answered a smaller one. The two oracles of the crate do.
- kovan-mvcc: once a writer was registered in flight (`InflightWriteRegistry::register`),
  `gc_watermark()` is at or below the `start_ts` of every writer still registered, where it
  looked at the active registry alone. With external apply a writer the embedder never
  takes out (`mark_txn_applied`) holds collections back from then on, as an open
  transaction does. The call then walks the writers and the active registry a
  second time: 10,193 instructions beside four open transactions where it ran 3,740. A
  program that never registers a writer in flight is answered as before.
- kovan-mvcc: a version that `gc_writes`, `gc_data` or `delete_data` of `InMemoryStorage`
  removes is freed by kovan's reclamation, where it was freed before the call returned (but
  for a value a reader still held). It stays allocated, its value with it, until the thread
  that removed it has retired 64 nodes, calls `kovan::flush()` or exits, and until every
  thread that was in a critical section then has left it. Under eight writers, eight readers
  and a collector the store held at its peak 0.1 to 0.3 MB more than before with values of
  100 bytes, and 83 to 86 MiB more with values of one mebibyte, where the versions it kept
  were 40 MiB; with a `kovan::flush()` after each of the collector's passes that was 24 to 30
  MiB (`tools/perf-ab/README.md`, "The store of `kovan-mvcc`"). A program that collects
  large values and wants their memory back sooner calls `kovan::flush()` after it collects.
- kovan-channel: the drop of a bounded channel's last receiver drops the values queued in it
  when a sender still holds the channel (see "Fixed"): their destructors run in that drop, on
  the thread that drops the receiver, where they ran in the last sender's drop. A destructor
  that panics unwinds from the receiver's drop, after the other values were dropped. That drop
  enters a critical section when values are queued, so with every thread ID in use and none
  held by the thread it panics, as the unbounded flavor's does ("Drops and thread IDs" in the
  crate documentation).
- kovan-queue: the drop of a `Producer` made by `Disruptor::start` panics when one of its
  handlers has panicked, with that handler's panic, and `publish` panics when the ring is full
  and a handler has panicked (see "Fixed"). A program whose handlers do not panic sees no
  change.
- kovan-channel: a `select!` without a `default` arm evaluates the channel expression of each
  arm once, in the order written, before it tries the first arm; it evaluated an expression at
  each use, several times a pass, and only up to the arm that ran. An arm whose channel is a
  variable, a field or a reference sees no change. An expression with an effect has it once, also
  when an earlier arm runs; what an expression makes (a channel, a lock's guard) lives until
  the `select!` is done, where it was dropped after each use. Every arm that compiled goes on
  compiling (`kovan-channel/tests/select_arms.rs`). A `select!` with a `default` arm is as it
  was. Naming the channels takes one level of the compiler's macro recursion for every eight
  arms, where 0.2.6 took none: a waiting `select!` of more than about 900 arms needs a
  `#![recursion_limit]` above the default of 128.
- kovan, kovan-map: `default-features = false` alone is the whole build with the standard
  library. In 0.2.6 it left out the catch around a destructor run by kovan's reclamation, and
  `new` and `with_capacity` of both maps of kovan-map; they are there now. Nothing a 0.2.6
  manifest could name is gone. Checked by CI: each crate's suite runs with
  `--no-default-features` (`.github/workflows/no-std.sh`).
- kovan-queue: a wait strategy that is not one of the crate's three is checked by its barrier
  (see "Fixed"). What such a strategy can see of it: `next`, `publish` and
  `add_gating_sequences` on the two sequencers it is handed panic, reading them is as it was,
  and an answer above the dependent sequencer's cursor is cut to that cursor, so the events
  above it are handed out one wait later. A `ProcessingSequenceBarrier::wait_for` that answers
  below the sequence asked for (many producers, the sequence claimed and not published) has
  waited the strategy's way before it answers: with `BlockingWaitStrategy` it returns once that
  sequence is published or the barrier alerted, where it returned at once.
- kovan-queue: `MultiProducerSequencer::next` in a ring with no gating sequence waits (with
  `kovan::yield_now` between two looks) until the sequence one turn of the ring before is
  published. It returned at once: a program that claims more sequences than the ring has
  slots without publishing them, with no consumer registered, now waits at the claim that
  would hand out a slot a second time.
- kovan-queue, kovan-channel: with `default-features = false` and nothing else turning their
  `std` feature on, the back-off of a retry that keeps losing spins where it yielded
  (`crossbeam-utils` is then built without its `std`). The crates had no default feature in
  0.2.6, so a manifest had no reason to say so; one that does adds `features = ["std"]`.
- kovan: a guard that is never dropped (`mem::forget`) keeps its thread ID and its reservation
  for the rest of the process, where its thread's exit used to end both. Such a guard holds
  what was born by the epoch of its `pin()`, as a guard held for good always did while its
  thread ran; every forgotten guard of a thread that exits takes one of the 65,536 thread IDs
  for good. What that thread retires after its exit is submitted in full batches or by a
  `flush()`; a last partial batch (fewer than 64 values) is not.
- kovan: `retire()` and `flush()` no longer panic when every thread ID is in use (see Fixed);
  `pin()` still does.

### Changed

- kovan-mvcc: `InMemoryStorage` keeps a key's versions in one chain of nodes that no call
  locks, where it kept two `BTreeMap`s behind two mutexes for each key. A committed Put is one
  node, both its write record and its data; a read walks the records from the newest, with
  jumps over older ones, and takes the value from the node it finds. No call of the storage
  waits for another: one that loses a race repeats its own step. A read of a key's newest
  version runs 551 instructions where it ran 1,542, a transaction that writes one key 16,547
  where it ran 17,411, and a key with one version takes 282 bytes where it took 796
  (`tools/perf-ab/README.md`, "The store of `kovan-mvcc`"). On an AMD Ryzen 7 5800H beside
  other work (`kovan-mvcc/benches/mvcc.rs`, the trees in turn, medians of five rounds)
  `Txn::read` of the newest version takes 31 ns with one version under the key and 32 with a
  thousand, where it took 54 and 84; of a version 500 back in a thousand 55 ns (73); beside a
  thread that commits the same key 0.79 µs (1.07); a commit of ten keys takes 4.3 µs (5.7).
  The collection pays for it: `gc_writes` and `gc_data` run 538 instructions for each version
  they remove where they ran 417, and take 46 µs for a key of a thousand versions where they
  took 32 (2.05 µs and 1.80 for a key of ten). A version takes 104 bytes where it took 83, so
  keys of a thousand versions take 14 percent more page faults, and keys of one version 54
  percent fewer. Put and collected, a version runs 11 percent fewer instructions than it
  did. Tests: `kovan-mvcc/tests/version_store.rs`, `store_memory.rs` and
  `shuttle_versions.rs`, `pbt/ephyra/tests/mvcc.rs`; model: `proofs/tla/mvcc/Versions.tla`.
- kovan-mvcc: a commit takes no lock of the process. A Serializable commit ran its validation
  and its writes under one mutex of the instance; now every transaction owns one atomic word,
  which holds its `commit_ts` or says that it is asking for one, and a validation that meets
  another transaction's lock reads that word, and gives the other a `commit_ts` above its own
  when the other is asking at that moment. No commit waits for another: of two that conflict
  one is refused. `parking_lot` is no longer a dependency, and five crates leave the lock
  file. A transaction that writes one key runs 15,820 instructions where it ran 16,713, a
  Serializable one that reads a key and writes another 23,750 where it ran 24,398, and a read
  563 where it ran 566; page faults and bytes held are as they were (`tools/perf-ab/README.md`,
  "The commit of `kovan-mvcc`"). In the crate's benchmark a commit of one key takes 1,131 ns
  where it took 1,224 and a read beside a writer 447 ns where it took 828; the newest-version
  read is 31.7 ns where it was 31.0 and the read ten versions back 39.7 where it was 38.2
  (laptop, four rounds).
  Tests: `kovan-mvcc/tests/commit_order.rs`, `commit_panics.rs`, `shuttle_commit.rs` and
  `model_findings.rs`, `pbt/ephyra/tests/mvcc_threads.rs`; model: `proofs/tla/mvcc/Mvcc.tla`.
- kovan-mvcc: a read is one call of its storage. `Txn::read` asked for the key's lock and then
  for what is committed, each lookup under a guard of its own. Now `InMemoryStorage` makes
  the two lookups under one guard, in one call. A read runs 535 instructions where it ran 563, and
  at 24 places of the heap and the stack a median of 137.7 cycles where it took 157.0; a
  Serializable transaction that reads one key and writes another runs 23,678 instructions
  where it ran 23,755 (`tools/perf-ab/README.md`, "The read of `kovan-mvcc`"). Page faults
  and bytes held are as they were. In the crate's benchmark the newest-version read takes
  30.1 ns where it took 32.4 and the read ten versions back 36.3 where it took 39.5, and
  against the tree before the commit without a mutex 30.1 for 31.9 and 36.7 for 38.2
  (medians of nine rounds in turn on the laptop beside other work; the rounds of the two
  trees overlap in every read row but that of an absent key, 14.9 ns for 17.4).
  Tests: `kovan-mvcc/tests/read_at.rs` and `shuttle_read_at.rs`, the storage property of
  `pbt/ephyra/tests/mvcc.rs`; model: `MV_mut_read_records_first` in `proofs/tla/mvcc`.
- kovan-map: the docs of `HopscotchMap` state its limit of 32 keys of one full hash, which the
  crate did not mention: an insert of a 33rd doubles the table until memory runs out. They name
  the two ways around it, a hasher seeded at random and the chained `HashMap`. The code is as
  it was.
- kovan-map: an `insert` into a `HopscotchMap` runs 410 instructions for a new key where 0.2.6
  runs 455, and 427 where it runs 485 to replace a value; `insert_if_absent` and
  `get_or_insert` run 149 and 146 for a present key (152 and 151) and 527 and 520 for an absent
  one (548 and 544); `u64` keys, one thread (`tools/perf-ab/hopscotch-ops.sh`, results in
  `tools/perf-ab/results`). The insert scans its home and places its entry itself, where a
  helper answered through an enum that was matched twice, and the write of a claim is one
  function apart from the lookup that answers a present key. The steps of a write and their
  order are as they were. A `remove` runs what it ran.
- kovan-channel: the docs of `select!` name three things an arm cannot do yet, each as in
  0.2.6 and each with the way around it: `break` and `continue` act on the loop `select!` runs
  in, an arm whose pattern can fail drops a message that does not match, and `Arc`, `Ordering`,
  `fence` and `Signal` are the macro's own inside it. The three change in 0.3.
- kovan-channel: a blocking `send` on a bounded channel pins once. It takes its guard before it
  reserves a place, keeps it over the reservations it loses to other senders, and lets it go
  before it waits on a full channel. Tests: `kovan-channel/tests/parked_receivers.rs`
  (`parked_senders_hold_nothing_back`).
- kovan-stm: a transaction that reads a variable and stores it runs 1,132 instructions where
  0.2.6 runs 1,389, in a fifth fewer cycles on the machine of the counts (`tools/perf-ab`,
  `stm`). A commit whose transaction wrote every variable it read no longer walks its read set:
  each of those reads is checked under its variable's lock, as before, and a read that was not
  written is still checked in the walk. The commit takes no guard of its own to publish, and a
  transaction without hooks pays one length check for them. The commit works on the transaction
  where it is; it took it by value, a copy of the sets and the hooks that cost more cycles than
  its instructions show. What a commit does, and the order it drops things in when it fails or
  a hook of it panics, are as they were. Tests: `kovan-stm/tests/validation.rs`,
  `kovan-stm/tests/end_order.rs`.
- kovan-map: freeing the table of a chained `HashMap` (the map's drop, and a table that a
  resize or a `clear` left) passes empty buckets eight at a time, a cache line of them at one
  test, when fewer than an eighth of its buckets hold a key; a fuller table is walked a bucket
  at a time, as before. A map of 1,000 keys in the default table of 524,288 buckets, made,
  filled and dropped, runs 1.77 million instructions where 0.2.6 runs 5.41 million, in under
  half the cycles (`tools/perf-ab`, `map-chained-small`). Tests: `kovan-map/tests/drop_walk.rs`.
- kovan: the first `pin()` of a process runs 17,641 instructions where it ran 58,685, and takes
  15 microseconds where it took 26 (the median of 2,001 runs of each); it takes 7 page faults
  fewer, and eight threads started one after the other 35 fewer. Every byte of a page of slot
  groups is written before the page is published, the bytes between its words too (zero), where
  those held whatever the stack of the thread that built the page held. A thread's first `pin()`
  no longer touches the stack a page would take, which it did whether or not it built one: 300
  threads holding a guard at once take 5.6 MB of resident memory where they took 14.4 MB (about
  29 KB less for each thread). What a `pin()` does and costs after the first is unchanged (54
  instructions for an outermost `pin()` and its drop, before and after), and so is the memory
  kovan allocates. CI holds the first use to an instruction budget
  (`.github/workflows/first-use.sh`). Tests: `kovan/src/slot/tests.rs`; model:
  `proofs/tla/firstuse`.
- kovan: an `Atom::compare_and_swap` that finds another value than `current` returns before it
  allocates a node for the new one; it allocated one and freed it again.
- kovan: a thread that takes over the ID of a thread that exited claims it with one instruction
  on x86-64 (a `lock btr`), where the claim was a compare-exchange loop that another thread's
  write to the same word of IDs made repeat. Eight threads started one after the other run 31
  instructions fewer from their first `pin()` to their exit than before the fixes above (6,795,
  from 6,826). Tests: `kovan/src/slot/tests/claim.rs`.

## 0.2.6

Every crate goes to 0.2.6.

### Changed

- kovan-mvcc: a `Txn` builds its write buffer at its first `write` or `delete`, not at `begin`. A
  transaction that buffers no write (a reader, or one whose writes are applied outside the crate)
  allocates no map and frees none when it ends: a `begin` and a `commit` of such a transaction run
  1,685 instructions where they ran 5,275, and the transaction holds 1,776 bytes fewer while it
  is open. What a transaction reads, writes and commits is unchanged. Test:
  `kovan-mvcc/tests/begin_memory.rs`.

## 0.2.5

Every crate goes to 0.2.5.

### Fixed

- kovan: the drop of a thread's outermost `Guard` stores its slot's inactive tag with Release, not
  Relaxed. A retire's scan reads that tag with a plain Acquire load and skips the slot when it sees
  it, and the batch it skipped the slot for is freed by another thread: with a Relaxed store
  nothing ordered the section's reads before that free. On x86 this held, as x86 keeps a load
  ahead of a later store; on ARM and POWER a reader could still be reading a value when its batch
  was freed, and under Rust's memory model it was a data race on every target. Test:
  `tests/atom_reader_reclaim.rs`, `a_scan_that_reads_a_leave_sees_the_reads_before_it`.
- kovan: a guard's protected load (`Atomic::load`, and through it every structure's) is `SeqCst`.
  On x86-64 no fence follows the activation of an outermost `pin()` whose epoch did not move, and
  in Rust's memory model an Acquire load after the activation's SeqCst exchange does not pair with
  a retire's scan fence: the scan could miss the slot while the load still returned the value
  being retired. An SC load that follows the scan's fence in the SeqCst order observes the
  retirer's unlink. On x86-64 the hardware already behaved this way, and a `SeqCst` load is the
  same instruction as an `Acquire` one: measured against 0.2.4, every case of the `throughput` and
  `comparison` benches ties. A `fence(SeqCst)` after every pin, the other sound fix, cost 30% to
  43% on the pin and single-thread load paths and 2% to 10% on read-heavy, swap and stack
  workloads. Test: `a_pin_after_the_scan_never_loads_the_value_it_freed`.
- kovan: a retire's scan reads the thread count after its fence, and a thread claims its ID with a
  SeqCst compare-exchange. The count was read before the fence (as far back as 0.2.3), so a
  thread that claimed its ID, pinned and loaded the value being retired could lie outside the
  range the scan visited: the batch never counted it and was freed under its reads. On x86 the
  locked compare-exchange and the retirer's locked swap kept it from happening; under Rust's memory
  model it was a data race, and miri reproduced it with a fresh reader thread per round. Tests:
  `a_scan_sees_a_reader_whose_thread_pinned_for_the_first_time`, and
  `readers_of_a_rebuilt_index_while_a_writer_appends` for the three together. Miri runs the four
  over 16 seeds (`miri.sh`); on 0.2.4 they failed on 256, 256, 242 and 256 of 256 seeds.
- kovan: an outermost `pin()` stores its slot's era without the inactive tag with Release, not
  Relaxed. After a section whose load escalated the era kept is 0, and a scan that read the slot's
  list word from that section and this 0 skipped the slot with nothing ordering the section's reads
  before the free: a data race under Rust's memory model (not on x86-64 or ARM hardware). Found by
  reading; checked by the ordering model (`LS_mut_relaxed_untag`, `LS_esc_release_untag`) and in
  Lean (`EscalatedUntag.lean`, `untagRlx_race`, `untagRel_orders`), as no test reaches an escalated
  load.
- kovan: a pin answered by a helper on the slow path fences after it stores its list's sequence
  number, not before. A scan skips a slot whose list sequence number is odd; with the store after
  the fence, the scan could skip the slot while the pin's first load returned the value being
  retired. x86-64 was kept from it by the locked decrement that follows; the ordering model breaks
  it under C11 and under ARM's load buffering (`LS_mut_helped_fence_first`,
  `LS_mut_armlb_helped_fence_first`, `LS_helped_fence_last`), and Lean has the execution
  (`HelpedFence.lean`, `fenceFirst_misses`, `helped_fence_last`). Found by reading; no test
  reaches the helped slow path's race.

### Changed behaviour

- kovan: `Atomic::load` loads with `SeqCst` whatever `order` it is given, so an `order` that
  `AtomicUsize::load` rejects (`Release`, `AcqRel`) no longer panics there.

## 0.2.4

Every crate goes to 0.2.4.

### Fixed

- kovan: an outermost `pin()` publishes the epoch only when the global epoch moved since its slot's
  era (the reference's `reserve_slot` fast path), and the slot's era word carries an inactive tag
  while the slot is left: a retire whose insert raced the leave takes its node back, so a left slot
  never keeps a list nobody traverses, and a pin at an unchanged epoch still reactivates the slot.
  The thread's handle is a thread-local with no destructor. Tests:
  `guard::tests::era::an_outermost_pin_publishes_only_when_the_epoch_moved`,
  `guard::tests::tag::two_retires_racing_a_leave_leave_the_slot_empty`,
  `guard::tests::tag::a_pin_at_an_unchanged_epoch_reactivates_the_slot`.
- kovan: a thread's reservation ends with the drop of its outermost `Guard`. The drop leaves the
  thread's slot (one exchange of the slot's list word to the inactive marker), traverses what
  retires placed in it and frees the batches that released, so a thread with no live guard is
  counted by no batch. Before, the slot stayed active after the last guard dropped and was
  refreshed only by the thread's next `pin()`, `flush()` or exit, so a thread that pinned once and
  then idled (a parked pool thread, a receiver parked in `recv()`, a task runtime that pins per
  turn) held back every batch holding a value born before its last reservation, without bound
  (16 retired maps of 330 thousand entries live where one was needed, in one program). Tests:
  `tests/leave.rs` (a parked thread holds nothing back; a held guard keeps its value and its drop
  frees it; an inner drop keeps the outer section's protection; a partial batch of large values
  freed after a flush and an exit), `kovan-channel/tests/parked_receivers.rs` (36 receivers
  parked in `recv()`, one retire elsewhere, freed), `kovan-map/tests/parked_readers_resize.rs`
  (16 resizes with parked readers: only the current table stays live), `tests/drain.rs`
  (`unflushed_parked_thread_holds_nothing_back`), `tests/exit_adopt.rs`,
  `guard::tests::an_idle_thread_holds_nothing_back`, `guard::tests::a_nested_drop_leaves_the_slot_active`,
  `tests/shuttle_leave.rs` (the leave against an insert, under shuttle), the TLA+ configurations
  `RC_park`, `RC_live_park`, `RC_nested`, `RC_leave_race` and the mutations `RC_mut_no_leave`,
  `RC_mut_leave_store`, `RC_mut_leave_pinned`, `RC_mut_no_rollback` (`proofs/tla/reclaim`), and the
  Lean proofs `Kovan.Leave` (`proofs/lean`).
- kovan: `flush()` and a thread's exit place their partial batch whatever other threads reserve:
  a batch with fewer nodes than there are eligible slots is padded with fillers (bare nodes freed
  with the batch, one per eligible slot beyond the batch's nodes), so neither keeps a batch back
  nor parks it. Before, a flush merged an unplaceable batch back into the thread's batch and an
  exit parked it on its thread ID for a later flush or exit to adopt. Tests:
  `guard::tests::a_flush_pads_a_partial_batch_while_a_reader_is_pinned`,
  `guard::tests::an_exit_places_its_partial_batch_while_a_reader_is_pinned`,
  `tests/reclaim_fixes.rs::partial_batch_of_an_exiting_thread_is_placed_padded`, the TLA+
  configurations `RC_flush_pad`, `RC_exit_pad`, `RC_exit_pad2`, `RC_flush_chain`,
  `RC_exit_chain_leave` and the mutations `RC_mut_filler_kept`, `RC_mut_filler_freed_early`, the
  Lean proofs `padded_covers`, `padded_fillers`, `fillers_run_no_destructor` (`Kovan.Leave`) and
  `flush_leaves_nothing`, `exit_empties` (`Kovan.FlushExit`).

### Changed

- kovan: every outermost `pin()` activates the slot with one exchange of its list word, since the
  slot is inactive between sections, and publishes the epoch only when the global epoch moved
  since the slot's era (the stable-epoch attempts and the helping slow path as before). Test:
  `guard::tests::era::an_outermost_pin_publishes_only_when_the_epoch_moved`.
- kovan: no destructor runs inside a submission or a pin: the batches a retire's submission, its
  helping or a pin's traversal release go onto the thread's cache and are freed once that work is
  done, by the retire itself or by the guard's drop, and a leave inside a drain leaves the freeing
  to the drain. A destructor that retires no longer nests one submission inside another, which
  overflowed the stack of a thread whose destructors each submitted a batch. Tests:
  `guard::tests::nesting::destructors_that_submit_batches_free_one_after_another`,
  `guard::tests::nesting::a_leave_inside_a_drain_leaves_the_freeing_to_the_drain`, the TLA+
  mutation `RC_mut_slow_path_frees` (a pin's slow path that frees what it traverses).
- kovan: a retire links its node into the thread's batch inline, and runs the submission, the
  epoch advance and the drain out of line only when one of them is due, as the retire of 0.2.3
  was inlined: the deferred drain above had taken the retire out of line. Behaviour is
  unchanged.
- kovan: `flush()` advances the global epoch only when it placed a batch; with nothing retired it
  returns at once, as `flush_pending` did. It no longer drains or deactivates the thread's own
  slot, which the guard's drop now does. Test: `guard::tests::a_drop_that_retired_nothing_leaves_the_epoch`.
- kovan: a thread's exit leaves its slot first and then places what it holds, padded, repeating
  only for what the destructors it ran retired; its two fixed rounds and the batches it parked are
  gone, since a left slot takes nothing from other threads. Test:
  `guard::tests::exit_frees_a_chain_of_retiring_destructors`.
- kovan: the destructors a drop, a flush or an exit runs run with the thread's slot inactive and
  no guard live: a destructor's `pin()` is an outermost pin, which enters the slot for its own
  section and leaves it at its end. Tests:
  `guard::tests::exit_destructors_enter_the_slot_for_their_own_sections`,
  `guard::tests::leave_keeps_the_batches_its_destructors_free`, the TLA+ mutation
  `RC_mut_nested_destructors`.
- kovan: no public item was removed or changed in signature (`cargo semver-checks` passes). The
  crate documentation's "Quiescence" section and the `Guard` documentation describe the leave;
  the advice to call `flush()` before idling is withdrawn, as a thread with no live guard holds
  nothing back.

## 0.2.3

Every crate goes to 0.2.3.

### Changed

- kovan-queue: `SegQueue::is_empty`, `SegQueue::try_pop` and `SegQueue::pop` answer an empty queue
  (and `is_empty` a queue with a claimed next cell) from two loads and a compare, inlined into the
  caller. The guard and the loop moved into cold out-of-line functions (`is_empty_drained`,
  `try_pop_pinned`, `pop_pinned`), so the empty path no longer saves registers or computes the
  guard's thread-local address. Behaviour is unchanged. Tests: `kovan-queue/tests/seg_queue_empty.rs`
  (the empty answers on a drained head segment with values in the next one, and a single consumer
  whose `is_empty` saw a value always getting it) and
  `shuttle_seg_queue_is_empty_consumer_with_a_producer_across_a_boundary`.

## 0.2.2

Every crate goes to 0.2.2.

### Changed

- kovan-map: the `K: Send` and `V: Send` that 0.2.1 put on both maps' methods hold only where
  threads can share memory. The methods ask `kovan_map::MaybeSend`, which is `Send` on every
  target but wasm32 without the `atomics` feature; there the program has one thread, every entry
  is freed on it, and a map may hold keys and values that are not `Send`, as before 0.2.1. Native
  targets and wasm with threads are unchanged. Tests: `rc_keys_and_values_on_one_thread` in
  `kovan-map/tests/wasm/hashmap_test.rs` and `kovan-map/tests/wasm/hopscotch_test.rs`; the
  `compile_fail` example in the crate docs still rejects an `Rc` on native.

## 0.2.1

Every crate goes to 0.2.1.

### Changed

- The minimum supported Rust version is 1.99 (it was 1.90). CI tests it on Linux, macOS and
  Windows with stable, beta and nightly.
- kovan-channel no longer depends on kovan-queue.
- kovan-mvcc keeps its storage, lock table and transaction registry in `HopscotchMap`, which
  starts small and grows, instead of `kovan_map::HashMap::new()`, which takes about 4 MiB at
  once: a `KovanMVCC::new()` no longer allocates about 16 MiB up front.
- kovan-channel: an `after` channel is disconnected once its message comes due (as when a thread
  sent it and dropped its sender), so its receives answer `None` once that message is taken.
- kovan-map: every method of both maps that can retire an entry (the writes, `clear`, `get` and
  the other reads, which unlink the deleted entries they pass, `PartialEq`) requires `K: Send`
  and `V: Send`. A replaced or removed entry is freed by kovan on whichever thread frees it, so a
  map of keys or values that are not `Send` (an `Rc`) could drop one on another thread. Code that
  relied on that no longer compiles; it was unsound. Test: the `compile_fail` example in the
  crate docs.

### Fixed

- kovan: a value retired in a thread-local destructor that runs after the thread's exit is freed;
  it was never freed. Test: `guard::tests::a_retire_after_the_exit_is_freed`.
- kovan: `pin()` in a thread-local destructor that runs after the thread's exit protects what it
  loads; it returned a guard that reserved nothing, and on the nightly build it aborted the
  process. The section claims a thread ID for itself and leaves the protocol as an exit does when
  its last guard drops. Tests: `guard::tests::late`, every crate's `tests/thread_exit.rs`.
- kovan-channel: a channel `never()` makes is freed when its last receiver drops; every call
  leaked one. Test: `flavors::unbounded::never_tests::a_never_channel_is_held_only_by_its_receivers`.
- kovan-queue: a disruptor consumer hands every event published before its `Producer` drops to
  its handler before it stops; one that was behind could stop with published events left. Tests:
  `kovan-queue/tests/disruptor_shutdown.rs`.
- kovan-channel: `after()` and `tick()` run no thread: the channel holds the time its next
  message is due, and a receive reads the clock (a blocking one sleeps on the receiving thread,
  `select!` waits until the earliest due time). Each spawned a thread, and a tick's never
  stopped, holding its channel for good after the receiver dropped. A tick skips the ticks
  nobody received while they were due; an `after` is disconnected once its message comes due,
  as before. Tests: `kovan-channel/tests/special_test.rs`, `flavors::bounded::clock_tests`.
- kovan-channel: a wait that ends without a wakeup (a receive that times out, a future dropped
  or completed while it waited, a `select!` woken by another channel) takes its registration
  back out of the channel's wait list. Each stayed there until a sender removed it, so a channel
  nobody sends on grew without bound. The wait lists take no lock, and the slots they hold
  follow the peak count of waiters. Tests: `waitlist::tests`, `tests/steady_memory.rs`, the
  TLA+ families `channel` and `waitslots`.
- kovan-queue: a disruptor of any buffer size hands out every event: the sequencers size
  themselves as the ring does (a power of two, at least one). A multi-producer disruptor sized
  1000 stalled at its first event; a size of 0 underflowed. Test: `tests/disruptor_sizes.rs`.
- kovan-queue: a disruptor `publish` whose closure panics still publishes its slot; the
  consumers and the producer's drop waited for good. Test: `tests/disruptor_panic.rs`.
- kovan-channel: once every receiver of an unbounded channel is gone, a send drops its value
  and the last receiver drops what was queued; each value was kept until the last sender went.
  Tests: `tests/ownership.rs`, `tests/steady_memory.rs`.
- kovan-map: a resize whose `Clone` of a key or value panics leaves the map working with its old
  table; every later write waited for good. A writer that waits long for a resize or a held
  home guard yields its thread every 64th pause. Test: `tests/resize_unwind.rs`.
- kovan-stm: a commit that failed backs off (spins that double, then a yield) before its next
  attempt, out of the transaction's critical section; it retried at once.
- kovan, kovan-map, kovan-channel: a structure's drop that retired nothing no longer advances
  the global epoch (`flush_pending`), which sent every other thread's next pin down its slow
  path. Test: `guard::tests::a_drop_that_retired_nothing_leaves_the_epoch`.
- kovan: values retired by threads that come and go are freed while long-lived readers keep
  running, though the readers never retire or flush: a thread advances the epoch at its first
  retire and every 128th after (it advanced at its 128th), a retire or an exit that places a batch
  advances it too (the readers whose slots took the batch traverse it at their next pin), and a
  thread's exit adopts the batches earlier exits parked (only a flush did). Each such value was
  held until the readers exited. The pin and the protected load cost what they did. Tests:
  `tests/exit_adopt.rs`, `guard::tests::era`,
  `guard::tests::an_exit_adopts_what_an_earlier_exit_parked`.
- kovan-channel: a channel's drop drops the values still in it at once, on the dropping thread;
  it handed them to kovan, which freed them later, on any thread. Test:
  `tests/ownership.rs::a_channel_drops_the_values_left_in_it_at_once_on_its_thread`.
- kovan-channel: a `select!` woken by one channel that takes another arm's value passes the
  wakeup on, so a receiver waiting on the first channel gets its value; it could stay parked
  beside it. Tests: `tests/shuttle_channel.rs`, `CH_select_pass`.

### Added

- kovan-channel: `next_due()` on both receivers: when a channel of `after` or `tick` delivers
  next (`None` for every other channel).
- kovan-channel: `unregister_signal()` on both receivers and the bounded sender, the counterpart
  of `register_signal()`: a caller that stops waiting takes its signal back.
- kovan-channel: `bounded(0)` is a rendezvous channel: a send waits until a receiver has taken
  its value (or every receiver is gone), and `try_recv` finds a value only while a send waits
  with it. It panicked. Tests: `tests/bounded_test.rs`, `tests/wasm/try_recv.rs`,
  `tests/rendezvous.rs`.
- kovan-channel: `set_timer()` and `Timer`: a runtime installs its timer once, and a task
  awaiting a channel of `after` or `tick` sleeps on it until its message is due; with none it is
  polled again until then. Test: `tests/timer_hook.rs`.
- kovan-channel: `is_disconnected()` on the unbounded `Sender`.
- kovan-stm: `Stm::try_atomically()` and `try_atomically()`: the transaction's error is answered
  (the transaction rolled back) where `atomically()` panics. Test: `tests/try_atomically.rs`.
- kovan: `flush_pending()`: submits this thread's batch when it holds one, and otherwise does
  nothing (no epoch advance). The structures' drops call it.

### Tests

- Every crate's public operations from a thread-local destructor that runs after the thread's
  exit, with other threads retiring the same values: `tests/thread_exit.rs` in each crate, on one
  harness, `kovan/tests/support/thread_exit.rs`.
- kovan-mvcc: what `register` does when a key is registered again, for both registries:
  `kovan-mvcc/tests/registry_contract.rs`.
- Every test frees what it allocates, and the suite runs under AddressSanitizer with its leak
  check in CI.
- Every crate holds no more memory after a long run than after a short one:
  `tests/steady_memory.rs` in each crate.
- Every value that enters a structure leaves it exactly once (dropped once, never leaked, never
  read after its drop), whichever operation it went through: `tests/ownership.rs` in kovan,
  kovan-map and kovan-queue.

### Documentation

- kovan-mvcc: `ActiveTxnRegistry::register` says that registering again moves the transaction;
  `InflightWriteRegistry::register` says how to move a writer.

## 0.2.0 (2026-10-24)

### Changed behaviour

- kovan-mvcc: `InflightWriteRegistry::register` keeps a writer's first `start_ts` when it is
  registered again. 0.1.22 took the new one, contrary to its own documentation. Code that moved a
  writer by registering it again must unregister it first, or register a new id before
  unregistering the old one. Test: `kovan-mvcc/tests/registry_contract.rs`.

This file starts at 0.2.0 and names only what changed without a signature change; 0.2.0 changed
signatures as well (for example `Txn::read` answers `Result<Option<Vec<u8>>, MvccError>`).
