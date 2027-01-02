Real coverage: 118/118 (100.0%)

Counted by `coverage.py` from the 162 traces that `../spec/validate.sh` accepted from their first event to their last. A step is a label of the model and the event of the code that records it; the traces come from runs of the instrumented copy of the crate (`run.sh`), never from a stand-in.

## Actions

`Compared` is what the event is checked against in the state before the step; an event with a fixed value says so.

| Module | Event | Label | Status | Traces | Compared | Reason if not covered |
|---|---|---|---|---|---|---|
| base | AbLoad | `ab_load` | covered | abandoned, close, deadline and 20 more | e, i |  |
| base | BeginPoll | `po_begin` | covered | deliver, full_tasks, late_tasks and 6 more | sg, woken |  |
| base | Cancel | `ab_cancel` | covered | abandoned, close, deadline and 20 more | ok, sg |  |
| base | Cancel | `sl_cancel` | covered | ended_select, late_select, select and 4 more | ok, sg |  |
| base | CellBack | `aw_back` | covered | deliver, full_tasks, late_tasks and 6 more | ok |  |
| base | CellDeliver | `aw_deliver` | covered | deliver | bits |  |
| base | CellTake | `aw_take` | covered | deliver, full_tasks, late_tasks and 6 more | bits |  |
| base | DiscLoad | `ra_disc` | covered | deliver, full_tasks, late_tasks and 4 more | disc |  |
| base | DiscLoad | `rv_disc` | covered | abandoned, close, crowd and 18 more | disc |  |
| base | DiscLoad | `rv_disc2` | covered | close, crowd, deadline and 13 more | disc |  |
| base | DiscLoad | `rv_disc3` | covered | deadline, late_deadline | disc |  |
| base | DiscLoad | `sl_disc` | covered | ended_select, late_select, select and 4 more | disc |  |
| base | DiscLoad | `sl_disc2` | covered | ended_select, late_select, select and 4 more | disc |  |
| base | DiscLoad | `sl_reg` | covered | ended_select, late_select, select and 4 more | disc |  |
| base | DiscStore | `dt_disc` | covered | close, crowd, deadline and 16 more | stores `true` |  |
| base | EmptyHead | `ie_head` | covered | ended_select, late_select, select and 4 more | head |  |
| base | EmptyNext | `ie_next` | covered | ended_select, late_select, select and 4 more | next |  |
| base | EmptyTail | `ie_tail` | covered | ended_select, late_select, select and 4 more | tail |  |
| base | EntryTake | `ab_take` | covered | abandoned, close, deadline and 17 more | ok |  |
| base | EntryTake | `no_take` | covered | abandoned, ack, close and 28 more | ok |  |
| base | EntryTake | `un_take` | covered | late_select, select, select_mixed and 2 more | ok |  |
| base | GoneLoad | `bs_again2` | covered | full, full_close, full_gone and 4 more | gone |  |
| base | GoneLoad | `bs_gone` | covered | ack, full, full_close and 9 more | gone |  |
| base | GoneLoad | `pt_gone` | covered | late_tasks, rendezvous_tasks, rendezvous_tasks_gone | gone |  |
| base | GoneLoad | `sa_gone` | covered | full_tasks, late_tasks, rendezvous_tasks and 2 more | gone |  |
| base | GoneLoad | `us_gone` | covered | abandoned, close, crowd and 20 more | gone |  |
| base | GoneLoad | `ws_again2` | covered | ack, late_ack, rendezvous and 1 more | gone |  |
| base | GoneLoad | `ws_gone` | covered | ack, late_ack, rendezvous and 1 more | gone |  |
| base | GoneStore | `dr_gone` | covered | ack, close, full_gone and 8 more | stores `true` |  |
| base | LenGive | `tr_len` | covered | ack, full, full_close and 12 more | len |  |
| base | LenLoad | `bs_again` | covered | full, full_close, full_gone and 4 more | len |  |
| base | LenLoad | `bs_len` | covered | ack, full, full_close and 9 more | len |  |
| base | LenLoad | `sa_len` | covered | full_tasks, late_tasks, rendezvous_tasks and 2 more | len |  |
| base | LenTake | `bs_reserve` | covered | ack, full, full_close and 9 more | ok |  |
| base | LenTake | `sa_reserve` | covered | full_tasks, late_tasks, rendezvous_tasks and 2 more | ok |  |
| base | NaCount | `na_count` | covered | ack, close, crowd and 22 more | count |  |
| base | NaSlot | `na_slot` | covered | ack, close, crowd and 18 more | e, i |  |
| base | NaStore | `na_store` | covered | ack, close, crowd and 15 more | sg |  |
| base | NextLoad | `na_next` | covered | ack, close, crowd and 18 more | more |  |
| base | NextLoad | `no_next` | covered | abandoned, ack, close and 28 more | more |  |
| base | NextLoad | `un_next` | covered | late_select, select, select_mixed and 3 more | more |  |
| base | NoAgain | `no_again` | covered | close, deadline, full and 12 more | count |  |
| base | NoCount | `no_count` | covered | abandoned, ack, close and 34 more | count |  |
| base | NoSlot | `no_slot` | covered | abandoned, ack, close and 28 more | e, i |  |
| base | NoTry | `no_try` | covered | abandoned, ack, close and 28 more | ok, sg |  |
| base | OpDrop | `pending` | covered | late_tasks, rendezvous_tasks, tasks | the future is dropped |  |
| base | OpPoll | `pending` | covered | deliver, full_tasks, late_tasks and 6 more | woken |  |
| base | OpReturn | `op_end` | covered | abandoned, ack, close and 35 more | msg, res |  |
| base | OpStart | `idle` | covered | abandoned, ack, close and 35 more | op, v |  |
| base | RegChunk | `rg_chunk` | covered | crowd, second_chunk | more |  |
| base | RegCount | `rg_count` | covered | abandoned, ack, close and 29 more | count |  |
| base | RegLink | `rg_link` | covered | crowd, second_chunk | ok |  |
| base | RegSlot | `rg_slot` | covered | abandoned, ack, close and 29 more | e, i |  |
| base | RegState | `rg_state` | covered | ack, close, crowd and 13 more | waits |  |
| base | RegTake | `rg_take` | covered | abandoned, ack, close and 29 more | i, ok |  |
| base | RegTicket | `rg_ticket` | covered | abandoned, ack, close and 29 more | ticket |  |
| base | RxCount | `dr_count` | covered | ack, close, full_gone and 8 more | count |  |
| base | SendLink | `qs_link` | covered | abandoned, ack, close and 33 more | ok, v |  |
| base | SendNext | `qs_next` | covered | abandoned, ack, close and 33 more | next |  |
| base | SendSwing | `qs_swing` | covered | abandoned, ack, close and 33 more | ok |  |
| base | SendTail | `qs_tail` | covered | abandoned, ack, close and 33 more | tail |  |
| base | TailHelp | `qs_help` | covered | close, full_close, gone and 3 more | ok |  |
| base | TailHelp | `tr_help` | covered | close, deadline, full and 13 more | ok |  |
| base | TakenAdd | `tr_taken` | covered | ack, late_ack, late_tasks and 4 more | taken |  |
| base | TakenLoad | `pt_taken` | covered | late_tasks, rendezvous_tasks, rendezvous_tasks_gone | taken |  |
| base | TakenLoad | `ws_again` | covered | ack, late_ack, rendezvous and 1 more | taken |  |
| base | TakenLoad | `ws_taken` | covered | ack, late_ack, rendezvous and 1 more | taken |  |
| base | Ticket | `bs_ticket` | covered | ack, late_ack, rendezvous and 1 more | ticket |  |
| base | Ticket | `sa_ticket` | covered | late_tasks, rendezvous_tasks, rendezvous_tasks_gone | ticket |  |
| base | TryHead | `tr_head` | covered | abandoned, ack, close and 35 more | head |  |
| base | TryNext | `tr_next` | covered | abandoned, ack, close and 35 more | next |  |
| base | TryTail | `tr_tail` | covered | abandoned, ack, close and 35 more | tail |  |
| base | TryTake | `tr_take` | covered | abandoned, ack, close and 33 more | ok, v |  |
| base | TxCount | `dt_count` | covered | close, crowd, deadline and 16 more | count |  |
| base | UnCount | `un_count` | covered | ended_select, late_select, select and 4 more | count |  |
| base | UnSlot | `un_slot` | covered | late_select, select, select_mixed and 3 more | e, i |  |
| base | Uncount | `ab_uncount` | covered | close, deadline, full and 16 more | count |  |
| base | Uncount | `na_uncount` | covered | ack, close, crowd and 15 more | count |  |
| base | Uncount | `no_uncount` | covered | abandoned, ack, close and 28 more | count |  |
| base | Uncount | `rg_uncount` | covered | takeover | count |  |
| base | Uncount | `un_uncount` | covered | late_select, select, select_mixed and 1 more | count |  |
| base | WaitClock | `wt_clock` | covered | deadline, full_close, late_deadline | over |  |
| base | WaitPark | `wt_park` | covered | ack, close, crowd and 17 more | returned: a token was there |  |
| base | WaitState | `wt_state` | covered | ack, close, crowd and 18 more | sg, waits |  |
| base | WakeAnd | `wk_and` | covered | full_tasks, late_tasks, rendezvous_tasks and 5 more | bits, had |  |
| base | WakeOr | `wk_or` | covered | deliver, full_tasks, late_tasks and 6 more | bits |  |
| base | WakeUnpark | `wk_unpark` | covered | abandoned, ack, close and 21 more | gives the token |  |
| base | WakeWake | `wk_wake` | covered | full_tasks, late_tasks, rendezvous_tasks and 5 more | wakes the task; the next `OpPoll` shows it |  |
| clock | ClockRead | `po_disc3` | covered | after_tasks, clock_waker, due_late_task | now |  |
| clock | ClockRead | `sl_disc2_now` | covered | after_select, due_late_arm | now |  |
| clock | ClockRead | `sl_disc_now` | covered | after_select, due_late, due_late_arm | now |  |
| clock | ClockRead | `sl_empty_now` | covered | after_select, due_late_arm, tick_select | now |  |
| clock | ClockRead | `sl_reg_now` | covered | after_select, due_late_arm | now |  |
| clock | ClockRead | `tk_now` | covered | after, after_select, after_tasks and 13 more | now |  |
| clock | ClockRead | `ud_now` | covered | after, due_late_until | now |  |
| clock | ClockRead | `wt_now` | covered | after, due_late_until, taken_recv and 2 more | now |  |
| clock | DueLoad | `po_disc` | covered | after_tasks, clock_waker, due_late_task and 1 more | due |  |
| clock | DueLoad | `po_disc2` | covered | after_tasks, clock_waker, due_late_task and 1 more | due |  |
| clock | DueLoad | `po_due` | covered | after_tasks, clock_waker, no_timer and 2 more | due |  |
| clock | DueLoad | `sl_disc` | covered | after_select, due_late, due_late_arm | due |  |
| clock | DueLoad | `sl_disc2` | covered | after_select, due_late_arm | due |  |
| clock | DueLoad | `sl_disc2_due` | covered | after_select, due_late_arm | due |  |
| clock | DueLoad | `sl_disc_due` | covered | after_select, due_late, due_late_arm | due |  |
| clock | DueLoad | `sl_due` | covered | after_select, tick_select | due |  |
| clock | DueLoad | `sl_empty` | covered | after_select, due_late_arm, tick_select | due |  |
| clock | DueLoad | `sl_reg` | covered | after_select, due_late_arm | due |  |
| clock | DueLoad | `sl_reg_due` | covered | after_select, due_late_arm | due |  |
| clock | DueLoad | `tk_load` | covered | after, after_select, after_tasks and 13 more | due |  |
| clock | DueLoad | `ud_due` | covered | after, due_late_until | due |  |
| clock | DueLoad | `ud_load` | covered | after, due_late_until, swap_lost | due |  |
| clock | DueLoad | `wt_done` | covered | after, due_late_until, swap_lost and 3 more | due |  |
| clock | DueLoad | `wt_due` | covered | after, taken_recv, tick and 1 more | due |  |
| clock | Fire | `timer` | covered | after_tasks, clock_waker, tick_tasks | at |  |
| clock | OpPoll | `pending` | covered | after_tasks, clock_waker, no_timer and 2 more | w, woken |  |
| clock | OpReturn | `op_end` | covered | after, after_select, after_tasks and 13 more | msg, res |  |
| clock | OpStart | `idle` | covered | after, after_select, after_tasks and 13 more | deadline, op |  |
| clock | Sleep | `wt_sleep` | covered | after, after_select, taken_recv and 3 more | returned: the instant passed |  |
| clock | TakeSwap | `tk_swap` | covered | after, after_select, after_tasks and 13 more | ok |  |

Excluded: the labels that only move a thread through its own control flow (`LocalLabels` of `../spec/base.tla` and `../spec/ClockTrace.tla`), which touch nothing another thread can see and have no operation of the code to observe:

- base: `ar_list`, `ar_start`, `bs_sent`, `dr_acks`, `dr_drain`, `dr_more`, `na_after`, `pt_begin`, `ra_again`, `ra_got`, `rv_first`, `rv_got`, `rv_got2`, `rv_last`, `rv_look`, `rv_over`, `rv_woke`, `sa_done`, `sa_sent`, `sl_empty`, `sl_got`, `sl_last`, `sl_next`, `sl_pass`, `sl_passed`, `sl_start`, `sl_unreg`, `sl_wakeall`, `tr_acked`, `us_sent`, `us_unsent`
- clock: `first`, `po_last`, `po_take`, `po_take2`, `po_took`, `sl_again`, `sl_last`, `sl_live`, `sl_quit`, `sl_ready`, `sl_take`, `sl_take2`, `sl_took`, `ud_over`, `ud_take`, `ud_took`, `wt_take`, `wt_took`; of a `tick` also those where the end is looked for, since a `tick` has none

## Unobservable Fields

| Field | Why it has no counterpart in the code |
|---|---|
| `err` | history: what must never happen, set by the model's own checks |
| `vst`, `ret`, `given` | history: where each value is, which nodes were retired, which due times were given |
| `lateV` | history: values linked by a send that looked at the flag before the last receiver went |
| `loc[t].got`, `loc[t].live`, `loc[t].ready` | what a call has seen so far, kept by the model to check its answer |

## Bug-Relevant Paths

| Scenario or finding | Trace that reaches the trigger path | Reason if none |
|---|---|---|
| CH-1, send_async pends with room | `room-1`, `room-2`, `room-3` |  |
| CH-2, a rendezvous ack wakes the wrong send | `ack-1`, `ack-2`, `ack-3` |  |
| CH-3, a wait polled with a new waker | `waker-1`, `waker-2`, `waker-3` |  |
| CH-4, a clock's wait polled with a new waker | `clock_waker-1`, `clock_waker-2`, `clock_waker-3` |  |
| CH-8, values kept after the last receiver | `kept-1`, `kept-2`, `kept-3` |  |
| CH-11, a recv waits for a message that another took | `taken_recv-1`, `taken_recv-2`, `taken_recv-3` |  |
| CH-11 for a recv_async | `taken_async-1`, `taken_async-2`, `taken_async-3` |  |
| a send between a registration and the recheck | `late_send-1`, `late_send-2`, `late_send-3` |  |
| room, and the end, between them | `late_full-1`, `late_full-2`, `late_full-3` |  |
| the end between a registration and the recheck | `late_end-1`, `late_end-2`, `late_end-3` |  |
| a deadline and a value, or the end | `late_deadline-1`, `late_deadline-2`, `late_deadline-3` |  |
| the futures: an end, a value taken, a drop after a wake | `late_tasks-1`, `late_tasks-2`, `late_tasks-3` |  |
| a wake that meets the registration of the waker | `deliver-1`, `deliver-2`, `deliver-3` |  |
| a registration that meets a wake | `waking-1`, `waking-2`, `waking-3` |  |
| a notifier's entry taken back by its owner | `stolen-1`, `stolen-2`, `stolen-3` |  |
| a wakeup passed on by a wait given up | `abandoned-1`, `abandoned-2`, `abandoned-3` |  |
| a slot taken over from an entry another list woke | `takeover-1`, `takeover-2`, `takeover-3` |  |
| two chunks of a wait list | `second_chunk-1`, `second_chunk-2`, `second_chunk-3` |  |
| a select! that ends between its registrations and its looks | `late_select-1`, `late_select-2`, `late_select-3` |  |
| a select! whose channels all ended | `ended_select-1`, `ended_select-2`, `ended_select-3` |  |
| a rendezvous value taken, the receivers gone | `late_ack-1`, `late_ack-2`, `late_ack-3` |  |
| the message of a clock due between two looks | `due_late-1`, `due_late-2`, `due_late-3` |  |
| two receivers of the same message of a clock | `swap_lost-1`, `swap_lost-2`, `swap_lost-3` |  |
