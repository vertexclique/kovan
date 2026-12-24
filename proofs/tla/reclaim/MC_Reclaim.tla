------------------------------ MODULE MC_Reclaim ------------------------------
(***************************************************************************)
(* The configurations' programs for Reclaim.tla. A program is a sequence   *)
(* of operations: pin (P) and unpin (U) a guard, a protected load (Ld) or  *)
(* an unprotected one (Lu) of a cell, a write (Wr: a node allocated, the   *)
(* cell swapped to it, the old value retired), a retire of a node never    *)
(* published (Rt), flush (Fl), the thread's exit (Ex), a wait for another  *)
(* thread to end (Join, the thread being spawned after it) and Idle (pin   *)
(* and unpin forever). A program that ends parks its thread for good: no   *)
(* step of it is enabled, so no fairness makes it pin, flush or exit again.*)
(* A guard may have a name (Pg, Lg, Ug), so that another level of the      *)
(* program, or an operation after the thread's exit, drops it; a pin that  *)
(* may find no thread ID (Tp, Tpg) says where the program goes on then.    *)
(* Nodes are allocated in id order, cells 1 .. NCells  *)
(* holding nodes 1 .. NCells at first, so a configuration names the node   *)
(* whose drop runs a program of its own (Dtor). With Recycle a node id     *)
(* comes back from the pool, and its drop runs the same program in every   *)
(* incarnation.                                                            *)
(***************************************************************************)
EXTENDS Reclaim

P == [k |-> "pin", c |-> 0, g |-> 0]
U == [k |-> "unpin", c |-> 0, g |-> 0]
Ld(c) == [k |-> "ld", c |-> c, g |-> 0]
Lu(c) == [k |-> "lu", c |-> c]
Wr(c) == [k |-> "wr", c |-> c]
Rt == [k |-> "rt", c |-> 0]
Fl == [k |-> "fl", c |-> 0]
Ex == [k |-> "ex", c |-> 0]
Idle == [k |-> "idle", c |-> 0]
Join(t) == [k |-> "join", c |-> t]
AwaitRel == [k |-> "awaitrel", c |-> 0]
\* Go on once thread t is past its first n operations (a scenario's ordering).
After(t, n) == [k |-> "after", c |-> t, n |-> n]
\* A guard with a name g (10 and up, apart from the levels of the drops), kept where any code of the
\* thread reaches it, as a thread-local keeps one: Pg pins and keeps the guard, Lg loads cell c
\* under it, Ug drops it. On a thread that has no guard of that name Lg and Ug do nothing (the
\* place is empty there).
Pg(g) == [k |-> "pin", c |-> 0, g |-> g]
Lg(c, g) == [k |-> "ld", c |-> c, g |-> g]
Ug(g) == [k |-> "unpin", c |-> 0, g |-> g]
\* A pin that may find no thread ID: the program catches its panic and goes on at its operation n; a
\* drop does not catch it and ends there (n is not read). Any other pin that finds none is an error
\* of the configuration, and TLC says so (the assertion at PNE).
Tp(n) == [k |-> "trypin", c |-> 0, n |-> n, g |-> 0]
Tpg(n, g) == [k |-> "trypin", c |-> 0, n |-> n, g |-> g]
\* A scenario in parts. Where every interleaving of a scenario's threads is past the budget of one
\* configuration, its programs put an order on the threads' starts and the scenario is checked in
\* parts, each a program of its own (README.md, "Scenarios checked in parts", says what each part
\* leaves out and how long the whole took). With two threads there are two parts: the program
\* named for the scenario has thread 2 start once thread 1 has made its first operation, and its
\* _2first program has thread 1 start once thread 2 has made its first. Between them they leave
\* out only the runs in which the two first operations, two pins, overlap.

\* Destructor programs: node n's drop runs prog, the other nodes' drops nothing.
Plain == [n \in 1 .. MaxNodes |-> <<>>]
DtorOf(n, prog) == [x \in 1 .. MaxNodes |-> IF x = n THEN prog ELSE <<>>]
DtorOf2(n, p1, m, p2) == [x \in 1 .. MaxNodes |-> IF x = n THEN p1 ELSE IF x = m THEN p2 ELSE <<>>]
\* A drop that reads cell c in a critical section of its own.
DRead(c) == <<P, Ld(c), U>>
\* Node 1's drop reads cell 1 / cell 2.
DtorFE == DtorOf(1, DRead(1))
DtorR2 == DtorOf(1, DRead(2))
DtorR3 == DtorOf(1, DRead(3))
\* Node 1's drop reads cell 2, replaces it (retiring what it read) and retires a fresh node.
DtorRW2 == DtorOf(1, <<P, Ld(2), Wr(2), Rt, U>>)
\* Node 1's drop retires a fresh node.
DtorRt1 == DtorOf(1, <<Rt>>)
\* Node 5's drop retires a fresh node.
DtorRt5 == DtorOf(5, <<Rt>>)
\* Node 1's drop retires two fresh nodes, then pins and unpins.
DtorRtRtPU == DtorOf(1, <<Rt, Rt, P, U>>)
\* Node 1's drop and node 3's drop each retire a fresh node (a chain of drops).
DtorChain == DtorOf2(1, <<Rt>>, 3, <<Rt>>)

\* ------------------------------------------------------------ basic

\* A reader holding what it loaded while the writer replaces and retires it, flushes and exits.
P_rw == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ld(1), Ld(1), U, Ex>>
                                   ELSE <<P, Wr(1), U, P, Wr(1), U, Fl, Ex>>]
\* The same with every retire advancing the epoch and one load attempt: loads escalate, and the
\* escalated section's drop transitions.
P_esc == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ld(1), Ld(1), U, P, Ld(1), U, Ex>>
                                    ELSE <<P, Wr(1), U, Fl, P, Wr(1), U, Ex>>]
\* A pin with one fast attempt (the slow path) racing retires and flushes that advance the
\* epoch and help it.
P_slow == [t \in {1, 2} |-> IF t = 1 THEN <<P, U, P, Ld(1), U, Ex>>
                                     ELSE <<P, Wr(1), Wr(1), U, Fl, Fl, Ex>>]
\* A reader loading three times across the writer's retires and epoch advances.
P_two_loads == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ld(1), Ld(1), Ld(1), U, Ex>>
                                          ELSE <<P, Wr(1), Rt, U, Fl, P, Wr(1), Rt, U, Fl, Ex>>]
\* A writer loading unprotected under its own exclusion (it is the cell's only writer), a
\* reader loading protected.
P_lu == [t \in {1, 2} |-> IF t = 1 THEN <<P, Lu(1), Wr(1), U, P, Lu(1), Wr(1), U, Fl, Ex>>
                                   ELSE <<P, Ld(1), U, P, Ld(1), U, Ex>>]
\* ------------------------------------------------------------ drains and escalation

\* One thread: two retires place a node in its own slot and advance the epoch, then a load in
\* the same section raises the reservation; the next pin must traverse.
P_drain == [t \in {1} |-> <<P, Rt, Rt, Ld(1), U, P, U>>]
P_drain_live == [t \in {1} |-> <<P, Rt, Rt, Ld(1), U, Idle>>]
\* One thread: the flush frees node 1 after its epoch advance; node 1's drop loads cell 1 and
\* escalates (one load attempt).
P_flush_esc == [t \in {1} |-> <<P, Wr(1), Rt, U, Fl, P, U>>]
\* One thread: an escalated section's drop transitions and frees the cache (nothing cached
\* past one traversal); node 1's drop retires twice (a batch into the own slot) and pins.
P_esc_drop == [t \in {1} |-> <<P, Wr(1), Rt, U, P, Rt, Ld(1), Rt, U, Ex>>]

\* ------------------------------------------------------------ destructors in flush and exit

\* Node 1's drop reads cell 2 while thread 2 replaces and retires cell 2's value: inside
\* thread 1's flush, and inside its exit.
P_flush_dtor == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), U, Fl, Ex>>
                                          ELSE <<P, Wr(2), U, Fl, Ex>>]
P_exit_dtor == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), Rt, U, Ex>>
                                         ELSE <<P, Wr(2), U, Fl, Ex>>]
\* Thread 1's exit runs node 1's drop, which reads cell 3 (never written) while thread 2's flush,
\* made once the exit began, advances the epoch; thread 3, spawned once a tid is released and
\* the epoch advanced, takes thread 1's over and reads cell 2 once thread 2 replaced its value
\* with a later one, which thread 2 then replaces and retires in batches of late values only
\* (two fillers first place the early one).
P_exit_tid == [t \in {1, 2, 3} |-> CASE t = 1 -> <<P, Wr(1), Rt, Rt, U, After(2, 2), Ex>>
                                    [] t = 2 -> <<After(1, 5), P, U, After(1, 6), Rt, Fl, P, Wr(2),
                                                  Rt, Rt, Wr(2), Wr(2), U, Fl>>
                                    [] t = 3 -> <<AwaitRel, After(2, 5), P, After(2, 7), Ld(2), U>>]
\* A drop an exit runs pins under the tid the exit already released. Thread 1 retires node 1 and
\* exits: with no slot eligible its batch is freed at once, and node 1's drop (DtorR3) pins and
\* loads. Thread 3, spawned once the tid is released, takes it over, pins and loads cell 2;
\* thread 2 then replaces cell 2 and retires three nodes, so a batch holding the node thread 3
\* loaded is placed in thread 3's slot. Under tid_released_early the drop's pin takes that list
\* from the slot (the exchange to 0) and the batch is freed under thread 3's reader.
P_exit_tid_steal == [t \in {1, 2, 3} |-> CASE t = 1 -> <<Wr(1), Ex>>
                                          [] t = 2 -> <<After(3, 3), Wr(2), Rt, Rt>>
                                          [] t = 3 -> <<AwaitRel, P, Ld(2), U>>]
\* A batch in two slot lists (count 2). Threads 1 and 2 pin; thread 3, once both have pinned,
\* replaces cell 1 and retires two more nodes, so its batch of three is placed in both readers'
\* slots. Each reader's drop traverses its list: the count goes 2, 1, 0 and the batch is freed
\* by the second (early_free: by the first, while the other list still holds a node).
P_count_two == [t \in {1, 2, 3} |-> CASE t = 1 -> <<P, U>>
                                    [] t = 2 -> <<P, U>>
                                    [] t = 3 -> <<After(1, 1), After(2, 1), Wr(1), Rt, Rt>>]
\* A drop an exit runs finds no handle (exit_handle_unreachable). Thread 1 retires node 1 and
\* exits: with no slot eligible the exit frees the batch at once and node 1's drop (DtorR2)
\* pins and loads cell 2 in the exit. Thread 2 replaces cell 2 and retires one more node, so its
\* batch of two, holding the value the drop loaded, is freed at once unless the drop's pin
\* reserved it (the mutation: the drop pins nothing and its load checks no epoch).
P_exit_handle == [t \in {1, 2} |-> IF t = 1 THEN <<Wr(1), Ex>>
                                          ELSE <<Wr(2), Rt>>]
\* One thread: a chain of drops that retire (node 1's retires node 3, node 3's node 4).
P_exit_chain == [t \in {1} |-> <<P, Wr(1), U, Ex>>]
\* The same with one more pin before the exit: the retire's advances moved the epoch past the
\* thread's last transition, and the pin publishes the epoch they made, so the nodes the drops
\* retire (born at it) take an entry in the thread's slot and wait for the exit's next round.
P_exit_chain1 == [t \in {1} |-> <<P, Wr(1), U, P, U, Ex>>]
\* Thread 1 exits with a batch of one node while thread 2's slot is eligible: the exit pads it
\* (one filler for thread 2's slot) and places it; thread 2's drop traverses and frees it.
P_exit_pad == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), U, Ex>>
                                       ELSE <<P, Ld(1), U, Fl, Ex>>]
\* The same, thread 2 parked after its drop (it never flushes, pins or exits again): the drop
\* alone frees what the exit placed in its slot.
P_exit_pad_park == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), U, Ex>>
                                            ELSE <<P, Ld(1), U>>]
\* Thread 1 exits with a batch of one node while thread 2 holds a reservation (padded, placed
\* in thread 2's slot); thread 2 drops its guard and parks for good; thread 3, after thread 1
\* ended, replaces the value and exits. Every retired node is released with no flush anywhere.
P_exits_park == [t \in {1, 2, 3} |-> CASE t = 1 -> <<P, Wr(1), U, Ex>>
                                      [] t = 2 -> <<P, Ld(1), U>>
                                      [] t = 3 -> <<Join(1), P, Wr(1), U, Ex>>]
\* A reader in one critical section for good (pinned at epoch 1, then nested pins); a thread that
\* retires one fresh node and lives on without exiting, so it places no batch; then a thread that
\* retires one more and exits. The second thread's first retire advanced the epoch, so the last
\* node is born after the reader's reservation, skips its slot and is freed (late_first_advance:
\* no retire moves the epoch before the last thread's exit places its node in the reader's slot,
\* and that exit's advance comes too late: the reader holds the node for good).
P_first_advance == [t \in {1, 2, 3} |-> CASE t = 1 -> <<P, Idle>>
                                          [] t = 2 -> <<After(1, 1), P, Rt, U>>
                                          [] t = 3 -> <<Join(2), P, Rt, U, Ex>>]
\* A reader that pins and unpins for good, never retiring or flushing, and a thread that retires
\* two fresh nodes and exits: its exit places the batch in the reader's slot, then advances the
\* epoch, and the reader's next pin traverses the batch (no_placed_advance: after the first
\* retire's advance nothing moves the epoch, and the batch waits in the reader's slot for good).
P_exit_advance == [t \in {1, 2} |-> IF t = 1 THEN <<P, U, Idle>>
                                             ELSE <<After(1, 2), P, Rt, Rt, U, Ex>>]
\* The same, the batch placed by a retire: with two slots eligible, the third retire's batch of
\* three is the first that can be placed, and that retire advances the epoch (no_placed_advance:
\* only the first retire advances, and the batch waits in the reader's slot for good).
P_retire_advance == [t \in {1, 2} |-> IF t = 1 THEN <<P, U, Idle>>
                                               ELSE <<After(1, 2), P, Rt, Rt, Rt, U, Ex>>]
\* A retire after a thread's exit (a thread-local destructor that runs after kovan's), as the code
\* makes it: through a handle of its own, whose exit is run at once (the thread's ops after its
\* first exit are that handle's: no tid, an empty batch). Thread 1 pins, replaces cell 1's value,
\* unpins and exits, then retires one value and exits again. Thread 2 pins, loads cell 1, unpins
\* and exits.
P_late_retire == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), U, Ex, Rt, Ex>>
                                          ELSE <<P, Ld(1), U, Ex>>]
\* The same retire as the code made it before: into a handle no exit runs any more.
P_late_retire_dropped == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), U, Ex, Rt>>
                                                  ELSE <<P, Ld(1), U, Ex>>]
\* Thread 1 as in P_late_retire; thread 2 waits until thread 1 has ended, then flushes and lives on.
P_late_retire_live == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), U, Ex, Rt, Ex>>
                                               ELSE <<Join(1), Fl>>]
\* A pin after a thread's exit (a thread-local destructor that runs after kovan's), as the code
\* makes it: a critical section of its own, which claims a tid and a reservation, and whose last
\* guard's drop runs the exit the handle then owes. Thread 1 pins, replaces cell 1's value, unpins
\* and exits, then pins, loads cell 1 and unpins. Thread 2 replaces cell 1's value, retiring what
\* thread 1 may hold, and flushes.
P_late_pin == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), U, Ex, P, Ld(1), U>>
                                       ELSE <<P, Wr(1), U, Fl, Ex>>]
\* The same load as the code made it before: the pin returned a guard that reserved nothing, so
\* the load is a raw one, held with no reservation behind it.
P_late_pin_unreserved == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), U, Ex, Lu(1)>>
                                                  ELSE <<P, Wr(1), U, Fl, Ex>>]
\* A section after the exit that replaces cell 1's value (retiring what it read) and ends; thread 2
\* waits until thread 1 has ended, then flushes and lives on. The drop that ends the section runs
\* the exit owed, which submits what the section retired (late_exit_lost: the drop only leaves the
\* slot, and nothing submits it).
P_late_pin_live == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), U, Ex, P, Ld(1), Wr(1), U>>
                                            ELSE <<Join(1), Fl>>]
\* Values retired by threads that never pin (README.md tells the story). With a batch of two
\* (RetireFreq 2), one retire does not submit: the value waits in the thread's own batch, and the
\* thread has no tid (a pin claims one, as do a flush or an exit that needs one and the epoch
\* advance of every EpochFreq-th retire; with EpochFreq 2, one retire makes no advance).
\* Thread 1 retires one value, flushes, then exits: the flush must claim a tid and submit.
\* Thread 2 retires one value, then just exits: the exit must claim a tid and submit.
\* Thread 3 pins, unpins and exits: from its pin to its exit its slot reserves an epoch, and a
\* one-value batch cannot be placed then, so a submission may also have to keep or park it.
\* The three at once ran past an hour on four workers, so they are checked in pairs, every step
\* counted where the pair is small enough: thread 1 with thread 3 (P_wf_unpinned_flush), thread 2
\* with thread 3 (P_wf_unpinned_exit, below), threads 1 and 2 (P_unpinned_claims).
\* Thread 2 with thread 3, small enough to count every step (README.md). A thread's first retire
\* claims a tid for its epoch advance, so with a tid free a thread holds a batch and no tid only
\* after its exit: thread 1 retires one value, exits, retires one more after its exit (the count
\* goes on across the exit and is not at an advance: no claim) and exits again, and that exit
\* claims a tid. Thread 2 pins, unpins and exits, so from its pin to its exit a one-value batch
\* cannot be placed.
P_wf_unpinned_exit == [t \in {1, 2} |-> IF t = 1 THEN <<Rt, Ex, Rt, Ex>> ELSE <<P, U, Ex>>]
\* Thread 1 retires one value without pinning (claiming a tid), flushes, then exits.
P_wf_unpinned_flush == [t \in {1, 2} |-> IF t = 1 THEN <<Rt, Fl, Ex>> ELSE <<P, U, Ex>>]
\* Threads 1 and 2 without thread 3: each submission claims a tid, so the two race for tids.
P_unpinned_claims == [t \in {1, 2} |-> IF t = 1 THEN <<Rt, Fl, Ex>> ELSE <<Rt, Ex>>]
\* One thread that retires one value, flushes, then keeps pinning and unpinning forever without
\* exiting: only its flush can submit the value while it lives.
P_unpinned_flush_live == [t \in {1} |-> <<Rt, Fl, Idle>>]

\* ------------------------------------------------------------ every thread ID in use
\* MaxTid is below the number of threads that want an ID, so a claim may find none.

\* A pin that finds no ID, then one that does. Threads 2 and 3 take the two IDs; thread 1's first pin
\* finds none unless one of them has exited by then, and its program catches the panic and goes
\* on; once thread 2 has exited it pins, loads cell 1 and drops, while thread 3 replaces the
\* value, retires it and flushes. The second pin must enter a section of its own (pin_count_kept:
\* the first left the count at 1, so the second is a nested one and enters nothing).
P_noid_pin == [t \in {1, 2, 3} |->
                 CASE t = 1 -> <<After(2, 1), After(3, 1), Tp(5), U, After(2, 3), P, Ld(1), U, Ex>>
                   [] t = 2 -> <<P, U, Ex>>
                   [] t = 3 -> <<P, U, Wr(1), Fl, Ex>>]
\* A retire, a flush and an exit with no ID. Thread 1 has the only one, loads cell 1 and exits;
\* thread 2, from thread 1's pin on, replaces the value and flushes, replaces it again and exits,
\* each with no ID until thread 1's exit has given its own back.
P_noid == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ld(1), U, Ex>>
                                   ELSE <<After(1, 1), Wr(1), Fl, Wr(1), Ex>>]
\* The same, thread 1 parked with its ID for good: thread 2 never finds one.
P_noid_live == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ld(1), U>>
                                        ELSE <<After(1, 1), Wr(1), Fl, Wr(1), Ex>>]
\* Thread 2 flushes twice and lives on, with no exit to submit what a flush left
\* (noid_flush_keeps_flag: the first flush panics with in_reclaim set, the second does nothing).
P_noid_flush_live == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ld(1), U>>
                                              ELSE <<After(1, 1), Wr(1), Fl, Fl>>]
\* An ID comes back during the exit of a thread with none, and a drop that exit runs claims it.
\* Thread 1 has the only ID and exits at any moment after thread 2 starts. Thread 2 retires node 1
\* and exits; node 1's drop retires a fresh node, whose epoch advance (every retire's, EpochFreq
\* 1) claims the ID when it is back. The exit must then give it back (noid_exit_once: it keeps it;
\* exit_keeps_late: it gives it back and leaves the handle owing an exit).
P_noid_exit_claims == [t \in {1, 2} |-> IF t = 1 THEN <<P, U, Ex>>
                                               ELSE <<After(1, 1), Wr(1), Ex>>]
\* The same with a drop that pins, loads cell 1 and drops its guard: the section it claimed the ID
\* for ends inside the exit's placement, where its drop only leaves the slot.
DtorTryLoad1 == DtorOf(1, <<Tp(0), Ld(1), U>>)
\* The same with a drop that pins and keeps its guard, loading cell 2 under it, while a third
\* thread, with no ID either, replaces cell 2's value, flushes and exits. Whichever thread frees
\* node 1 runs its drop and drops the guard at the end of its own program. An exit that placed
\* with no ID finds the guard live and keeps the ID (exit_gives_kept_id: it gives it back, and
\* the third thread's claim takes over the slot the guard's section is in).
P_noid_exit_kept == [t \in {1, 2, 3} |-> CASE t = 1 -> <<P, U, Ex, Ug(10)>>
                                           [] t = 2 -> <<After(1, 1), Wr(1), Ex, Ug(10)>>
                                           [] t = 3 -> <<After(1, 1), Wr(2), Fl, Ex, Ug(10)>>]
DtorTryKeep2 == DtorOf(1, <<Tpg(0, 10), Lg(2, 10)>>)
\* A claim against other threads' claims and releases, two IDs and three threads. Threads 2 and 3
\* take the IDs and exit, and thread 2 pins again after its exit; thread 1 claims meanwhile. Its
\* pass may see the ID thread 2 released, lose it to thread 2's second claim, and the ID thread 3
\* releases behind it is free.
P_tid_rescan == [t \in {1, 2, 3} |-> CASE t = 1 -> <<After(2, 1), After(3, 1), Tp(5), U, Ex>>
                                       [] t = 2 -> <<P, U, Ex, Tp(6), U, Ex>>
                                       [] t = 3 -> <<P, U, Ex>>]
\* The same with an ID free at every moment of thread 1's claim, so that its pin must find one:
\* thread 1 starts once an ID was released, and thread 2 pins again once thread 3 has exited too
\* (claim_one_pass: thread 1's pass sees the first ID released, the second one comes back behind
\* it, thread 2 takes the first, and the claim gives up).
P_tid_rescan_free ==
    [t \in {1, 2, 3} |-> CASE t = 1 -> <<After(2, 1), After(3, 1), AwaitRel, P, U, Ex>>
                           [] t = 2 -> <<P, U, Ex, After(3, 3), P, U, Ex>>
                           [] t = 3 -> <<P, U, Ex>>]
\* The births of a thread with no ID follow the epoch the other threads reached. Thread 1 pins at
\* the first epoch and stays in its section for good; thread 2 takes the other ID. Thread 3, with
\* none, retires one value at that epoch, and once thread 2's retire has moved the epoch on it
\* retires three more: its second retire submits a batch born at the first epoch, which thread 1's
\* section holds, and stamps the next births with the epoch as it is now. The last batch is born
\* after thread 1's reservation, skips its slot and is freed (noid_stale_birth: thread 3 goes on
\* stamping the first epoch, and the section holds every batch it ever retires).
P_noid_birth == [t \in {1, 2, 3} |-> CASE t = 1 -> <<P>>
                                       [] t = 2 -> <<After(1, 1), P, U, After(3, 2), Rt>>
                                       [] t = 3 -> <<After(2, 2), Rt, After(2, 5), Rt, Rt, Rt>>]

\* ------------------------------------------------------------ a guard that outlives the exit

\* A guard live at its thread's exit (a thread-local destroyed after the handle's exit keeps it).
\* Thread 1 pins, loads cell 1, exits, loads again under the same guard and drops it; thread 2
\* replaces the value, retires it and flushes at any moment. The exit leaves the section as it is
\* (exit_ends_section: it ends it, and thread 2 frees what the guard holds).
P_exit_held == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ld(1), Ex, Ld(1), U>>
                                        ELSE <<P, Wr(1), U, Fl, Ex>>]
\* The same with a pin after the exit, beside the guard that outlived it: the later guard loads
\* cell 1, and the older one drops first. The later pin is nested in the kept section, which ends
\* at the last drop (exit_ends_section: the later pin opens a section of its own, which the older
\* guard's drop ends under it).
P_exit_held_pin == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ex, Pg(10), Lg(1, 10), U, Ug(10)>>
                                            ELSE <<P, Wr(1), U, Fl, Ex>>]
\* What a thread retires before its exit and after it, the guard live at both: the exit submits the
\* first value, the drop of the guard (the owed exit) the second.
P_exit_held_retire == [t \in {1, 2} |-> IF t = 1 THEN <<P, Rt, Ex, Wr(1), U>>
                                               ELSE <<P, Ld(1), U, Ex>>]
\* The flush of an exit that found a guard live runs a drop that drops that guard and keeps another.
\* Thread 1's first retire and flush move the epoch on (node 2 and its filler, node 3, go to its own
\* slot), so node 4 is born after its section's era and the exit's flush frees it at once, inside
\* the exit: the drop leaves the slot and enters it again for guard 11, and the exit is owed to
\* that guard's drop. Thread 2 starts once node 4 is retired; its own section may hold node 4,
\* and then the drop runs on thread 2, which has no guard 10 and keeps a guard 11 of its own.
P_exit_held_dtor == [t \in {1, 2} |-> IF t = 1 THEN <<Pg(10), Lg(1, 10), Rt, Fl, Rt, Ex, Ug(10), Ug(11)>>
                                             ELSE <<After(1, 5), P, Wr(1), U, Fl, Ex, Ug(11)>>]
DtorSwapGuard == DtorOf(4, <<Ug(10), Pg(11), Lg(1, 11)>>)
\* A drop the exit runs pins and keeps its guard: node 1's drop loads cell 2 under it. Thread 1
\* retires node 1 and exits, then drops the guard; thread 2 replaces cell 2's value, retires it
\* and flushes. The exit keeps the ID with the section (exit_gives_kept_id: thread 2's claim may
\* take it over, and its own section's end frees what the guard holds). Whichever thread frees
\* node 1 drops the guard at the end of its program.
P_exit_kept == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), U, Ex, Lg(2, 10), Ug(10)>>
                                        ELSE <<P, Wr(2), U, Fl, Ex, Ug(10)>>]
DtorKeep2 == DtorOf(1, <<Pg(10), Lg(2, 10)>>)
\* A drop that drops the thread's last guard inside a flush, in a section begun after the exit.
\* Thread 1 exits, then pins (guard 10), retires and flushes: node 2 and its filler, node 3, go
\* to its own slot and the epoch moves on. Node 4 is born after the section's era, so the second
\* flush frees it at once and its drop drops guard 10: the slot is left there and the exit runs
\* when the flush is done (late_exit_inside: inside the drop; owed_exit_lost: never). Thread 2
\* starts once node 4 is retired, and may take over the ID.
P_late_inside_flush == [t \in {1, 2} |-> IF t = 1 THEN <<P, U, Ex, Pg(10), Rt, Fl, Rt, Fl, Ug(10)>>
                                                ELSE <<After(1, 7), P, Wr(1), U, Fl, Ex>>]
DtorDropGuard4 == DtorOf(4, <<Ug(10)>>)
\* The same inside a retire (RetireFreq 1). The first two retires fill a batch that thread 1's own
\* slot takes, and move the epoch on; the third retire's node is born after the section's era: the
\* retire submits it, frees it and runs its drop, then the exit. Thread 2 starts once the second
\* retire is done and may allocate before the third, so every node from the fourth on has the drop.
P_late_inside_retire == [t \in {1, 2} |-> IF t = 1 THEN <<P, U, Ex, Pg(10), Rt, Rt, Rt, Ug(10)>>
                                                 ELSE <<After(1, 6), P, Wr(1), U, Fl, Ex>>]
DtorDropGuardFrom4 == [n \in 1 .. MaxNodes |-> IF n >= 4 THEN <<Ug(10)>> ELSE <<>>]
\* A retire after the exit that claims an ID for its epoch advance (every retire's, EpochFreq 1): no
\* exit is registered for that claim, so the retire runs the one it owes, which submits the value
\* and gives the ID back (owed_exit_lost: the thread keeps both). Thread 2 reads meanwhile.
P_late_retire_owed == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), U, Ex, Rt>>
                                               ELSE <<P, Ld(1), U, Ex>>]
\* A guard never dropped. Thread 1 pins at the first epoch, retires one value and flushes it (its own
\* section holds it for good), retires another and exits with the guard live: the exit submits
\* that one, born after the section's era, and it is freed (exit_held_no_flush: it stays in the
\* thread's batch for good). Thread 2, once thread 1 has ended, retires one more, freed too.
P_exit_forgotten == [t \in {1, 2} |-> IF t = 1 THEN <<P, Rt, Fl, Rt, Ex>>
                                             ELSE <<Join(1), P, Rt, U, Fl>>]

\* ------------------------------------------------------------ the leave

\* A reader that pins, loads, drops its guard and parks for good; a writer that replaces the
\* value (retiring the one the reader may hold) and flushes, then does it once more and exits.
\* The reader's drop is the only traversal of its slot: what the writer places there while the
\* reader holds its guard is freed by that drop, and what the writer retires after it skips the
\* left slot (no_leave: the parked reader's slot stays active, and the batches it took wait for
\* good).
P_park == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ld(1), U>>
                                    ELSE <<P, Wr(1), U, Fl, P, Wr(1), U, Fl, Ex>>]
\* The same with the writer retiring a fresh node beside its write, so its batch at the flush
\* holds two nodes and the reader's slot one of them.
P_park_two == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ld(1), U>>
                                        ELSE <<P, Wr(1), Rt, U, Fl, Ex>>]
\* Nested guards: the reader loads under an outer guard, pins and drops a nested guard, loads
\* again, then drops the outer one and parks; the writer replaces the value and flushes
\* meanwhile (leave_pinned: the nested drop leaves the slot while the outer section holds the
\* value).
P_nested == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ld(1), P, U, Ld(1), U>>
                                      ELSE <<P, Wr(1), U, Fl, P, Wr(1), U, Fl, Ex>>]
\* The leave against an insert: thread 1 pins, drops and pins again, while thread 2 retires into
\* its slot and flushes between: an insert whose scan found the slot active may find INVPTR
\* behind its exchange (the rollback), or have its node taken by the next enter.
P_leave_race == [t \in {1, 2} |-> IF t = 1 THEN <<P, U, P, U, P, U, Ex>>
                                          ELSE <<P, Rt, Rt, U, Fl, P, Rt, Rt, U, Fl, Ex>>]
\* The same with one more thread so that the eligible slots change under every scan. With no
\* order between the three threads the check reached no verdict in the 58 minutes of a CI job, so
\* it is in three parts, by where thread 3's pin and drop fall against thread 2's retires
\* (README.md, "Scenarios checked in parts"). Here thread 3 pins once thread 2 has made its first
\* retire: its pin and drop fall under the second retire, the drop and the flush.
P_leave_race3 == [t \in {1, 2, 3} |-> CASE t = 1 -> <<P, U, P, U>>
                                       [] t = 2 -> <<P, Rt, Rt, U, Fl, Ex>>
                                       [] t = 3 -> <<After(2, 2), P, U>>]
\* Thread 3 pins once thread 2 has pinned, and thread 2's second retire waits for thread 3's drop:
\* thread 3's pin and drop fall under the first retire.
P_leave_race3_first == [t \in {1, 2, 3} |-> CASE t = 1 -> <<P, U, P, U>>
                                             [] t = 2 -> <<P, Rt, After(3, 3), Rt, U, Fl, Ex>>
                                             [] t = 3 -> <<After(2, 1), P, U>>]
\* Thread 3 pins before thread 2 starts and drops at any moment after: its slot is active from
\* thread 2's first step on. Thread 2 retires once.
P_leave_race3_pinned == [t \in {1, 2, 3} |-> CASE t = 1 -> <<P, U, P, U>>
                                              [] t = 2 -> <<After(3, 1), P, Rt, U, Fl, Ex>>
                                              [] t = 3 -> <<P, U>>]
\* The leave race of the era tag: thread 1 pins and drops, twice, while threads 2 and 3 each retire
\* a node and flush it padded. Both scans may find thread 1's slot active, thread 1 drops (the tag,
\* then the exchange to INVPTR), and the two inserts exchange into the left slot one after the
\* other: the second finds the first's node, a list, behind its exchange. Without the insert's
\* re-read of the era word (no_insert_recheck) that list stays in the left slot, taken by nobody.
\* With no order between the three threads the check reached no verdict in the 58 minutes of a CI
\* job, so the pins come in order (thread 1's, then thread 2's, then thread 3's: the race needs
\* thread 1's slot active under both scans) and thread 1 pins again once thread 2 is done, its
\* second pin and drop against thread 3's retire and flush (README.md, "Scenarios checked in
\* parts").
P_tag_race == [t \in {1, 2, 3} |-> CASE t = 1 -> <<P, U, After(2, 5), P, U>>
                                    [] t = 2 -> <<After(1, 1), P, Rt, U, Fl>>
                                    [] t = 3 -> <<After(2, 2), P, Rt, U, Fl>>]
\* The tag against the activation: thread 1 drops its guard and pins again and keeps the second
\* guard, while thread 2 flushes one padded node into its slot. An insert that passed its checks
\* in the first section may exchange in after the drop's tag store and before the next pin's
\* exchange (INVPTR behind it: the rollback), or between the leave's tag store and its exchange
\* (the tag read behind the insert's exchange: the node taken back), or after the pin's exchange
\* (the tag clear stored before it: the node counted). With the clear stored after the exchange
\* (tag_clear_late) the last case reads the old tag and takes its node back out of an active
\* slot, leaving the pinned thread's reservation inactive.
P_tag_late == [t \in {1, 2} |-> IF t = 1 THEN <<P, U, P>>
                                          ELSE <<Rt, Fl>>]
\* A pin whose epoch did not move: thread 1 pins, loads, drops, pins again (nothing moved the epoch
\* meanwhile) and loads, while thread 2 replaces the value and retires the old one. A pin that
\* skips the activation (pin_skips_activation) leaves the slot inactive under the second guard,
\* so the retire frees what thread 1 holds.
P_pin_skips == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ld(1), U, P, Ld(1), U>>
                                          ELSE <<Wr(1)>>]
\* The same pin and drop pairs with writers that flush and exit: the activation by exchange and the
\* publication only when the epoch moved, all the way to the exits.
P_pin_react == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ld(1), U, P, Ld(1), U, P, Ld(1), U, Ex>>
                                          ELSE <<Wr(1), Fl, Wr(1), Fl, Ex>>]
\* The shape of a workload that failed under Miri on kovan 0.2.4: one writer replaces a shared
\* value and submits it at once, while readers each pin, load the value, read it under the guard
\* and drop the guard, again and again. Under Miri one reader's drop (its leave and the drain
\* after it) freed the value another reader was still reading, through two orderings this model
\* takes as sequentially consistent (README.md, "Not modelled"). These programs run that shape
\* in every interleaving the model allows. Thread 1 is the writer: it pins, swaps cell 1 to a
\* fresh node (retiring node 1, the value the readers hold), drops its guard and flushes, so its
\* batch of one is placed padded, one filler for each reader slot it finds eligible (RetireFreq 2:
\* the write's retire only fills the batch, as the code's first retire of 64 does). Threads 2 and
\* 3 are the readers, each with two sections of pin, load and drop. A reader's first pin
\* publishes the epoch; a second pin that finds the epoch unchanged takes the fast path: the slot
\* activated by its exchange, nothing published. A pointer a reader loaded is held, and may be
\* read, until its guard drops, so a free under it breaks NoUseAfterFree.
\* The three threads with no order between them are past the budget of one configuration (the
\* run passed 800 thousand distinct states in three minutes on one worker, its queue still
\* growing), so the writer starts at a chosen point of each reader's program, and the two programs
\* below cover the shape in two halves.
\* Both readers on the fast path while the writer runs. The writer starts once reader 2 has pinned
\* its second section and reader 3 has loaded node 1 in its second section; nothing moved the
\* epoch before, so both second pins took the fast path. Reader 2's load then meets the swap and
\* both epoch advances in every order (node 1 or the fresh node, a raise, an escalation), and both
\* readers' drops (their leaves, traversals and drains) race the writer's swap, retire, drop and
\* padded flush, and each other, in every order. pin_skips_activation: the fast-path pins activate
\* nothing, the flush's scan finds no reader slot active, and the flush frees node 1 while reader 3
\* holds it. early_free: the flush places the batch in both readers' slots (its count 2), and one
\* reader's drop takes the count to zero with its traversal and frees node 1 in its drain while
\* the other reader holds it, the free Miri saw.
P_swap_readers == [t \in {1, 2, 3} |-> IF t = 1 THEN <<After(2, 4), After(3, 5), P, Wr(1), U, Fl>>
                                                ELSE <<P, Ld(1), U, P, Ld(1), U>>]
\* A reader that drops its guard and pins again while the flush places. The writer starts once
\* reader 2 has loaded node 1 in its first section and reader 3 has loaded it in its second (fast
\* path) section. Reader 2 waits until the writer has dropped its guard, then drops its own (the
\* tag, the exchange to INVPTR), pins again, loads and drops while the flush's scan and inserts
\* run: an insert meets the tag before or after the leave's exchange (the rollback, the undo), or
\* the next pin's activation. Reader 3 keeps node 1 until reader 2 has ended, then drops its
\* guard, so reader 2's drop and drain run while the other reader still reads.
\* tag_clear_late (the pin clears the tag after its exchange) lets an insert take its node back
\* out of reader 2's active slot.
P_swap_readers_turn == [t \in {1, 2, 3} |->
                          CASE t = 1 -> <<After(2, 2), After(3, 5), P, Wr(1), U, Fl>>
                            [] t = 2 -> <<P, Ld(1), After(1, 5), U, P, Ld(1), U>>
                            [] t = 3 -> <<P, Ld(1), U, P, Ld(1), After(2, 7), U>>]
\* The leave against an insert, once, with the reader parked for good after: thread 2 retires a
\* node and flushes while thread 1 drops its guard, and exits. The insert that finds INVPTR must
\* roll back, since no enter of thread 1 will ever take the word (no_rollback, as a lasso).
P_leave_park == [t \in {1, 2} |-> IF t = 1 THEN <<P, U>> ELSE <<P, Rt, U, Fl, Ex>>]
\* A flush short of nodes: thread 1 holds a reservation while thread 2 retires one fresh node
\* and flushes (one filler for thread 1's slot), then thread 1 drops its guard and parks.
P_flush_pad == [t \in {1, 2} |-> IF t = 1 THEN <<P, After(2, 4), U>>
                                         ELSE <<P, Rt, U, Fl>>]
\* Two readers hold reservations while a thread retires one node and exits: two fillers. The
\* second reader pins once the first has (the two run the same program, so the other order is the
\* same check with the readers' names exchanged); with their pins free to overlap the check ran
\* past the budget of one configuration.
P_exit_pad2 == [t \in {1, 2, 3} |-> CASE t = 1 -> <<P, After(3, 4), U>>
                                     [] t = 2 -> <<After(1, 1), P, After(3, 4), U>>
                                     [] t = 3 -> <<P, Rt, U, Ex>>]
\* A drop whose destructor retires: the batch a flush places is freed at once (no slot active)
\* and its value's drop retires two more nodes and pins, so the flush places again (DtorRtRtPU).
P_flush_chain == [t \in {1} |-> <<P, Wr(1), U, Fl>>]
\* The same at the exit.
P_exit_chain_leave == [t \in {1} |-> <<P, Wr(1), U, Ex>>]
\* The chain of drops DtorChain at the exit, the retire of node 1 not submitted (a batch of
\* two): the exit places it, the drain after the placement runs node 1's drop, which retires
\* node 3 into the emptied batch, and the exit's second round places that.
P_exit_chain_leave1 == [t \in {1} |-> <<P, Wr(1), U, Ex>>]
\* A destructor that loads (DtorR2) while another thread replaces and retires what it loads, run
\* by a flush (nested_destructors: its pin enters no slot, the loads unprotected).
\* In two parts (see After).
P_flush_dtor_load == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), U, Fl, Ex>>
                                               ELSE <<After(1, 1), P, Wr(2), U, Fl, P, Wr(2), U, Fl,
                                                      Ex>>]
P_flush_dtor_load_2first == [t \in {1, 2} |-> IF t = 1 THEN <<After(2, 1), P, Wr(1), U, Fl, Ex>>
                                                      ELSE <<P, Wr(2), U, Fl, P, Wr(2), U, Fl, Ex>>]

\* ------------------------------------------------------------ re-entrance with helping

\* Thread 1 caches a batch holding node 1 (whose drop retires) and retires on a batch and
\* epoch boundary, helping thread 2's slow path, whose drain frees the cache.
P_help_dtor == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), Rt, U, P, Rt, U>>
                                          ELSE <<P, U, P, U>>]
\* Thread 1 caches node 1's batch at a transition that then takes the slow path; thread 2's
\* retires place a node in thread 1's slot, then its epoch advance helps thread 1. Node 1's drop
\* reads cell 2, replaces it and retires the value it read in a batch of two.
P_slow_dtor == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), Rt, U, P, U>>
                                          ELSE <<After(1, 4), Rt, Rt>>]
\* A slow path that frees (slow_path_frees). Thread 1's pin takes the slow path (one attempt).
\* Thread 2 replaces cell 1 (retiring node 1, whose drop reads cell 2 and replaces it) and
\* retires three more nodes: its two batches of two are placed in thread 1's slot while the pin
\* is pending, the first (holding node 1) is taken onto the cache by the slow path's pass, and
\* the second, detached once the slot is closed, makes the traversal free the full cache. The
\* drop then runs with the slot closed: the value it read is retired into a batch no slot takes
\* and freed while the drop still holds it. Unmutated, the drop runs after the republication.
P_slow_frees == [t \in {1, 2} |-> IF t = 1 THEN <<P, U>>
                                          ELSE <<Wr(1), Rt, Rt, Rt>>]
\* A slow-path hand-over (thread 1's pin, pending once thread 2's first flush advanced the
\* epoch under it, completed by thread 2's second flush) racing thread 3's third retire into
\* thread 1's slot (its first two only fill the batch). With thread 3 free to start at any point
\* after thread 2's first retire the check reached no verdict in the 58 minutes of a CI job, so it
\* is in two parts (README.md, "Scenarios checked in parts").
\* Thread 3's two fillers come first, then thread 1's pin and thread 2's retire and flush with no
\* order between them; thread 3's third retire starts once thread 2 has flushed, against thread
\* 2's second retire and flush. Thread 1 keeps its guard.
P_hand_over == [t \in {1, 2, 3} |-> CASE t = 1 -> <<After(3, 3), P>>
                                [] t = 2 -> <<P, U, After(3, 3), Rt, Fl, Rt, Fl>>
                                [] t = 3 -> <<After(2, 2), Rt, Rt, After(2, 5), Rt>>]
\* The same with thread 1's drop free to fall anywhere after its pin, thread 3's third retire
\* starting once thread 2 has made its second retire: against the second flush, the hand-over's.
P_hand_over_drop == [t \in {1, 2, 3} |-> CASE t = 1 -> <<After(3, 3), P, U>>
                                     [] t = 2 -> <<P, U, After(3, 3), Rt, Fl, Rt, Fl>>
                                     [] t = 3 -> <<After(2, 2), Rt, Rt, After(2, 6), Rt>>]
\* A reader pinned at the first epoch loads a value the writer allocated later, which the writer
\* then retires in a batch of late values only (two fillers first place the early one).
P_era == [t \in {1, 2} |-> IF t = 1 THEN <<P, After(2, 8), Ld(1), Ld(1), U>>
                                    ELSE <<After(1, 1), P, U, Rt, Fl, P, Wr(1), Rt, Rt, Wr(1), Wr(1), U, Fl>>]
\* Node 1's drop, run by thread 1's exit, reads cell 2 while thread 2 writes cell 2 at a later
\* epoch, in batches of late values only.
P_exit_raw == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), Rt, U, After(2, 8), Ex>>
                                        ELSE <<After(1, 4), P, U, Rt, Fl, P, Wr(2), Rt, Rt, Wr(2), Wr(2), U, Fl>>]
\* Thread 1 caches node 1, whose drop retires (a fast transition takes node 1's batch from its
\* own slot onto the cache, which nothing drains), then retires twice with no guard, the
\* retires advancing the epoch under thread 2's transition, which takes the slow path; thread
\* 1's next transition frees the cache (nothing cached past one traversal), or its next retire
\* helps thread 2 first.
P_reenter == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), Rt, U, P, U, Rt, Rt, P, U>>
                                        ELSE <<After(1, 6), P, U>>]
\* A drop run by the full-cache free of a help re-enters the help (cache_copied). Threads 2 and
\* 3 pin and stay in the slow path, each with a request pending (one attempt; the retires'
\* advances move the epoch under both). Thread 1, with no guard, replaces cell 1 and retires
\* five more nodes, RetireFreq 3: the first batch (nodes 1, 3, 4, born at the first epoch) is
\* placed in both pending slots. The second (nodes 5 to 7) is born after both slots' eras, so no
\* slot takes it and its count is zero at once: the submission puts it on thread 1's cache. The
\* retire's help then takes thread 2's list (the first batch) and its traversal finds the cache
\* full (cache 0): node 5's drop, run by that free, retires, and the help it makes reaches
\* thread 3's request, whose traversal finds the same cache still in its cell (cache_copied)
\* and frees the second batch again.
\* With no order between the three threads the check reached no verdict in the 58 minutes of a CI
\* job, so the two requests come one after the other, in two parts (README.md, "Scenarios checked in
\* parts"). Here thread 2 pins once thread 1 has made its first two operations, and thread 3 once
\* thread 2 has dropped its guard. The help of thread 1's last retire answers thread 2's request and
\* frees the full cache; the drop of node 5 retires, and that retire's help reaches thread 3's
\* request, pending by then.
P_reenter_help == [t \in {1, 2, 3} |-> CASE t = 1 -> <<Wr(1), Rt, Rt, Rt, Rt, Rt>>
                                       [] t = 2 -> <<After(1, 2), P, U>>
                                       [] t = 3 -> <<After(2, 3), P, U>>]
\* The same with thread 2 keeping its guard, so its slot stays active to the end, and thread 3
\* pinning once thread 2's pin has ended. Neither reader drops.
P_reenter_help_held == [t \in {1, 2, 3} |-> CASE t = 1 -> <<Wr(1), Rt, Rt, Rt, Rt, Rt>>
                                            [] t = 2 -> <<After(1, 2), P>>
                                            [] t = 3 -> <<After(1, 2), After(2, 2), P>>]
\* A retire's help frees a batch (the version of the scenario above for a guard that releases
\* its slot at the drop: no cache is left behind, so the batch comes from a pending slow path).
\* Thread 2's pin has its slot active while thread 1, with no guard, replaces cell 1 (retiring
\* node 1, whose drop retires) and retires two fresh nodes: the first batch it can place holds
\* node 1 and a node of its own, placed in thread 2's slot. The retires advance the epoch under
\* thread 2's transition, which takes the slow path; the next retire helps it, the helper takes
\* the batch from thread 2's slot onto the cache, and the drain at the end of the help frees it
\* inside the retire, so node 1's drop retires while the retire that helps is still running.
P_reenter_rt == [t \in {1, 2} |-> IF t = 1 THEN <<Wr(1), Rt, Rt>>
                                           ELSE <<P, U>>]

\* One thread: a flush with no guard leaves its reservation at epoch 0, so the retire after it
\* frees its batch at once, outside any guard: the drop of that batch's value pins (outermost,
\* a transition inside the retire), loads cell 1 and drops its guard.
P_reentrant == [t \in {1} |-> <<P, Wr(1), U, Fl, Rt>>]
DtorR1At3 == DtorOf(3, DRead(1))

\* ------------------------------------------------------------ recycling (Recycle)

\* How to read a program: P pins (kovan::pin(), a guard), U drops that guard, Ld(c) loads cell c
\* under the guard and keeps the pointer until the guard drops, Wr(c) puts a new node in cell c
\* (a recycled one when the pool has any) and retires the node it replaced with
\* retire_reclaimable, Rt retires a node never published, Fl is kovan::flush(), Ex is the
\* thread's exit, After(t, n) waits until thread t has done its first n operations. TLC tries
\* every interleaving of the two programs, so each comment below says what the scenario makes
\* possible, not one fixed order of events.

\* The basic case. Thread 1 reads cell 1 and holds what it read, drops its guard, then reads
\* again. Thread 2 keeps replacing cell 1 and flushes between its writes, so the nodes it
\* retired can be freed into the pool and its later writes can take them back: a node may be
\* reused while thread 1 still reads the cell. The check is that thread 1 never holds a node
\* that went to the pool or came back as a new object while its guard lived. In two parts (see
\* After).
P_recycle == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ld(1), Ld(1), U, P, Ld(1), U, Ex>>
                                        ELSE <<After(1, 1), P, Wr(1), U, Fl, P, Wr(1), U, Fl, P,
                                               Wr(1), U, Ex>>]
P_recycle_2first == [t \in {1, 2} |-> IF t = 1 THEN <<After(2, 1), P, Ld(1), Ld(1), U, P, Ld(1), U,
                                                      Ex>>
                                               ELSE <<P, Wr(1), U, Fl, P, Wr(1), U, Fl, P, Wr(1), U,
                                                      Ex>>]
\* Recycling inside the walk that frees. Thread 1 retires node 1 (by replacing it) and then a
\* fresh node, so both can sit in one batch, which kovan's walk frees fresh node first. Node 1's
\* own drop (DtorRW2Recycle) pins, reads cell 2, replaces it and drops its guard: when it runs
\* inside that walk, its write can take from the pool the very node the same walk freed a step
\* before. Meanwhile thread 2 replaces cell 2 and reads it. The check is that kovan's walk
\* never reads or writes a node after handing it to the pool, even when the next node's drop
\* reuses it at once, and that no reader's pointer changes object under its guard.
\* The two at once (thread 2 replacing cell 2, then reading it) ran past an hour on four workers,
\* so the scenario is checked in two halves, each with every safety invariant. The writer's side:
\* thread 2 replaces cell 2 while node 1's drop, inside thread 1's walk, reads cell 2 and replaces
\* it (possibly with a node that walk freed). The writer's side is itself in two parts (see After).
P_recycle_dtor_write == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), Rt, U, Fl, Ex>>
                                                   ELSE <<After(1, 1), P, Wr(2), U, Fl, Ex>>]
P_recycle_dtor_write_2first == [t \in {1, 2} |-> IF t = 1 THEN <<After(2, 1), P, Wr(1), Rt, U, Fl,
                                                                 Ex>>
                                                          ELSE <<P, Wr(2), U, Fl, Ex>>]
\* The reader's side: thread 2 holds cell 2's value under a guard while node 1's drop replaces it.
P_recycle_dtor_read == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), Rt, U, Fl, Ex>>
                                                  ELSE <<P, Ld(2), U, Ex>>]
\* Node 1's drop (its value's Drop, run by dealloc before the node goes to the pool): a guard,
\* a read of cell 2, a write of cell 2 that may take a node from the pool, the guard dropped.
DtorRW2Recycle == DtorOf(1, <<P, Ld(2), Wr(2), U>>)
\* A recycler whose epoch lags. Thread 1 pins at the first epoch and waits there while
\* thread 2 writes and flushes three times. Each flush moves the epoch on, so thread 2's later
\* nodes are stamped with later epochs than thread 1's slot publishes; such a node can be
\* retired and freed into the pool without waiting for thread 1. Then thread 1, whose cached
\* epoch is still the first one, writes: it can take back a node thread 2 stamped later. Under
\* stale_reuse that node goes out with its old, later birth epoch, later than the epoch thread
\* 1's own RetiredNode::new() would have stamped. Thread 2 reads the cell while this happens.
\* A node handed to the pool while the walk that freed it still reads it. Thread 2 retires two
\* nodes with no other guard live, so each is freed at once into the pool; thread 1's write can
\* take a freed node between the walk's free of it and the walk's next read (read_after_dealloc
\* reads batch_next there).
P_recycle_walk == [t \in {1, 2} |-> IF t = 1 THEN <<Wr(1)>>
                                            ELSE <<P, Wr(1), Wr(1), U, Fl>>]
\* Thread 2 starts once thread 1 has pinned, as the scenario has it (the first epoch is thread 1's);
\* with no order between the two pins the check ran past the budget of one configuration.
P_recycle_lag == [t \in {1, 2} |-> IF t = 1 THEN <<P, After(2, 13), Wr(1), U, Fl>>
                                            ELSE <<After(1, 1), P, Wr(1), U, Fl, P, Wr(1), U, Fl, P,
                                                   Wr(1), U, Fl, P, Ld(1), U>>]
\* dealloc inside retire, on the same thread. One thread: its flush frees node 1 into the pool;
\* then a write with no guard takes node 1 back and retires the node it replaced. No slot can
\* hold that batch (the thread's own slot was released by the flush), so the retire frees it at
\* once, which runs that node's dealloc inside the retire call, on the writing thread. Under
\* pool_lock_held the write still holds the pool's lock at that moment.
P_pool_lock == [t \in {1} |-> <<P, Wr(1), U, Fl, Wr(1)>>]
\* Step counting with recycling, the basic case, cut down from P_recycle so that counting every
\* operation's steps stays small enough to check: thread 1 reads cell 1 in two guards; thread 2
\* replaces cell 1 three times, flushing after the first two writes, so a later write can take
\* back a node an earlier one retired while thread 1 reads (RC_wit_wf_reuse shows that happens).
\* The check: no operation of either thread takes more steps than its bound, the bound counting
\* every node object (each reuse of an id is one more object). In two parts (see After).
P_wf_recycle == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ld(1), U, P, Ld(1), U>>
                                           ELSE <<After(1, 1), P, Wr(1), U, Fl, P, Wr(1), U, Fl, P,
                                                  Wr(1), U>>]
P_wf_recycle_2first == [t \in {1, 2} |-> IF t = 1 THEN <<After(2, 1), P, Ld(1), U, P, Ld(1), U>>
                                                  ELSE <<P, Wr(1), U, Fl, P, Wr(1), U, Fl, P, Wr(1),
                                                         U>>]
\* Step counting with reuse inside a walk, cut down from P_recycle_dtor_write: thread 1 retires
\* node 1 (by replacing it) and a fresh node, then flushes; node 1's drop (DtorRW2Recycle), run
\* inside the walk that frees its batch, reads and replaces cell 2, and can take back the node the
\* walk freed a step before (RC_wit_wf_dtor_reuse shows that happens); thread 2 replaces cell 2
\* and flushes. The check: the walk's operation, and each operation the drop runs, counted on its
\* own, stay within their bounds. In two parts (see After).
P_wf_recycle_dtor == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), Rt, U, Fl>>
                                                ELSE <<After(1, 1), P, Wr(2), U, Fl>>]
P_wf_recycle_dtor_2first == [t \in {1, 2} |-> IF t = 1 THEN <<After(2, 1), P, Wr(1), Rt, U, Fl>>
                                                       ELSE <<P, Wr(2), U, Fl>>]

\* ------------------------------------------------------------ liveness and bounds

\* Thread 1 exits (releasing its tid, parking what it cannot place) while thread 2 first pins,
\* loads, retires and flushes; only thread 2 need be scheduled fairly.
P_stall == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), U, Ex>>
                                     ELSE <<P, Ld(1), U, Rt, Fl>>]
\* A pinner with one fast attempt against a thread that retires (helps, then advances the
\* epoch) again and again: a flush with nothing in the batch does neither, so the advances are
\* the retires'. In two parts (see After), named the other way round: P_wf_pin is the part in
\* which the retiring thread makes its first operation before the pinner starts, where all three
\* pins meet the retires (no_help is caught there), and P_wf_pin_1first has the pinner's first pin
\* made before the retiring thread starts.
P_wf_pin == [t \in {1, 2} |-> IF t = 1 THEN <<After(2, 1), P, U, P, U, P, U>>
                                      ELSE <<P, U, Rt, Rt, Rt, Rt>>]
P_wf_pin_1first == [t \in {1, 2} |-> IF t = 1 THEN <<P, U, P, U, P, U>>
                                             ELSE <<After(1, 1), P, U, Rt, Rt, Rt, Rt>>]
\* Step counts of exits and flushes running drops: P_exit_dtor's two threads, in two parts (see
\* After), since counting every operation's steps with no order between the two first pins ran
\* close to the limit of one job. RC_wit_wf_undo and RC_wit_wf_undo_2first show that each part
\* still reaches the insert that finds its slot left.
P_wf_exit == [t \in {1, 2} |-> IF t = 1 THEN <<P, Wr(1), Rt, U, Ex>>
                                       ELSE <<After(1, 1), P, Wr(2), U, Fl, Ex>>]
P_wf_exit_2first == [t \in {1, 2} |-> IF t = 1 THEN <<After(2, 1), P, Wr(1), Rt, U, Ex>>
                                              ELSE <<P, Wr(2), U, Fl, Ex>>]
\* A pinner whose every transition takes the slow path, advancing the epoch between its pins,
\* against a thread whose retire helps it from its second request on.
P_help_follows == [t \in {1, 2} |-> IF t = 1 THEN <<P, U, Rt, P, U, Rt, P, U, Rt, P, U, Rt, P, U,
                                                      Rt, P, U>>
                                            ELSE <<After(1, 2), P, U, Rt>>]
\* The same, the flush free to help the pinner's first request, whose seqno is 0: the helper's
\* check of that request can read a later request's INVPTR with the 0 its self-completion left.
P_help_torn == [t \in {1, 2} |-> IF t = 1 THEN <<P, U, Rt, P, U, Rt, P, U, Rt, P, U, Rt, P, U>>
                                         ELSE <<P, U, Rt>>]
\* A loader against a writer that advances the epoch at every retire.
P_wf_load == [t \in {1, 2} |-> IF t = 1 THEN <<P, Ld(1), Ld(1), U>>
                                       ELSE <<P, Wr(1), Wr(1), Wr(1), U>>]

ThreadEnds(t) == <>(pc[t] = "Done")
Thread2Ends == ThreadEnds(2)
Fair2 == SpecW /\ WF_allvars(StepW(2))
\* Every node retired is eventually released: its batch's count reaches zero.
Released(n) == LET r == IF nbl[n] < 0 THEN n ELSE nbl[n]
               IN r \in Nodes /\ nro[r] = 0 /\ nbl[r] < 0
DrainLive == <>[](\A n \in Nodes : nst[n] = "retired" => Released(n))
\* The node allocated last (the last thread's, or a filler of its batch) is eventually released, though a reader
\* stays in one critical section for good: born after the reader's reservation, its batch skips
\* the reader's slot.
LastReleased == <>[](nst[nalloc] = "retired" => Released(nalloc))
\* Every retired value is eventually freed. In words: from some moment on ("<>[]", eventually and
\* then for good), no node is in the state "retired" (each one retired has been freed). The
\* scenario that checks it has one thread retire a value without pinning, flush, and then live on
\* without exiting: unless that flush submits the value, nothing ever frees it.
RetiredFreed == <>[](\A n \in Nodes : nst[n] # "retired")
\* A section that never ends holds what was born by its epoch, and nothing else: from some moment
\* on, every node still retired was born at the first epoch, the one that section pinned at.
YoungFreed == <>[](\A n \in Nodes : nst[n] = "retired" => nbe[n] = 1)
=============================================================================
