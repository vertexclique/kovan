---- MODULE chan_wait ----
(***************************************************************************)
(* The wait lists (waitlist.rs) and the signals in them (signal.rs), one    *)
(* action per load, exchange, swap or counter operation. A list operation    *)
(* works on loc[t].l and, where it has one, on the party's own signal        *)
(* loc[t].sg. A scan is one action a slot; loc[t].i is the slot it is at.    *)
(* An entry of a list is one node: the pair of its signal and its ticket,    *)
(* which no other entry of the list has, so equal pairs are equal pointers.  *)
(***************************************************************************)
EXTENDS chan_state

State(s) == sig[s].st
SetState(s, x) == sig' = [sig EXCEPT ![s].st = x]

\* The list's part of a party's locals, as it is outside a list operation.
Clear(r) == [r EXCEPT !.i = 0, !.cur = NULL, !.tk = 0, !.pres = 0, !.seen = 0, !.old = NULL,
                      !.more = FALSE, !.ws = NULL, !.w = NULL, !.l = NULL]

LastOfChunk(i) == i % Slots = 0

\* ---------------------------------------------------------------------------
\* WaitList::register, waitlist.rs:244-282. Leaves the slot in loc[t].at.
\* ---------------------------------------------------------------------------

\* 245: count.fetch_add. (Planted defect: raised only after the entry is in.)
RegCount(t) ==
    /\ At(t, "rg_count")
    /\ count' = IF "count_late" \in Seeded THEN count ELSE [count EXCEPT ![loc[t].l] = @ + 1]
    /\ Jump(t, "rg_ticket")
    /\ UNCHANGED <<queueV, roomV, handV, slot, tick, sigV, partyV, ghostV, loc>>

\* 246: tickets.fetch_add
RegTicket(t) ==
    /\ At(t, "rg_ticket")
    /\ tick' = [tick EXCEPT ![loc[t].l] = @ + 1]
    /\ loc' = [loc EXCEPT ![t].tk = tick[loc[t].l], ![t].i = 1]
    /\ Jump(t, "rg_slot")
    /\ UNCHANGED <<queueV, roomV, handV, slot, count, sigV, partyV, ghostV>>

\* The slot after loc[t].i, or the end of the chunk (279-280).
RegNextSlot(t) ==
    IF LastOfChunk(loc[t].i)
    THEN Jump(t, "rg_chunk") /\ loc' = [loc EXCEPT ![t].cur = NULL]
    ELSE Jump(t, "rg_slot") /\ loc' = [loc EXCEPT ![t].cur = NULL, ![t].i = @ + 1]

\* 260: slot.load
RegSlot(t) ==
    /\ At(t, "rg_slot")
    /\ LET e == slot[loc[t].l][loc[t].i] IN
         /\ loc' = [loc EXCEPT ![t].cur = e]
         /\ Jump(t, IF e = NULL THEN "rg_take" ELSE "rg_state")
    /\ UNCHANGED sharedV

\* 264: is_notified of the entry found: one that still waits keeps its slot.
\* (Planted defect: it does not.)
RegState(t) ==
    /\ At(t, "rg_state")
    /\ IF State(loc[t].cur.sg) = "W" /\ "takeover_live" \notin Seeded
       THEN RegNextSlot(t)
       ELSE Jump(t, "rg_take") /\ UNCHANGED loc
    /\ UNCHANGED sharedV

\* 267-277: the exchange of the slot. Lost: the next slot, not this one again.
RegTake(t) ==
    /\ At(t, "rg_take")
    /\ LET l == loc[t].l
           i == loc[t].i
           r == loc[t]
       IN IF slot[l][i] = r.cur
          THEN /\ slot' = [slot EXCEPT ![l][i] = [sg |-> r.sg, tk |-> r.tk]]
               /\ LET after == IF r.cur = NULL THEN "count_late" \in Seeded
                               ELSE "count_late" \notin Seeded
                  IN IF after
                     THEN /\ Jump(t, IF r.cur = NULL THEN "rg_late" ELSE "rg_uncount")
                          /\ loc' = [loc EXCEPT ![t].at = i, ![t].cur = NULL]
                     ELSE Return(t) /\ loc' = [loc EXCEPT ![t] = [Clear(@) EXCEPT !.at = i]]
          ELSE /\ RegNextSlot(t)
               /\ UNCHANGED slot
    /\ UNCHANGED <<queueV, roomV, handV, count, tick, sigV, partyV, ghostV>>

\* 271-275: the entry it put out was counted.
RegUncount(t) ==
    /\ At(t, "rg_uncount")
    /\ count' = [count EXCEPT ![loc[t].l] = @ - 1]
    /\ loc' = [loc EXCEPT ![t] = Clear(@)]
    /\ Return(t)
    /\ UNCHANGED <<queueV, roomV, handV, slot, tick, sigV, partyV, ghostV>>

\* The planted defect "count_late" only.
RegLate(t) ==
    /\ At(t, "rg_late")
    /\ count' = [count EXCEPT ![loc[t].l] = @ + 1]
    /\ loc' = [loc EXCEPT ![t] = Clear(@)]
    /\ Return(t)
    /\ UNCHANGED <<queueV, roomV, handV, slot, tick, sigV, partyV, ghostV>>

\* next_chunk, 193-213: chunk.next.load, and the exchange that links a new chunk.
RegChunk(t) ==
    /\ At(t, "rg_chunk")
    /\ IF Len(slot[loc[t].l]) > loc[t].i
       THEN Jump(t, "rg_slot") /\ loc' = [loc EXCEPT ![t].i = @ + 1]
       ELSE Jump(t, "rg_link") /\ UNCHANGED loc
    /\ UNCHANGED sharedV

RegLink(t) ==
    /\ At(t, "rg_link")
    /\ LET l == loc[t].l IN
         slot' = IF Len(slot[l]) = loc[t].i THEN [slot EXCEPT ![l] = @ \o NoSlots] ELSE slot
    /\ loc' = [loc EXCEPT ![t].i = @ + 1]
    /\ Jump(t, "rg_slot")
    /\ UNCHANGED <<queueV, roomV, handV, count, tick, sigV, partyV, ghostV>>

\* ---------------------------------------------------------------------------
\* The walk over the slots, waitlist.rs:216-226: at the start of a chunk `next` is loaded,
\* and says whether another chunk follows this one.
\* ---------------------------------------------------------------------------

ScanFrom(slotLabel, nextLabel) == IF OneChunk THEN slotLabel ELSE nextLabel

LoadsMore(t) == Len(slot[loc[t].l]) >= loc[t].i + Slots

\* Where a walk goes after slot loc[t].i: the next slot, the next chunk, or its end.
AfterSlot(t, slotLabel, nextLabel) ==
    IF ~LastOfChunk(loc[t].i) THEN slotLabel ELSE IF loc[t].more THEN nextLabel ELSE "end"

\* ---------------------------------------------------------------------------
\* WaitList::notify_one, waitlist.rs:287-336
\* ---------------------------------------------------------------------------

StartScan(r, p) == [r EXCEPT !.pres = p, !.i = 1, !.seen = 0, !.old = NULL, !.more = FALSE]

\* 288-291: count.load
NoCount(t) ==
    /\ At(t, "no_count")
    /\ LET p == count[loc[t].l] IN
         IF p = 0
         THEN Return(t) /\ loc' = [loc EXCEPT ![t] = Clear(@)]
         ELSE /\ Jump(t, ScanFrom("no_slot", "no_next"))
              /\ loc' = [loc EXCEPT ![t] = StartScan(@, p)]
    /\ UNCHANGED sharedV

\* 317-319: the scan is over: the oldest entry seen is taken, or there is none.
ScanEnd(t, r) ==
    IF r.old = NULL
    THEN Return(t) /\ loc' = [loc EXCEPT ![t] = Clear(@)]
    ELSE Jump(t, "no_take") /\ loc' = [loc EXCEPT ![t] = r]

\* 220: chunk.next.load, then 303: the scan stops once it has seen what the count said.
NoNext(t) ==
    /\ At(t, "no_next")
    /\ LET r == [loc[t] EXCEPT !.more = LoadsMore(t)] IN
         IF r.seen = r.pres
         THEN ScanEnd(t, r)
         ELSE Jump(t, "no_slot") /\ loc' = [loc EXCEPT ![t] = r]
    /\ UNCHANGED sharedV

\* 306-315: slot.load; then 303 for the next one.
NoSlot(t) ==
    /\ At(t, "no_slot")
    /\ LET e   == slot[loc[t].l][loc[t].i]
           r0  == loc[t]
           old == IF e = NULL THEN r0.old
                  ELSE IF r0.old = NULL THEN [i |-> r0.i, e |-> e]
                  ELSE IF e.tk < r0.old.e.tk THEN [i |-> r0.i, e |-> e] ELSE r0.old
           r   == [r0 EXCEPT !.old = old, !.seen = IF e = NULL THEN @ ELSE @ + 1]
           to  == AfterSlot(t, "no_slot", "no_next")
       IN IF to = "end" \/ (to = "no_slot" /\ r.seen = r.pres)
          THEN ScanEnd(t, r)
          ELSE Jump(t, to) /\ loc' = [loc EXCEPT ![t] = [r EXCEPT !.i = @ + 1]]
    /\ UNCHANGED sharedV

\* 320 (take, 231-239): the exchange that takes the entry out, then the count.
NoTake(t) ==
    /\ At(t, "no_take")
    /\ LET l == loc[t].l
           o == loc[t].old
       IN IF slot[l][o.i] = o.e
          THEN /\ slot' = [slot EXCEPT ![l][o.i] = NULL]
               /\ loc' = [loc EXCEPT ![t].ws = o.e.sg, ![t].old = NULL]
               /\ Jump(t, "no_uncount")
          ELSE /\ loc' = [loc EXCEPT ![t].old = NULL]
               /\ Jump(t, "no_again")
               /\ UNCHANGED slot
    /\ UNCHANGED <<queueV, roomV, handV, count, tick, sigV, partyV, ghostV>>

NoUncount(t) ==
    /\ At(t, "no_uncount")
    /\ count' = [count EXCEPT ![loc[t].l] = @ - 1]
    /\ Jump(t, "no_try")
    /\ UNCHANGED <<queueV, roomV, handV, slot, tick, sigV, partyV, ghostV, loc>>

\* 322: try_notify (signal.rs:157-166, 482-491): the exchange of the signal's state; the
\* thread is unparked, or the waker woken, by the steps that follow.
NoTry(t) ==
    /\ At(t, "no_try")
    /\ LET s == loc[t].ws IN
         IF State(s) = "W"
         THEN /\ SetState(s, "N")
              /\ Jump(t, IF sig[s].async THEN "wk_or" ELSE "wk_unpark")
              /\ UNCHANGED loc
         ELSE /\ Jump(t, "no_again")
              /\ loc' = [loc EXCEPT ![t].ws = NULL]
              /\ UNCHANGED sig
    /\ UNCHANGED <<queueV, roomV, handV, listV, nsig, partyV, ghostV>>

\* 331-334: the count again, and another scan.
NoAgain(t) ==
    /\ At(t, "no_again")
    /\ LET p == count[loc[t].l] IN
         IF p = 0
         THEN Return(t) /\ loc' = [loc EXCEPT ![t] = Clear(@)]
         ELSE /\ Jump(t, ScanFrom("no_slot", "no_next"))
              /\ loc' = [loc EXCEPT ![t] = StartScan(@, p)]
    /\ UNCHANGED sharedV

\* ---------------------------------------------------------------------------
\* The wake of a signal's owner. Returns from the list operation, or, for notify_all, to its
\* next slot ("na_after").
\* ---------------------------------------------------------------------------

\* Thread::unpark, signal.rs:150, 163: the token of the owner's thread.
WakeUnpark(t) ==
    /\ At(t, "wk_unpark")
    /\ tok' = [tok EXCEPT ![loc[t].ws[1]] = TRUE]
    /\ loc' = [loc EXCEPT ![t] = IF Head(stack[t]) = "na_after" THEN [@ EXCEPT !.ws = NULL]
                                 ELSE Clear(@)]
    /\ Return(t)
    /\ UNCHANGED <<queueV, roomV, handV, listV, sigV, wok, wkr, ghostV>>

WakeOver(t) ==
    /\ Return(t)
    /\ loc' = [loc EXCEPT ![t] = IF Head(stack[t]) = "na_after"
                                 THEN [@ EXCEPT !.ws = NULL, !.w = NULL] ELSE Clear(@)]

\* AtomicWaker::take, signal.rs:404-423: fetch_or(WAKING). Whoever finds 0 has the cell; a
\* registration under way finds the bit and delivers. (Planted defect: it takes the cell
\* whatever it finds.)
WakeOr(t) ==
    /\ At(t, "wk_or")
    /\ LET s == loc[t].ws
           b == sig[s].bits
       IN /\ sig' = [sig EXCEPT ![s].bits = IF b >= 2 THEN b ELSE b + 2]
          /\ IF b = 0 \/ "cell_open" \in Seeded
             THEN Jump(t, "wk_and") /\ UNCHANGED loc
             ELSE WakeOver(t)
    /\ UNCHANGED <<queueV, roomV, handV, listV, nsig, partyV, ghostV>>

\* 410-411: the waker is taken out of the cell, which is this party's until
\* fetch_and(!WAKING): one step.
WakeAnd(t) ==
    /\ At(t, "wk_and")
    /\ LET s == loc[t].ws
           b == sig[s].bits
           w == sig[s].cell
       IN /\ sig' = [sig EXCEPT ![s].bits = IF b >= 2 THEN b - 2 ELSE b, ![s].cell = NULL]
          /\ IF w = NULL
             THEN WakeOver(t)
             ELSE Jump(t, "wk_wake") /\ loc' = [loc EXCEPT ![t].w = w]
    /\ UNCHANGED <<queueV, roomV, handV, listV, nsig, partyV, ghostV>>

\* 427-429: Waker::wake. The executor polls the task again if this is the waker of its last
\* poll; a waker given to an earlier poll wakes nobody who still waits.
WakeWake(t) ==
    /\ At(t, "wk_wake")
    /\ LET u == loc[t].ws[1] IN
         wok' = IF wkr[u] = loc[t].w THEN [wok EXCEPT ![u] = TRUE] ELSE wok
    /\ WakeOver(t)
    /\ UNCHANGED <<queueV, roomV, handV, listV, sigV, tok, wkr, ghostV>>

\* ---------------------------------------------------------------------------
\* WaitList::notify_all, waitlist.rs:381-396
\* ---------------------------------------------------------------------------

\* 382-384: count.load
NaCount(t) ==
    /\ At(t, "na_count")
    /\ IF count[loc[t].l] = 0
       THEN Return(t) /\ loc' = [loc EXCEPT ![t] = Clear(@)]
       ELSE /\ Jump(t, ScanFrom("na_slot", "na_next"))
            /\ loc' = [loc EXCEPT ![t].i = 1, ![t].more = FALSE]
    /\ UNCHANGED sharedV

\* 220: chunk.next.load
NaNext(t) ==
    /\ At(t, "na_next")
    /\ loc' = [loc EXCEPT ![t].more = LoadsMore(t)]
    /\ Jump(t, "na_slot")
    /\ UNCHANGED sharedV

NaOnward(t) ==
    LET to == AfterSlot(t, "na_slot", "na_next") IN
    IF to = "end"
    THEN Return(t) /\ loc' = [loc EXCEPT ![t] = Clear(@)]
    ELSE Jump(t, to) /\ loc' = [loc EXCEPT ![t].i = @ + 1]

\* 387: slot.swap(null)
NaSlot(t) ==
    /\ At(t, "na_slot")
    /\ LET l == loc[t].l
           e == slot[l][loc[t].i]
       IN IF e = NULL
          THEN NaOnward(t) /\ UNCHANGED slot
          ELSE /\ slot' = [slot EXCEPT ![l][loc[t].i] = NULL]
               /\ loc' = [loc EXCEPT ![t].ws = e.sg]
               /\ Jump(t, "na_uncount")
    /\ UNCHANGED <<queueV, roomV, handV, count, tick, sigV, partyV, ghostV>>

\* 389: count.fetch_sub
NaUncount(t) ==
    /\ At(t, "na_uncount")
    /\ count' = [count EXCEPT ![loc[t].l] = @ - 1]
    /\ Jump(t, "na_store")
    /\ UNCHANGED <<queueV, roomV, handV, slot, tick, sigV, partyV, ghostV, loc>>

\* 391: notify (signal.rs:148-151, 473-476): the state is stored, whatever it was.
NaStore(t) ==
    /\ At(t, "na_store")
    /\ SetState(loc[t].ws, "N")
    /\ Call(t, IF sig[loc[t].ws].async THEN "wk_or" ELSE "wk_unpark", "na_after")
    /\ UNCHANGED <<queueV, roomV, handV, listV, nsig, partyV, ghostV, loc>>

NaAfter(t) ==
    /\ At(t, "na_after")
    /\ NaOnward(t)
    /\ UNCHANGED sharedV

\* ---------------------------------------------------------------------------
\* WaitList::abandon, waitlist.rs:341-353, for the entry of loc[t].sg at slot loc[t].at.
\* (The loads of `chunk.next` on the way to the slot find chunks that are there for good.)
\* ---------------------------------------------------------------------------

\* 344-345: slot.load. (Planted defect: the entry is left where it is.)
AbLoad(t) ==
    /\ At(t, "ab_load")
    /\ LET e == slot[loc[t].l][loc[t].at] IN
         IF e /= NULL /\ e.sg = loc[t].sg /\ "keep_entry" \notin Seeded
         THEN Jump(t, "ab_take") /\ loc' = [loc EXCEPT ![t].cur = e]
         ELSE Jump(t, "ab_cancel") /\ UNCHANGED loc
    /\ UNCHANGED sharedV

\* 345 (take, 231-239)
AbTake(t) ==
    /\ At(t, "ab_take")
    /\ LET l == loc[t].l
           i == loc[t].at
       IN IF slot[l][i] = loc[t].cur
          THEN slot' = [slot EXCEPT ![l][i] = NULL] /\ Jump(t, "ab_uncount")
          ELSE UNCHANGED slot /\ Jump(t, "ab_cancel")
    /\ loc' = [loc EXCEPT ![t].cur = NULL]
    /\ UNCHANGED <<queueV, roomV, handV, count, tick, sigV, partyV, ghostV>>

\* (Planted defect: it is counted out twice.)
AbUncount(t) ==
    /\ At(t, "ab_uncount")
    /\ count' = [count EXCEPT ![loc[t].l] = @ - (IF "uncount_twice" \in Seeded THEN 2 ELSE 1)]
    /\ Jump(t, "ab_cancel")
    /\ UNCHANGED <<queueV, roomV, handV, slot, tick, sigV, partyV, ghostV, loc>>

\* 350-352: cancel (signal.rs:168-172, 493-497). Lost: a notifier woke this signal first,
\* and its wakeup goes on to the next waiter. (Planted defect: it does not.)
AbCancel(t) ==
    /\ At(t, "ab_cancel")
    /\ LET s == loc[t].sg
           waits == State(s) = "W"
       IN /\ sig' = IF waits THEN [sig EXCEPT ![s].st = "C"] ELSE sig
          /\ IF waits \/ "no_pass_on" \in Seeded
             THEN Return(t) /\ loc' = [loc EXCEPT ![t] = [Clear(@) EXCEPT !.sg = NULL, !.at = 0]]
             ELSE Jump(t, "no_count") /\ loc' = [loc EXCEPT ![t].sg = NULL, ![t].at = 0]
    /\ UNCHANGED <<queueV, roomV, handV, listV, nsig, partyV, ghostV>>

\* ---------------------------------------------------------------------------
\* WaitList::unregister, waitlist.rs:359-374, for loc[t].sg
\* ---------------------------------------------------------------------------

UnReturn(t) == Return(t) /\ loc' = [loc EXCEPT ![t] = Clear(@)]

\* 360-362: count.load
UnCount(t) ==
    /\ At(t, "un_count")
    /\ IF count[loc[t].l] = 0
       THEN UnReturn(t)
       ELSE /\ Jump(t, ScanFrom("un_slot", "un_next"))
            /\ loc' = [loc EXCEPT ![t].i = 1, ![t].more = FALSE]
    /\ UNCHANGED sharedV

\* 220: chunk.next.load
UnNext(t) ==
    /\ At(t, "un_next")
    /\ loc' = [loc EXCEPT ![t].more = LoadsMore(t)]
    /\ Jump(t, "un_slot")
    /\ UNCHANGED sharedV

\* 365-366: slot.load
UnSlot(t) ==
    /\ At(t, "un_slot")
    /\ LET e  == slot[loc[t].l][loc[t].i]
           to == AfterSlot(t, "un_slot", "un_next")
       IN IF e /= NULL /\ e.sg = loc[t].sg
          THEN Jump(t, "un_take") /\ loc' = [loc EXCEPT ![t].cur = e]
          ELSE IF to = "end" THEN UnReturn(t)
          ELSE Jump(t, to) /\ loc' = [loc EXCEPT ![t].i = @ + 1]
    /\ UNCHANGED sharedV

\* 367-371 (take, 231-239): taken out by this call or meanwhile, the scan is over.
UnTake(t) ==
    /\ At(t, "un_take")
    /\ LET l == loc[t].l
           i == loc[t].i
       IN IF slot[l][i] = loc[t].cur
          THEN /\ slot' = [slot EXCEPT ![l][i] = NULL]
               /\ Jump(t, "un_uncount")
               /\ loc' = [loc EXCEPT ![t].cur = NULL]
          ELSE UnReturn(t) /\ UNCHANGED slot
    /\ UNCHANGED <<queueV, roomV, handV, count, tick, sigV, partyV, ghostV>>

UnUncount(t) ==
    /\ At(t, "un_uncount")
    /\ count' = [count EXCEPT ![loc[t].l] = @ - 1]
    /\ UnReturn(t)
    /\ UNCHANGED <<queueV, roomV, handV, slot, tick, sigV, partyV, ghostV>>

\* ---------------------------------------------------------------------------
\* Signal::wait and wait_deadline, signal.rs:199-230, for loc[t].sg. (`park` may also return
\* with no token; the loop then loads the state again, which changes nothing.)
\* ---------------------------------------------------------------------------

\* 200, 221: state.load
WaitState(t) ==
    /\ At(t, "wt_state")
    /\ IF State(loc[t].sg) /= "W"
       THEN Return(t) /\ loc' = [loc EXCEPT ![t].out = FALSE]
       ELSE Jump(t, IF loc[t].dl THEN "wt_clock" ELSE "wt_park") /\ UNCHANGED loc
    /\ UNCHANGED sharedV

\* 224-227: the clock, read after the state. The deadline may have passed at any time.
WaitClock(t) ==
    /\ At(t, "wt_clock")
    /\ \/ Return(t) /\ loc' = [loc EXCEPT ![t].over = TRUE, ![t].out = TRUE]
       \/ ~loc[t].over /\ Jump(t, "wt_park") /\ UNCHANGED loc
    /\ UNCHANGED sharedV

\* 201, 228: park returns with the token, or, with a deadline, once that passed.
WaitPark(t) ==
    /\ At(t, "wt_park")
    /\ Jump(t, "wt_state")
    /\ \/ tok[t] /\ tok' = [tok EXCEPT ![t] = FALSE] /\ UNCHANGED loc
       \/ loc[t].dl /\ loc' = [loc EXCEPT ![t].over = TRUE] /\ UNCHANGED tok
    /\ UNCHANGED <<queueV, roomV, handV, listV, sigV, wok, wkr, ghostV>>

\* ---------------------------------------------------------------------------
\* AsyncSignal::register, signal.rs:342-401, for loc[t].sg and the waker of this poll
\* ---------------------------------------------------------------------------

\* 343-347: the exchange WAITING -> REGISTERING; 385-391: a wake is under way, so the waker
\* given is woken at once (this task's own: only its executor reads the flag).
CellTake(t) ==
    /\ At(t, "aw_take")
    /\ LET s == loc[t].sg
           b == sig[s].bits
       IN /\ sig' = IF b = 0 THEN [sig EXCEPT ![s].bits = 1] ELSE sig
          /\ wok' = IF b = 2 THEN [wok EXCEPT ![t] = TRUE] ELSE wok
          /\ err' = IF b \in {1, 3} THEN err \cup {"two registrations"} ELSE err
          /\ IF b = 0 THEN Jump(t, "aw_back") ELSE Return(t)
    /\ UNCHANGED <<queueV, roomV, handV, listV, nsig, tok, wkr, vst, lateV, ret, loc>>

\* 349-358: the waker is written to the cell, this party's until the exchange back.
CellBack(t) ==
    /\ At(t, "aw_back")
    /\ LET s == loc[t].sg
           b == sig[s].bits
       IN /\ sig' = [sig EXCEPT ![s].cell = wkr[t], ![s].bits = IF b = 1 THEN 0 ELSE b]
          /\ IF b = 1 THEN Return(t) ELSE Jump(t, "aw_deliver")
    /\ UNCHANGED <<queueV, roomV, handV, listV, nsig, partyV, ghostV, loc>>

\* 374-381: a wake met the registration and left it the delivery. (Planted defect: it is
\* not delivered.)
CellDeliver(t) ==
    /\ At(t, "aw_deliver")
    /\ LET s == loc[t].sg IN sig' = [sig EXCEPT ![s].cell = NULL, ![s].bits = 0]
    /\ wok' = IF "waker_drop" \in Seeded THEN wok ELSE [wok EXCEPT ![t] = TRUE]
    /\ Return(t)
    /\ UNCHANGED <<queueV, roomV, handV, listV, nsig, tok, wkr, ghostV, loc>>

WaitStep(t) ==
    \/ RegCount(t) \/ RegTicket(t) \/ RegSlot(t) \/ RegState(t) \/ RegTake(t)
    \/ RegUncount(t) \/ RegLate(t) \/ RegChunk(t) \/ RegLink(t)
    \/ NoCount(t) \/ NoNext(t) \/ NoSlot(t) \/ NoTake(t) \/ NoUncount(t) \/ NoTry(t)
    \/ NoAgain(t)
    \/ WakeUnpark(t) \/ WakeOr(t) \/ WakeAnd(t) \/ WakeWake(t)
    \/ NaCount(t) \/ NaNext(t) \/ NaSlot(t) \/ NaUncount(t) \/ NaStore(t) \/ NaAfter(t)
    \/ AbLoad(t) \/ AbTake(t) \/ AbUncount(t) \/ AbCancel(t)
    \/ UnCount(t) \/ UnNext(t) \/ UnSlot(t) \/ UnTake(t) \/ UnUncount(t)
    \/ WaitState(t) \/ WaitClock(t) \/ WaitPark(t)
    \/ CellTake(t) \/ CellBack(t) \/ CellDeliver(t)

====
