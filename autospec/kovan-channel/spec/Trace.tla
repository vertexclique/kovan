---- MODULE Trace ----
(***************************************************************************)
(* Trace validation of base.tla against the instrumented code               *)
(* (../harness): is a recorded run of kovan-channel a behaviour of the       *)
(* model? The events and their orders are TraceLog.tla's. The traces of a    *)
(* clock are ClockTrace.tla's.                                               *)
(***************************************************************************)
EXTENDS base, TraceLog

TraceChans       == DOMAIN Run.chans
TraceFlavor      == [c \in TraceChans |-> Run.chans[c].flavor]
TraceCap         == [c \in TraceChans |-> Run.chans[c].cap]
TraceSendHandles == [c \in TraceChans |-> Run.chans[c].tx]
TraceRecvHandles == [c \in TraceChans |-> Run.chans[c].rx]

traceVars == <<vars, cur, seen>>

\* A node and an entry of a wait list, as an event shows them.
Node(n)  == IF n = NULL THEN -1 ELSE n
Entry(x) == IF x = NULL THEN <<>> ELSE <<x.sg, x.tk>>

\* The labels at which the count of a list is lowered.
Uncounts == {"rg_uncount", "no_uncount", "na_uncount", "ab_uncount", "un_uncount"}

\* The step inside an operation that an event records: where the thread has to be, and what
\* the code observed there, read in the state before the step.
Seen(t) ==
    LET e == Ev(t)
        r == loc[t]
        c == r.c
        l == r.l
        at(labels) == pc[t] \in labels
        mine == State(r.sg)
    IN
    /\ "c" \in DOMAIN e => e.c = c
    /\ "l" \in DOMAIN e => e.l = l
    /\ CASE
         \* the queue (unbounded.rs:203-248, 267-326, 474-480)
            e.event = "SendTail"  -> at({"qs_tail"}) /\ e.tail = tail[c]
         [] e.event = "SendNext"  -> at({"qs_next"}) /\ e.next = Node(nxt[c][r.tl])
         [] e.event = "SendLink"  -> at({"qs_link"}) /\ e.v = r.v /\ e.ok = (nxt[c][r.tl] = NULL)
         [] e.event = "SendSwing" -> at({"qs_swing"}) /\ e.ok = (tail[c] = r.tl)
         [] e.event = "TailHelp"  -> at({"qs_help", "tr_help"}) /\ e.ok = (tail[c] = r.tl)
         [] e.event = "TryHead"   -> at({"tr_head"}) /\ e.head = head[c]
         [] e.event = "TryTail"   -> at({"tr_tail"}) /\ e.tail = tail[c]
         [] e.event = "TryNext"   -> at({"tr_next"}) /\ e.next = Node(nxt[c][r.h])
         [] e.event = "TryTake"   -> at({"tr_take"}) /\ e.v = r.n /\ e.ok = (head[c] = r.h)
         [] e.event = "EmptyHead" -> at({"ie_head"}) /\ e.head = head[c]
         [] e.event = "EmptyTail" -> at({"ie_tail"}) /\ e.tail = tail[c]
         [] e.event = "EmptyNext" -> at({"ie_next"}) /\ e.next = Node(nxt[c][r.h])
         \* the flags and the handles
         [] e.event = "GoneLoad"  ->
               /\ at({"us_gone", "bs_gone", "bs_again2", "ws_gone", "ws_again2", "sa_gone", "pt_gone"})
               /\ e.gone = gone[c]
         [] e.event = "DiscLoad"  ->
               /\ at({"rv_disc", "rv_disc2", "rv_disc3", "ra_disc", "sl_disc", "sl_reg", "sl_disc2"})
               /\ e.disc = disc[c]
         [] e.event = "TxCount"   -> at({"dt_count"}) /\ e.count = sc[c]
         [] e.event = "DiscStore" -> at({"dt_disc"})
         [] e.event = "RxCount"   -> at({"dr_count"}) /\ e.count = rc[c]
         [] e.event = "GoneStore" -> at({"dr_gone"})
         \* the counters of a bounded channel
         [] e.event = "LenLoad"   -> at({"bs_len", "bs_again", "sa_len"}) /\ e.len = len[c]
         [] e.event = "LenTake"   -> at({"bs_reserve", "sa_reserve"}) /\ e.ok = (len[c] = r.room)
         [] e.event = "LenGive"   -> at({"tr_len"}) /\ e.len = len[c]
         [] e.event = "Ticket"    -> at({"bs_ticket", "sa_ticket"}) /\ e.ticket = sent[c]
         [] e.event = "TakenLoad" -> at({"ws_taken", "ws_again", "pt_taken"}) /\ e.taken = taken[c]
         [] e.event = "TakenAdd"  -> at({"tr_taken"}) /\ e.taken = taken[c]
         \* WaitList::register (waitlist.rs:244-282, 193-213)
         [] e.event = "RegCount"  -> at({"rg_count"}) /\ e.count = count[l]
         [] e.event = "RegTicket" -> at({"rg_ticket"}) /\ e.ticket = tick[l]
         [] e.event = "RegSlot"   -> at({"rg_slot"}) /\ e.i = r.i /\ e.e = Entry(slot[l][r.i])
         [] e.event = "RegState"  -> at({"rg_state"}) /\ e.waits = (State(r.cur.sg) = "W")
         [] e.event = "RegTake"   -> at({"rg_take"}) /\ e.i = r.i /\ e.ok = (slot[l][r.i] = r.cur)
         [] e.event = "RegChunk"  -> at({"rg_chunk"}) /\ e.more = (Len(slot[l]) > r.i)
         [] e.event = "RegLink"   -> at({"rg_link"}) /\ e.ok = (Len(slot[l]) = r.i)
         [] e.event = "Uncount"   -> at(Uncounts) /\ e.count = count[l]
         \* the walk, notify_one, notify_all, abandon, unregister (216-239, 287-396)
         [] e.event = "NextLoad"  -> at({"no_next", "na_next", "un_next"}) /\ e.more = LoadsMore(t)
         [] e.event = "NoCount"   -> at({"no_count"}) /\ e.count = count[l]
         [] e.event = "NoSlot"    -> at({"no_slot"}) /\ e.i = r.i /\ e.e = Entry(slot[l][r.i])
         [] e.event = "NoAgain"   -> at({"no_again"}) /\ e.count = count[l]
         [] e.event = "NaCount"   -> at({"na_count"}) /\ e.count = count[l]
         [] e.event = "NaSlot"    -> at({"na_slot"}) /\ e.i = r.i /\ e.e = Entry(slot[l][r.i])
         [] e.event = "AbLoad"    -> at({"ab_load"}) /\ e.i = r.at /\ e.e = Entry(slot[l][r.at])
         [] e.event = "UnCount"   -> at({"un_count"}) /\ e.count = count[l]
         [] e.event = "UnSlot"    -> at({"un_slot"}) /\ e.i = r.i /\ e.e = Entry(slot[l][r.i])
         [] e.event = "EntryTake" ->
               \/ at({"no_take"}) /\ e.ok = (slot[l][r.old.i] = r.old.e)
               \/ at({"ab_take"}) /\ e.ok = (slot[l][r.at] = r.cur)
               \/ at({"un_take"}) /\ e.ok = (slot[l][r.i] = r.cur)
         \* the signals (signal.rs:148-230, 467-497) and the waker's cell (342-430)
         [] e.event = "NoTry"       -> at({"no_try"}) /\ e.sg = r.ws /\ e.ok = (State(r.ws) = "W")
         [] e.event = "NaStore"     -> at({"na_store"}) /\ e.sg = r.ws
         [] e.event = "WakeUnpark"  -> at({"wk_unpark"})
         [] e.event = "WakeOr"      -> at({"wk_or"}) /\ e.bits = sig[r.ws].bits
         [] e.event = "WakeAnd"     ->
               at({"wk_and"}) /\ e.bits = sig[r.ws].bits /\ e.had = (sig[r.ws].cell /= NULL)
         [] e.event = "WakeWake"    -> at({"wk_wake"}) /\ e.p = r.ws[1] /\ e.w = r.w
         [] e.event = "Cancel"      -> at({"ab_cancel", "sl_cancel"}) /\ e.sg = r.sg /\ e.ok = (mine = "W")
         [] e.event = "WaitState"   -> at({"wt_state"}) /\ e.sg = r.sg /\ e.waits = (mine = "W")
         [] e.event = "WaitClock"   -> at({"wt_clock"})
         [] e.event = "WaitPark"    -> at({"wt_park"})
         [] e.event = "BeginPoll"   -> at({"po_begin"}) /\ e.sg = r.sg /\ e.woken = (mine = "N")
         [] e.event = "CellTake"    -> at({"aw_take"}) /\ e.bits = sig[r.sg].bits
         [] e.event = "CellBack"    -> at({"aw_back"}) /\ e.ok = (sig[r.sg].bits = 1)
         [] e.event = "CellDeliver" -> at({"aw_deliver"}) /\ e.bits = sig[r.sg].bits
         [] OTHER -> FALSE

\* What an operation answers its caller.
Answers(t) ==
    LET e == Ev(t)
        r == loc[t]
    IN /\ (e.res = "cancelled") = (r.res = "cancelled")
       /\ e.res /= "cancelled" => e.msg = Node(r.msg)
       /\ (r.op \notin Sends \cup {"drop_tx", "drop_rx"} /\ r.msg = NULL) => e.res = r.res

\* The step of the model an event records.
Match(t) ==
    LET e == Ev(t) IN
    CASE e.event = "OpStart"  -> OpStart(t, e)
      [] e.event = "OpPoll"   -> OpPoll(t, e.w) /\ e.woken = wok[t]
      [] e.event = "OpDrop"   -> OpDrop(t)
      [] e.event = "OpReturn" -> OpReturn(t) /\ Answers(t)
      [] e.event = "WaitClock" -> Seen(t) /\ Internal(t) /\ loc'[t].out = e.over
      [] OTHER -> Seen(t) /\ Internal(t)

TraceInit == Init /\ CurInit

\* The steps with no operation in the code to record (base.tla, LocalLabels) come first: such
\* a step commutes with every step of another thread, so no behaviour is lost.
TraceNext ==
    IF \E t \in Threads : IsLocal(t)
    THEN LET t == CHOOSE u \in Threads : IsLocal(u) IN Internal(t) /\ UNCHANGED <<cur, seen>>
    ELSE \E t \in Threads :
            /\ Viable(t)
            /\ Match(t)
            /\ Matched(t, pc[t])

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

\* What each thread with an event left is at, printed when the goal is reached.
NotReached == Reached(Where(LAMBDA t : pc[t]))

====
