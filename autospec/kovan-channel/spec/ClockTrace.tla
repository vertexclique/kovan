---- MODULE ClockTrace ----
(***************************************************************************)
(* Trace validation of clock.tla against the instrumented clock of `after`   *)
(* and `tick` (../harness): is a recorded run a behaviour of the model? The *)
(* events and their orders are TraceLog.tla's.                               *)
(*                                                                          *)
(* The model's clock is a number that moves on by itself; here it is moved   *)
(* to what the code read: never back, since the readings of all threads come *)
(* from one clock that never goes back. Between two readings it stands at   *)
(* the last one, a lower bound of the real time, which is what the tests of   *)
(* the model (`now >= ...`) need. A sleep, or a wake by the runtime's timer,  *)
(* that is over puts the clock at the instant it waited for. Times are       *)
(* nanoseconds from the clock's start, below 2^31.                           *)
(***************************************************************************)
EXTENDS clock, TraceLog

\* The runtime's timer runs on a thread of its own, which is no receiver.
Timer == "timer"
TraceParties == TraceThreads \ {Timer}

\* The clock and the programs, as the trace gives them: every operation a receiver started,
\* and room for each poll with a new waker.
Starts(p) == SelectSeq(Log[p], LAMBDA e : e.event = "OpStart")
Polls(p)  == Len(SelectSeq(Log[p], LAMBDA e : e.event = "OpPoll"))
TraceThis ==
    [first |-> Run.clock.first, period |-> Run.clock.period, end |-> 2147483647,
     timer |-> Timer \in TraceThreads,
     prog |-> [p \in TraceParties |->
                 [i \in 1..Len(Starts(p)) |->
                    [op |-> Starts(p)[i].op, deadline |-> Starts(p)[i].deadline,
                     extra |-> Polls(p)]]]]
\* The two largest numbers a trace holds, as ../harness/autospec.rs writes them.
TraceDone  == 2147483646
TraceNever == 2147483647

VARIABLE tk     \* a thread whose next event needed the clock moved on: it comes next
traceVars == <<vars, cur, seen, tk>>

\* The labels at which the due word is loaded, and at which the clock is read.
DiscLabels == {"ud_load", "po_disc", "sl_disc", "sl_reg", "sl_disc2"}
Loads == DiscLabels \cup
    {"tk_load", "wt_done", "wt_due", "ud_due", "po_disc2", "po_due", "sl_disc_due",
     "sl_reg_due", "sl_empty", "sl_disc2_due", "sl_due"}
Reads == {"tk_now", "wt_now", "ud_now", "po_disc3", "sl_disc_now", "sl_reg_now",
          "sl_empty_now", "sl_disc2_now"}

\* The labels with no access of the clock to record. (is_disconnected of a tick loads
\* nothing, clock.rs:134.) None of these steps touches what threads share.
LocalLabels ==
    {"first", "wt_take", "wt_took", "ud_take", "ud_took", "ud_over", "po_take", "po_took",
     "po_take2", "po_last", "sl_take", "sl_took", "sl_take2", "sl_last", "sl_live",
     "sl_ready", "sl_again", "sl_quit"} \cup (IF After THEN {} ELSE DiscLabels)
IsLocal(p) == pc[p] \in LocalLabels

\* The instant the clock has to stand at for the next event of t: what t read, or the end of
\* its sleep, or when the timer's waker was due.
Needs(t) ==
    LET e == Ev(t) IN
    CASE e.event = "ClockRead" -> e.now
      [] e.event = "Sleep" -> IF At(t, "wt_sleep") /\ loc[t].until /= NULL THEN loc[t].until ELSE now
      [] e.event = "Fire" -> e.at
      [] OTHER -> now

MoveOn(t) ==
    /\ now' = Needs(t) /\ tk' = t
    /\ UNCHANGED <<due, timers, wok, wkr, pc, loc, ip, xp, given, err, cur, seen>>

\* A park of a wait with no due time and no deadline, which returned: std lets a park return
\* for no reason, and ../harness/scenarios/src/timed.rs (rescue) does so with a token after a
\* limit, to end a scenario whose receiver waits for good (CH-11).
Unparked(p) ==
    /\ At(p, "wt_sleep") /\ loc[p].until = NULL
    /\ Go(p, "wt_take")
    /\ UNCHANGED <<sharedV, loc>> /\ Rest

Answered(p, e) ==
    IF e.msg = -1 THEN loc[p].res = e.res ELSE loc[p].res = "msg" /\ loc[p].msg = e.msg

\* The step of the model an event records.
Match(t) ==
    LET e == Ev(t) IN
    CASE e.event = "Fire" -> \E x \in timers : x.at = e.at /\ x.p = e.p /\ x.w = e.w /\ FireOne(x)
      [] e.event = "OpStart"   -> At(t, "idle") /\ Step(t)
      [] e.event = "OpPoll"    -> At(t, "pending") /\ Step(t) /\ wkr'[t] = e.w /\ e.woken = wok[t]
      [] e.event = "OpReturn"  -> At(t, "op_end") /\ Step(t) /\ Answered(t, e)
      [] e.event = "DueLoad"   -> pc[t] \in Loads /\ e.due = due /\ Step(t)
      [] e.event = "ClockRead" -> pc[t] \in Reads /\ e.now = now /\ Step(t)
      [] e.event = "TakeSwap"  -> At(t, "tk_swap") /\ e.ok = (due = loc[t].d) /\ Step(t)
      [] e.event = "Sleep"     -> IF loc[t].until = NULL THEN Unparked(t) ELSE At(t, "wt_sleep") /\ Step(t)
      [] OTHER -> FALSE

TraceInit == Init /\ CurInit /\ tk = NULL

Label(t) == IF t = Timer THEN "timer" ELSE pc[t]
MatchNext(t) == Match(t) /\ Matched(t, Label(t)) /\ tk' = NULL
TraceNext ==
    IF tk /= NULL
    THEN MatchNext(tk)
    ELSE IF \E p \in TraceParties : IsLocal(p)
    THEN LET p == CHOOSE q \in TraceParties : IsLocal(q) IN Step(p) /\ UNCHANGED <<cur, seen, tk>>
    ELSE \E t \in TraceThreads :
            /\ Viable(t)
            /\ IF Needs(t) > now THEN MoveOn(t) ELSE MatchNext(t)

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

\* What each thread with an event left is at, printed when the goal is reached.
NotReached == Reached(Where(Label))

====
