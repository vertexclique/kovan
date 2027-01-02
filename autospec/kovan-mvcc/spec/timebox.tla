---- MODULE timebox ----
(***************************************************************************)
(* A recorded run and the orders of its events, for Trace.tla and           *)
(* Trace_lock.tla.                                                          *)
(*                                                                          *)
(* A run is not one sequence of events. Each thread recorded its own events *)
(* in order, each with the interval in which its one call ran (one clock    *)
(* for all threads) and with what the call answered. TLC searches the       *)
(* orders of the threads' events that the intervals allow (Viable) for one  *)
(* in which every event is a step of the model with that answer.            *)
(***************************************************************************)
LOCAL INSTANCE Integers
LOCAL INSTANCE Sequences
LOCAL INSTANCE TLC
LOCAL INSTANCE Json
LOCAL INSTANCE IOUtils

\* As ../harness/preprocess.py writes it.
Trc == JsonDeserialize(IOEnv.JSON)
Log == Trc.events
TraceThreads == DOMAIN Log

VARIABLE cur        \* per thread, the index of its next event

Pending(p) == cur[p] <= Len(Log[p])
Ev(p)      == Log[p][cur[p]]

\* A thread's next event may be the next step unless another thread has an event left that
\* ended before this one started.
Viable(p) ==
    /\ Pending(p)
    /\ \A q \in TraceThreads \ {p} : Pending(q) => Ev(q).end >= Ev(p).start

CurInit == cur = [p \in TraceThreads |-> 1] /\ TLCSet(1, 0)
Advance(p) == cur' = [cur EXCEPT ![p] = @ + 1]

RECURSIVE Sum(_, _)
Sum(f, D) == IF D = {} THEN 0 ELSE LET p == CHOOSE p \in D : TRUE IN f[p] + Sum(f, D \ {p})
Total    == Sum([p \in TraceThreads |-> Len(Log[p])], TraceThreads)
Progress == Sum([p \in TraceThreads |-> cur[p] - 1], TraceThreads)

\* The number of events to match: all of them, or fewer (GOAL) to find where a trace that does
\* not match stops.
Goal == IF "GOAL" \in DOMAIN IOEnv THEN atoi(IOEnv.GOAL) ELSE Total

\* What each thread with an event left is at.
Where == [p \in {q \in TraceThreads : Pending(q)} |-> <<cur[p], Ev(p)>>]

\* When the goal is reached TLC prints it and stops: with every event matched, the trace is a
\* behaviour of the model. TLC ending without it means no order of the events is one.
\* (Always true: it is listed as an invariant so that TLC evaluates it in every state.)
NotReached ==
    Progress < Goal \/ (PrintT(<<"reached", Progress, "of", Total, Where>>) /\ TLCSet("exit", TRUE))

\* The largest number of events matched so far, printed each time it grows (TLC's register 1,
\* one for each worker: the largest number printed is the largest reached). For a trace that
\* does not match, it says how far the trace can be followed. (Always true, an invariant for
\* the same reason.)
Deepest ==
    Progress <= TLCGet(1) \/ (TLCSet(1, Progress) /\ PrintT(<<"matched", Progress>>))
====
