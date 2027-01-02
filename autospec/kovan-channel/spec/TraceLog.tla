---- MODULE TraceLog ----
(***************************************************************************)
(* What the validation of a trace needs, whatever the model is: the events   *)
(* of the run, the orders of them that their intervals allow, and how far a  *)
(* trace was followed. Trace.tla and ClockTrace.tla extend it.               *)
(*                                                                          *)
(* The code is lock-free, so a run is not one sequence of events. Each      *)
(* thread recorded its own events in order, each with the interval in       *)
(* which its one operation ran (one clock for all threads) and with what    *)
(* the operation itself observed. TLC searches the orders of the threads'   *)
(* events that the intervals allow (Viable) for one in which every event    *)
(* is a step of the model that observes what the code observed.             *)
(***************************************************************************)
EXTENDS Integers, Sequences, TLC, Json, IOUtils, FiniteSetsExt

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "../traces/queue-1.json"

\* As ../harness/preprocess.py writes it: a header, and per thread the sequence of its events.
Run == JsonDeserialize(JsonFile)
Log == Run.events
TraceThreads == DOMAIN Log

VARIABLES
    cur,        \* per thread, the index of its next event
    seen        \* which events were matched at which label, for ../harness/coverage.py

Pending(t) == cur[t] <= Len(Log[t])
Ev(t)      == Log[t][cur[t]]

\* A thread's next event may be the next step unless another thread has an event left
\* that ended before this one started.
Viable(t) ==
    /\ Pending(t)
    /\ \A u \in TraceThreads \ {t} : Pending(u) => Ev(u).end >= Ev(t).start

CurInit == cur = [t \in TraceThreads |-> 1] /\ seen = {} /\ TLCSet(1, 0)
\* The next event of t is matched, at the label `at` (t's place in the model before it).
Matched(t, at) ==
    /\ cur' = [cur EXCEPT ![t] = @ + 1]
    /\ seen' = seen \cup {<<Ev(t).event, at>>}

Total    == FoldSet(LAMBDA t, n : n + Len(Log[t]), 0, TraceThreads)
Progress == FoldSet(LAMBDA t, n : n + cur[t] - 1, 0, TraceThreads)

\* The number of events to match: all of them, or fewer (GOAL) to find where a trace
\* that does not match stops.
Goal == IF "GOAL" \in DOMAIN IOEnv THEN atoi(IOEnv.GOAL) ELSE Total

\* What each thread with an event left is at, for `at` of its label.
Where(at(_)) == [t \in {u \in TraceThreads : Pending(u)} |-> <<cur[t], at(t), Ev(t).event>>]

\* When the goal is reached TLC prints it and stops: with every event matched, the trace
\* is a behaviour of the model. TLC ending without it means no order of the events is one.
\* (Always true: the modules that extend this one list it as an invariant so that TLC
\* evaluates it in every state.)
Reached(where) ==
    \/ Progress < Goal
    \/ /\ PrintT(<<"seen", {ToString(x[1]) \o " " \o ToString(x[2]) : x \in seen}>>)
       /\ PrintT(<<"reached", Progress, "of", Total, where>>)
       /\ TLCSet("exit", TRUE)

\* The largest number of events matched so far, printed each time it grows (TLC's
\* register 1, one for each worker: the largest number printed is the largest reached).
\* For a trace that does not match, it says how far the trace can be followed.
\* (Always true, an invariant for the same reason.)
Deepest ==
    Progress <= TLCGet(1) \/ (TLCSet(1, Progress) /\ PrintT(<<"matched", Progress>>))

====
