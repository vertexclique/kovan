---- MODULE trace_common ----
(***************************************************************************)
(* What the three trace modules share: the recorded run and the search for *)
(* an order of its events. Is a recorded run of the instrumented code      *)
(* (../harness) a behaviour of the model?                                  *)
(*                                                                         *)
(* The code is lock-free, so a run is not one sequence of events. Each     *)
(* thread recorded its own events in order, each with the interval in      *)
(* which its one operation ran (one clock for all threads) and with what   *)
(* the operation itself observed. TLC searches the orders of the threads'  *)
(* events that the intervals allow (Viable) for one in which every event   *)
(* is a step of the model that observes what the code observed.            *)
(***************************************************************************)
EXTENDS Integers, Sequences, Json, IOUtils, TLC
LOCAL INSTANCE FiniteSetsExt

VARIABLES
    cur,        \* per thread, the index of its next event
    broke       \* the invariants broken so far, of those that a finding breaks in this run

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "../traces/array_cap1-1.json"
Recorded == JsonDeserialize(JsonFile)

\* [thread -> the sequence of its events], as ../harness/preprocess.py writes it, and what
\* the scenario says about itself.
Log  == Recorded.events
Conf == Recorded.config

TraceThreads == DOMAIN Log
RangeOf(s)   == {s[i] : i \in DOMAIN s}

\* The invariants that a finding (../confirmed-bugs.md) breaks in this run, as its scenario
\* says. A trace module checks that it breaks no other.
Breaks == RangeOf(Conf.breaks)

Pending(t) == cur[t] <= Len(Log[t])
Ev(t)      == Log[t][cur[t]]

\* A thread's next event may be the next step unless another thread has an event left
\* that ended before this one started.
Viable(t) ==
    /\ Pending(t)
    /\ \A u \in TraceThreads \ {t} : Pending(u) => Ev(u).end >= Ev(t).start

CurInit == cur = [t \in TraceThreads |-> 1] /\ broke = {} /\ TLCSet(1, 0)

\* The next event of t is matched. broken: the invariants that do not hold after it.
Advance(t, broken) == cur' = [cur EXCEPT ![t] = @ + 1] /\ broke' = broke \cup broken

Total    == FoldSet(LAMBDA t, n : n + Len(Log[t]), 0, TraceThreads)
Progress == FoldSet(LAMBDA t, n : n + cur[t] - 1, 0, TraceThreads)

\* The number of events to match: all of them, or fewer (GOAL) to find where a trace
\* that does not match stops.
Goal == IF "GOAL" \in DOMAIN IOEnv THEN atoi(IOEnv.GOAL) ELSE Total

\* When the goal is reached TLC prints it and stops: with every event matched, the trace
\* is a behaviour of the model. TLC ending without it means no order of the events is one.
\* broke: what the order that was found breaks on its way.
\* (Always true: it is listed as an invariant so that TLC evaluates it in every state.)
\* where: what each thread with an event left is at.
Unreached(where) ==
    Progress < Goal \/ (PrintT(<<"reached", Progress, "of", Total, broke, where>>) /\ TLCSet("exit", TRUE))

\* The largest number of events matched so far, printed each time it grows (TLC's
\* register 1, one for each worker: the largest number printed is the largest reached).
\* For a trace that does not match, it says how far the trace can be followed.
\* (Always true, an invariant for the same reason.)
Deepest ==
    Progress <= TLCGet(1) \/ (TLCSet(1, Progress) /\ PrintT(<<"matched", Progress>>))

====
