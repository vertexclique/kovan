---- MODULE Trace ----
(***************************************************************************)
(* Trace validation of base.tla against the instrumented code (../harness): *)
(* is a recorded run of kovan-stm a behaviour of the model?                 *)
(*                                                                          *)
(* The code is lock-free, so a run is not one sequence of events. Each      *)
(* thread recorded its own events in order, each with the interval in       *)
(* which its one operation ran (one clock for all threads) and with what    *)
(* the operation itself observed. TLC searches the orders of the threads'   *)
(* events that the intervals allow (Viable) for one in which every event    *)
(* is a step of the model that observes what the code observed.             *)
(***************************************************************************)
EXTENDS base, Json, IOUtils

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "../traces/transfer-1.json"
Recorded == JsonDeserialize(JsonFile)

\* [thread -> the sequence of its events], as ../harness/preprocess.py writes it.
Log == Recorded.events

\* The constants of base.tla, from the run: its threads, the variables it touched (numbered
\* in address order), the engine of each thread, closures that may do anything, as often as
\* they like.
TraceThreads == DOMAIN Log
TraceVars    == Recorded.variables
Anything     == [r : SUBSET Vars, w : SUBSET Vars]
TraceProg    == [t \in TraceThreads |-> <<Anything>>]
TraceEngine  == Recorded.engines
TraceEngines == {TraceEngine[t] : t \in TraceThreads}
TraceMany    == [t \in TraceThreads |-> 1000000]

VARIABLES
    cur,        \* per thread, the index of its next event
    serial      \* per variable, the number the code gave to the node `data` points to; the
                \* node a variable was created with has number 0
traceVars == <<vars, cur, serial>>

Pending(t) == cur[t] <= Len(Log[t])
Ev(t)      == Log[t][cur[t]]
\* The event of t before its next one, and the one after it: their names, or "none".
Prev(t)    == IF cur[t] > 1 THEN Log[t][cur[t] - 1].event ELSE "none"
After(t)   == IF cur[t] < Len(Log[t]) THEN Log[t][cur[t] + 1].event ELSE "none"

\* A thread's next event may be the next step unless another thread has an event left
\* that ended before this one started.
Viable(t) ==
    /\ Pending(t)
    /\ \A u \in Threads \ {t} : Pending(u) => Ev(u).end >= Ev(t).start

\* The lock word of the event's variable, as the operation found it.
Found(e) == e.locked = word[e.x].lock /\ e.ver = word[e.x].ver

\* The step of the model an event records, and what the code observed in it. The checks
\* read the state before the step.
Match(t) ==
    LET e == Ev(t)
        f == Top(t)
    IN
    CASE e.event = "Begin"       -> Begin(t) /\ e.rv = clock[EngineOf[t]]
      \* a load
      [] e.event = "LoadWord"    -> LoadWord(t, e.x) /\ Found(e)
      [] e.event = "LoadPtr"     -> LoadPtr(t) /\ e.x = f.x /\ e.node = serial[e.x]
      [] e.event = "LoadAgain"   -> LoadAgain(t) /\ e.x = f.x /\ Found(e)
      \* the closure starts a transaction, or ends without Ok
      [] e.event = "Nest"        -> Nest(t)
      [] e.event = "EndFail"     -> EndFail(t)
      \* the closure returned Ok. A read-only transaction is over then, its hook has run
      [] e.event = "Commit"      ->
            /\ EndOk(t, {e.ws[i] : i \in DOMAIN e.ws})
            /\ e.ws = <<>> => Prev(t) = "CommitHook"
      \* the locks
      [] e.event = "LockLoad"    -> LockLoad(t) /\ e.x = f.x /\ Found(e)
      [] e.event = "LockCas"     ->
            /\ LockCas(t) /\ e.x = f.x /\ Found(e)
            /\ e.won = (~word[e.x].lock /\ word[e.x].ver = f.seen)
      [] e.event = "AbortUnlock" -> AbortUnlock(t) /\ e.x = Min(f.held) /\ Found(e)
      \* the clock, the read entries
      [] e.event = "ClockBump"   -> ClockBump(t) /\ e.old = clock[EngineOf[t]]
      [] e.event = "Validate"    -> Validate(t) /\ e.x = Min(f.todo) /\ Found(e)
      \* the publication of one variable; what is retired is what the swap took out
      [] e.event = "Swap"        -> Swap(t) /\ e.x = f.x /\ e.old = serial[e.x]
      [] e.event = "Retire"      ->
            /\ Retire(t) /\ e.x = f.x
            /\ Prev(t) = "Swap" /\ e.node = Log[t][cur[t] - 1].old
      \* a destructor runs inside that retire: it starts a transaction, or it panics. The
      \* panic leaves the commit, and the transaction's drop runs the rollback hooks
      [] e.event = "Destructor"  -> Destructor(t)
      [] e.event = "Panic"       -> stack[t] /= <<>> /\ InKovan(f) /\ UNCHANGED vars
      [] e.event = "Unlock"      -> Unlock(t) /\ e.x = f.x /\ e.ver = f.wv
      \* the ends. Every closure of the scenarios registers one hook of each kind before
      \* anything else: exactly the right one has to run, once, with no lock held
      [] e.event = "CommitHook"  ->
            /\ stack[t] /= <<>> /\ f.held = {}
            /\ \/ f.pc = "fin" /\ After(t) = "CommitEnd"
               \/ f.pc = "run" /\ After(t) = "Commit" /\ Log[t][cur[t] + 1].ws = <<>>
            /\ UNCHANGED vars
      [] e.event = "RollbackHook" ->
            /\ (At(t, "rb") /\ f.held = {}) \/ Prev(t) = "Panic"
            /\ After(t) = "AbortEnd" /\ UNCHANGED vars
      [] e.event = "CommitEnd"   -> CommitEnd(t) /\ Prev(t) = "CommitHook"
      [] e.event = "AbortEnd"    -> (AbortEnd(t) \/ RetirePanics(t)) /\ Prev(t) = "RollbackHook"
      [] OTHER -> FALSE

\* Steps that touch nothing another thread can see: a closure ends with Err or a panic, a
\* transaction starts inside a closure, or in a destructor inside a commit. The scenarios
\* record them. Such a step is taken as soon as it is its thread's next one, whatever the
\* others are at, which neither adds nor loses an order that matters: it reads and changes
\* only its own thread's state.
IsPrivate(t) == Pending(t) /\ Ev(t).event \in {"EndFail", "Nest", "Destructor"}

TraceInit ==
    /\ Init
    /\ cur = [t \in Threads |-> 1]
    /\ serial = [x \in Vars |-> 0]
    /\ TLCSet(1, 0)

TraceNext ==
    \E t \in Threads :
        /\ IF \E u \in Threads : IsPrivate(u) THEN t = CHOOSE u \in Threads : IsPrivate(u) ELSE Viable(t)
        /\ Match(t)
        /\ cur' = [cur EXCEPT ![t] = @ + 1]
        /\ serial' = IF Ev(t).event = "Swap" THEN [serial EXCEPT ![Ev(t).x] = Ev(t).new] ELSE serial

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

RECURSIVE Sum(_, _)
Sum(f, S) == IF S = {} THEN 0 ELSE LET t == CHOOSE u \in S : TRUE IN f[t] + Sum(f, S \ {t})

Total    == Sum([t \in Threads |-> Len(Log[t])], Threads)
Progress == Sum(cur, Threads) - Cardinality(Threads)

\* At the end of the run: every attempt is over, and the attempts of the run, those that
\* failed too, fit in one order (base.tla). The graph only grows, so its last state is enough.
WholeRun ==
    Progress = Total => /\ \A t \in Threads : stack[t] = <<>>
                        /\ Serializable
                        /\ Opaque

\* The number of events to match: all of them, or fewer (GOAL) to find where a trace
\* that does not match stops.
Goal == IF "GOAL" \in DOMAIN IOEnv /\ IOEnv.GOAL /= "" THEN atoi(IOEnv.GOAL) ELSE Total

\* What each thread with an event left is at.
Where == [t \in {u \in Threads : Pending(u)} |->
            <<cur[t], IF stack[t] = <<>> THEN "idle" ELSE Top(t).pc, Ev(t).event>>]

\* When the goal is reached TLC prints it and stops: with every event matched, the trace
\* is a behaviour of the model. TLC ending without it means no order of the events is one.
\* (Always true: it is listed as an invariant so that TLC evaluates it in every state.)
NotReached ==
    Progress < Goal \/ (PrintT(<<"reached", Progress, "of", Total, Where>>) /\ TLCSet("exit", TRUE))

\* The largest number of events matched so far, printed each time it grows (TLC's
\* register 1, one for each worker: the largest number printed is the largest reached).
\* For a trace that does not match, it says how far the trace can be followed.
\* (Always true, an invariant for the same reason.)
Deepest ==
    Progress <= TLCGet(1) \/ (TLCSet(1, Progress) /\ PrintT(<<"matched", Progress>>))

====
