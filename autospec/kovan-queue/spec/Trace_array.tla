---- MODULE Trace_array ----
(***************************************************************************)
(* Trace validation of array_queue.tla: see trace_common.tla for the       *)
(* search, instrumentation-spec.md for the events.                         *)
(*                                                                         *)
(* The model names a value by its push's claim. The trace gives every      *)
(* value a number, which follows the value through its slot: a pop has to  *)
(* return the number that the model says was pushed there.                 *)
(***************************************************************************)
EXTENDS array_queue, trace_common

VARIABLES
    num,    \* per slot, the number of the value written to it last
    arg,    \* per thread, the number of the value its call works with
    ans     \* per thread, what the model says its last call answered
traceVars == <<vars, cur, broke, num, arg, ans>>

TraceCap   == Conf.cap
TraceStart == Conf.start

Says(r, v) == [r |-> r, v |-> v]
Truth(b)   == Says(IF b THEN "true" ELSE "false", 0)

\* The step of the model an event records, and what the code observed in it. The checks
\* read the state before the step.
Match(t) ==
    LET e == Ev(t)  p == loc[t].pos IN
    CASE e.event = "PushStart"     -> PushStart(t)
      [] e.event = "PushLoadTail"  -> PushLoadTail(t) /\ e.pos = tail
      [] e.event = "PushLoadStamp" -> PushLoadStamp(t) /\ e.stamp = stamp[Idx(p)]
      [] e.event = "PushCas"       -> PushCas(t) /\ e.ok = (tail = p) /\ e.to = After(p)
      [] e.event = "PushValue"     -> PushValue(t) /\ e.v = arg[t]
      [] e.event = "PushStamp"     -> PushStamp(t) /\ e.stamp = p + 1
      [] e.event = "PushLoadHead"  -> PushLoadHead(t) /\ e.pos = head
      [] e.event = "PopStart"      -> PopStart(t)
      [] e.event = "PopLoadHead"   -> PopLoadHead(t) /\ e.pos = head
      [] e.event = "PopLoadStamp"  -> PopLoadStamp(t) /\ e.stamp = stamp[Idx(p)]
      [] e.event = "PopCas"        -> PopCas(t) /\ e.ok = (head = p) /\ e.to = After(p)
      [] e.event = "PopValue"      -> PopValue(t) /\ e.v = num[Idx(p)]
      [] e.event = "PopStamp"      -> PopStamp(t) /\ e.stamp = Wrap(p + Lap)
      [] e.event = "PopLoadTail"   -> PopLoadTail(t) /\ e.pos = tail
      [] e.event = "IsEmptyStart"  -> IsEmptyStart(t)
      [] e.event = "IsEmptyFirst"  -> IsEmptyFirst(t) /\ e.pos = head
      [] e.event = "IsEmptySecond" -> IsEmptySecond(t) /\ e.pos = tail
      [] e.event = "IsFullStart"   -> IsFullStart(t)
      [] e.event = "IsFullFirst"   -> IsFullFirst(t) /\ e.pos = head
      [] e.event = "IsFullSecond"  -> IsFullSecond(t) /\ e.pos = tail
      \* The drop pops until the queue is empty (214-222).
      [] e.event = "Dropped" ->
            /\ \A u \in Threads : pc[u] = "idle"
            /\ np = nq
            /\ UNCHANGED vars
      [] OTHER -> FALSE

\* What the call of t answered, seen in the step that ended it.
Answer(t) ==
    CASE pc[t] = "pu_set"  -> Says("ok", 0)
      [] pc[t] = "pu_head" -> Says("full", arg[t])                 \* the value comes back (133-134)
      [] pc[t] = "po_set"  -> Says("some", arg[t])
      [] pc[t] = "po_tail" -> Says("none", 0)
      [] pc[t] = "ie_2"    -> Truth(loc[t].pos = tail)
      [] OTHER             -> Truth(tail = Wrap(loc[t].pos + Lap))

Follow(t) ==
    LET e == Ev(t) IN
    /\ num' = IF e.event = "PushValue" THEN [num EXCEPT ![Idx(loc[t].pos)] = e.v] ELSE num
    /\ arg' = IF e.event \in {"PushStart", "PopValue"} THEN [arg EXCEPT ![t] = e.v] ELSE arg
    /\ ans' = IF pc[t] /= "idle" /\ pc'[t] = "idle" THEN [ans EXCEPT ![t] = Answer(t)] ELSE ans

\* A call's answer touches nothing another thread can see: it is checked before anything
\* else happens, which loses no order.
IsLocal(t) == Pending(t) /\ Ev(t).event = "Returned"
Returned(t) ==
    /\ pc[t] = "idle"
    /\ ans[t] = Says(Ev(t).r, Ev(t).v)
    /\ UNCHANGED <<vars, num, arg, ans>>

\* The one invariant that the code as it is does not keep (D-1).
Broken    == IF IsFullTruthful THEN {} ELSE {"IsFullTruthful"}
OnlyNamed == Broken \subseteq Breaks

TraceInit ==
    /\ Init /\ CurInit
    /\ num = [i \in Slots |-> 0]
    /\ arg = [t \in Threads |-> 0]
    /\ ans = [t \in Threads |-> Says("", 0)]

TraceNext ==
    IF \E t \in Threads : IsLocal(t)
    THEN LET t == CHOOSE u \in Threads : IsLocal(u) IN Returned(t) /\ Advance(t, {})
    ELSE \E t \in Threads : Viable(t) /\ Match(t) /\ Watch /\ Follow(t) /\ Advance(t, Broken')

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

NotReached == Unreached([t \in {u \in Threads : Pending(u)} |-> <<cur[t], pc[t], Ev(t).event>>])
====
