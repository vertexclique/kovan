---- MODULE Trace_seg ----
(***************************************************************************)
(* Trace validation of seg_queue.tla: see trace_common.tla for the search, *)
(* instrumentation-spec.md for the events.                                 *)
(*                                                                         *)
(* The trace gives every segment and every value a number. A segment's     *)
(* number is bound to the node of the model that the segment became when   *)
(* it was allocated; a value's number follows the value through its cell.  *)
(***************************************************************************)
EXTENDS seg_queue, trace_common

VARIABLES
    segno,  \* per node, the number of the segment it is
    num,    \* per node and cell, the number of the value written to it last
    arg,    \* per thread, the number of the value it pushes
    ans     \* per thread, what the model says its last call answered
traceVars == <<vars, cur, broke, segno, num, arg, ans>>

TraceK        == Conf.k
TraceStartId  == Conf.start
TraceStartIdx == Conf.idx
TraceNodes    == Conf.nodes

Says(r, v) == [r |-> r, v |-> v]
No(n)      == IF n = NULL THEN 0 ELSE segno[n]
\* A claim word as it was recorded, and the state of a cell (163-168).
IsWord(e, w) == e.id = Id(w.a) /\ e.i = w.i
State(n)     == CASE n = 0 -> "E" [] n = 1 -> "F" [] OTHER -> "T"

\* The step of the model an event records, and what the code observed in it. The checks
\* read the state before the step, except for the segment PushLoadNext makes.
Match(t) ==
    LET e == Ev(t)  l == loc[t] IN
    CASE e.event = "PushStart"    -> PushStart(t)
      [] e.event = "PushLoadTail" -> PushLoadTail(t) /\ e.seg = No(tp)
      [] e.event = "PushClaim"    -> PushClaim(t) /\ IsWord(e, tw)
      [] e.event = "PushWrite"    -> PushWrite(t) /\ e.seg = No(l.seg) /\ e.i = l.i /\ e.v = arg[t]
      [] e.event = "PushLand"     -> PushLand(t) /\ e.ok = (ncell[l.seg][l.i] = "E")
      [] e.event = "PushLoadNext" ->
            /\ PushLoadNext(t)
            /\ e.seg = No(l.seg)
            /\ e.next = No(nnext[l.seg])
            /\ e.next = 0 =>
                 /\ e.to = Id(nid'[loc'[t].spare])
                 /\ e.v = arg[t]
                 /\ IF l.spare /= NULL THEN e.spare = No(l.spare) ELSE \A n \in Nodes : segno[n] /= e.spare
      [] e.event = "PushLink" -> PushLink(t) /\ e.ok = (nnext[l.seg] = NULL) /\ e.found = No(nnext[l.seg])
      [] e.event = "AdvanceWordLoad" -> AdvanceWordLoad(t) /\ IsWord(e, tw)
      [] e.event = "AdvanceWordCas"  ->
            /\ AdvanceWordCas(t)
            /\ e.ok = SameWord(tw, l.w) /\ IsWord(e, tw)
            /\ IsWord(e.to, [a |-> l.s + 1, i |-> 1])
      [] e.event = "AdvancePointer" -> AdvancePointer(t) /\ e.ok = (tp = l.tail)
      [] e.event = "CatchTailLoad"  -> CatchTailLoad(t) /\ e.seg = No(tp)
      [] e.event = "CatchTailWord"  -> CatchTailWord(t) /\ IsWord(e, tw)
      [] e.event = "CatchTailNext"  -> CatchTailNext(t) /\ e.next = No(nnext[l.h])
      [] e.event = "CatchTailCas"   -> CatchTailCas(t) /\ e.ok = (tp = l.h)
      [] e.event = "LocateNext" -> LocateNext(t) /\ e.seg = No(l.seg) /\ e.next = No(nnext[l.seg])
      [] e.event = "LocateHead" -> LocateHead(t) /\ e.seg = No(hp)
      [] e.event = "PopStart"     -> PopStart(t, "pop")
      [] e.event = "TryPopStart"  -> PopStart(t, "try")
      [] e.event = "IsEmptyStart" -> IsEmptyStart(t)
      [] e.event = "ViewHead" -> ViewHead(t) /\ IsWord(e, hw)
      [] e.event = "ViewTail" -> (PopViewFree(t) \/ PopView(t) \/ IsEmptyView(t)) /\ IsWord(e, tw)
      [] e.event = "PopLoadHead"     -> PopLoadHead(t) /\ e.seg = No(hp)
      [] e.event = "IsEmptyLoadHead" -> IsEmptyLoadHead(t) /\ e.seg = No(hp)
      [] e.event = "TryPopState" -> TryPopState(t) /\ State(e.state) = ncell[l.seg][l.i]
      [] e.event = "PopClaim"    -> PopClaim(t) /\ e.ok = SameWord(hw, [a |-> l.s, i |-> l.i])
      [] e.event = "PopTake" ->
            /\ PopTake(t)
            /\ State(e.state) = ncell[l.seg][l.i]
            /\ e.state = 1 => e.v = num[l.seg][l.i]
      [] e.event = "DrainLoadNext" -> DrainLoadNext(t) /\ e.seg = No(l.seg) /\ e.next = No(nnext[l.seg])
      [] e.event = "DrainWordLoad" -> DrainWordLoad(t) /\ IsWord(e, hw)
      [] e.event = "DrainWordCas"  ->
            /\ DrainWordCas(t)
            /\ e.ok = SameWord(hw, l.w) /\ IsWord(e, hw)
            /\ IsWord(e.to, [a |-> l.s + 1, i |-> 0])
      [] e.event = "CatchHeadLoad"    -> CatchHeadLoad(t) /\ e.seg = No(hp)
      [] e.event = "CatchHeadWord"    -> CatchHeadWord(t) /\ IsWord(e, hw)
      [] e.event = "CatchHeadNext"    -> CatchHeadNext(t) /\ e.next = No(nnext[l.h])
      [] e.event = "CatchHeadTail"    -> CatchHeadTail(t) /\ e.seg = No(tp)
      [] e.event = "CatchHeadTailCas" -> CatchHeadTailCas(t) /\ e.ok = (tp = l.h)
      [] e.event = "CatchHeadCas"     -> CatchHeadCas(t) /\ e.ok = (hp = l.h)
      [] e.event = "LenStart" -> LenStart(t)
      [] e.event = "LenFront" -> LenFront(t) /\ IsWord(e, hw)
      [] e.event = "LenBack"  -> LenBack(t) /\ IsWord(e, tw)
      \* kovan gives a segment back: the thread it happens on is of no matter.
      [] e.event = "Free" -> \E n \in Nodes : segno[n] = e.seg /\ Free(n)
      [] e.event = "DropQueue" ->
            /\ DropQueue
            /\ e.values = Cardinality(FullIn(From(hp)))
            /\ e.segments = Cardinality(From(hp))
      [] OTHER -> FALSE

\* What the call of t answered, seen in the step that ended it.
Answer(t) ==
    LET e == Ev(t)  l == loc[t] IN
    CASE l.op = "push"     -> Says("ok", 0)
      [] l.op = "len"      -> Says("len", LenAnswer(t))
      [] l.op = "is_empty" -> Says(IF e.event = "ViewTail" /\ View(t) = "claimed" THEN "false" ELSE "true", 0)
      [] e.event = "PopTake"     -> Says("some", num[l.seg][l.i])
      [] e.event = "TryPopState" -> Says("busy", 0)
      [] OTHER -> Says("none", 0)

Follow(t) ==
    LET e == Ev(t)  made == e.event = "PushLoadNext" /\ pc'[t] = "pu_link"  n == loc'[t].spare IN
    /\ segno' = IF made THEN [segno EXCEPT ![n] = e.spare] ELSE segno
    /\ num' = IF made THEN [num EXCEPT ![n][0] = e.v]
              ELSE IF e.event = "PushWrite" THEN [num EXCEPT ![loc[t].seg][loc[t].i] = e.v] ELSE num
    /\ arg' = IF e.event = "PushStart" THEN [arg EXCEPT ![t] = e.v] ELSE arg
    /\ ans' = IF pc[t] /= "idle" /\ pc'[t] = "idle" THEN [ans EXCEPT ![t] = Answer(t)] ELSE ans

\* A call's answer touches nothing another thread can see: it is checked before anything
\* else happens, which loses no order.
IsLocal(t) == Pending(t) /\ Ev(t).event = "Returned"
Returned(t) ==
    /\ pc[t] = "idle"
    /\ ans[t] = Says(Ev(t).r, Ev(t).v)
    /\ UNCHANGED <<vars, segno, num, arg, ans>>

TraceInit ==
    /\ Init /\ CurInit
    /\ segno = [n \in Nodes |-> IF n = 1 THEN 1 ELSE 0]
    /\ num = [n \in Nodes |-> [i \in Cells |-> 0]]
    /\ arg = [t \in Threads |-> 0]
    /\ ans = [t \in Threads |-> Says("", 0)]

TraceNext ==
    IF \E t \in Threads : IsLocal(t)
    THEN LET t == CHOOSE u \in Threads : IsLocal(u) IN Returned(t) /\ Advance(t, {})
    ELSE \E t \in Threads : Viable(t) /\ Match(t) /\ Watch /\ Follow(t) /\ Advance(t, {})

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

NotReached == Unreached([t \in {u \in Threads : Pending(u)} |-> <<cur[t], pc[t], Ev(t).event>>])
====
