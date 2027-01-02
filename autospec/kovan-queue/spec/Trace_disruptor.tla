---- MODULE Trace_disruptor ----
(***************************************************************************)
(* Trace validation of disruptor.tla: see trace_common.tla for the search, *)
(* instrumentation-spec.md for the events.                                 *)
(*                                                                         *)
(* The model names an event by its sequence. The trace gives every event   *)
(* the number its producer wrote, which follows it through its slot.       *)
(***************************************************************************)
EXTENDS disruptor, trace_common

VARIABLE num    \* per slot, the number written to it last (0: the factory's)
traceVars == <<vars, cur, broke, num>>

TraceProducers == RangeOf(Conf.producers)
TraceConsumers == RangeOf(Conf.consumers)
TraceN         == Conf.n
TraceMulti     == Conf.multi
TraceBlocking  == Conf.blocking
TraceBehind    == RangeOf(Conf.behind)
TraceGating    == RangeOf(Conf.gating)
TraceStage     == Conf.stage
TraceOver      == Conf.over
\* The order in which the run registered them.
TraceGates     == Conf.gating
TraceBarriers  == Conf.consumers

\* The step of the model an event records, and what the code observed in it. The checks
\* read the state before the step.
Match(t) ==
    LET e == Ev(t)  l == loc[t] IN
    CASE e.event = "PublishStart" -> PublishStart(t)
      [] e.event = "Claim"        -> Claim(t) /\ e.seq = claim + 1
      [] e.event = "LoadList"     -> LoadList(t) /\ pc'[t] /= "idle" /\ e.n = Len(Gates)
      \* The load of the list panicked, and the caller caught it.
      [] e.event = "ClaimPanics"  -> LoadList(t) /\ pc'[t] = "idle"
      [] e.event = "Abandon"      -> Abandon(t)
      [] e.event = "Gate"         -> Gate(t) /\ e.k = l.k /\ e.seq = cseq[Gates[l.k]]
      [] e.event = "Write"        -> Write(t) /\ e.seq = l.seq
      [] e.event = "Publish"      -> Publish(t) /\ e.seq = l.seq
      [] e.event = "SignalLock"   -> SignalLock(t)
      [] e.event = "SignalNotify" -> SignalNotify(t)
      [] e.event = "SignalUnlock" -> SignalUnlock(t)
      [] e.event = "SpinAlert"    -> SpinAlert(t) /\ e.alerted = alerted[t]
      [] e.event = "SpinCursor"   -> SpinCursor(t) /\ e.seq = DepCursor(t)
      [] e.event = "AfterAlert"   -> AfterAlert(t) /\ e.seq = DepCursor(t)
      [] e.event = "BlockFirst"   -> BlockFirst(t) /\ e.seq = DepCursor(t)
      [] e.event = "BlockLock"    -> BlockLock(t) /\ pc[t] = "wb_lock"
      [] e.event = "BlockRelock"  -> BlockLock(t) /\ pc[t] = "wb_relock"
      [] e.event = "BlockCondition" -> BlockCondition(t) /\ e.seq = DepCursor(t)
      [] e.event = "BlockAlert"   -> BlockAlert(t) /\ e.alerted = alerted[t]
      [] e.event = "BlockSleep"   -> BlockSleep(t)
      [] e.event = "BlockLast"    -> BlockLast(t) /\ e.seq = DepCursor(t)
      [] e.event = "BlockUnlock"  -> BlockUnlock(t)
      [] e.event = "BarrierCheck" -> BarrierCheck(t) /\ e.seq = l.s /\ e.found = avail[Idx(l.s)]
      [] e.event = "Handle" ->
            /\ Handle(t)
            /\ e.seq = l.next
            /\ e.v = num[Idx(l.next)]
            /\ e.last = (l.next = l.a)
      [] e.event = "HandlerPanics" -> HandlerPanics(t) /\ e.seq = l.next
      [] e.event = "StoreSequence" -> StoreSequence(t) /\ e.seq = l.a
      [] e.event = "RunAlerted"   -> RunAlerted(t) /\ e.alerted = alerted[t]
      [] e.event = "CloseStart"   -> CloseStart
      [] e.event = "CloseAlert"   -> CloseAlert /\ e.k = l.k
      [] e.event = "CloseJoin"    -> CloseJoin /\ e.k = l.k
      [] OTHER -> FALSE

Follow(t) ==
    num' = IF Ev(t).event = "Write" THEN [num EXCEPT ![Idx(loc[t].seq)] = Ev(t).v] ELSE num

\* The one step that touches nothing another thread can see, and that the code has no
\* operation to record for: the closer goes on to the next barrier or to the joins.
IsLocal == pc[Closer] = "cl_next"

\* The invariants that the code as it is does not keep in every run (D-3, D-4, D-5, D-7, D-9
\* and D-11 of ../confirmed-bugs.md).
Broken ==
    LET holds == [NoSlotRace |-> NoSlotRace, EventIntact |-> EventIntact, OnlyPublished |-> OnlyPublished,
                  NoLostWakeup |-> NoLostWakeup, AlertStops |-> AlertStops, BlockingSleeps |-> BlockingSleeps] IN
    {name \in DOMAIN holds : ~holds[name]}
OnlyNamed == Broken \subseteq Breaks

TraceInit == Init /\ CurInit /\ num = [i \in Slots |-> 0]

TraceNext ==
    IF IsLocal THEN CloseNext /\ UNCHANGED <<cur, broke, num>>
    ELSE \E t \in Threads : Viable(t) /\ Match(t) /\ Follow(t) /\ Advance(t, Broken')

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

NotReached == Unreached([t \in {u \in Threads : Pending(u)} |-> <<cur[t], pc[t], Ev(t).event>>])
====
