---- MODULE Trace ----
(***************************************************************************)
(* Trace validation of base.tla against the instrumented code              *)
(* (../harness): is a recorded run of kovan a behaviour of the model?      *)
(*                                                                         *)
(* The code is lock-free, so a run is not one sequence of events. Each     *)
(* thread recorded its own events in order, each with the interval in      *)
(* which its one operation ran (one clock for all threads) and with what   *)
(* the operation itself observed. TLC searches the orders of the threads'  *)
(* events that the intervals allow (Viable) for one in which every event   *)
(* is a step of the model that observes what the code observed.            *)
(***************************************************************************)
EXTENDS base, Json, IOUtils, FiniteSetsExt

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "../traces/first_use-1.json"

\* [thread -> the sequence of its events], as ../harness/preprocess.py writes it.
Log == JsonDeserialize(JsonFile).events

TraceThreads == DOMAIN Log

VARIABLE cur        \* per thread, the index of its next event
traceVars == <<vars, cur>>

Pending(t) == cur[t] <= Len(Log[t])
Ev(t)      == Log[t][cur[t]]

\* A thread's next event may be the next step unless another thread has an event left
\* that ended before this one started.
Viable(t) ==
    /\ Pending(t)
    /\ \A u \in Threads \ {t} : Pending(u) => Ev(u).end >= Ev(t).start

Class(x) == IF x = INV THEN "inv" ELSE IF x = EMPTY THEN "empty" ELSE "list"

SeenIds(e) == {e.w * WordBits + e.seen[k] : k \in DOMAIN e.seen}

\* The step of the model an event records, and what the code observed in it. The checks
\* read the state before the step.
Match(t) ==
    LET e  == Ev(t)
        id == h[t].tid
    IN
    CASE e.event = "OpPin"  -> OpPin(t)
      [] e.event = "OpLoad" -> OpLoad(t, e.g)
      [] e.event = "OpDrop" -> OpDrop(t, e.g)
      [] e.event = "OpExit" -> OpExit(t)
      \* the table (slot.rs:861-863, 684-716)
      [] e.event = "GlobalLoad"   -> GlobalLoad(t) /\ e.published = (table /= NULL)
      [] e.event = "TableBuild"   -> TableBuild(t) /\ e.nonzero = 0
      [] e.event = "TablePublish" -> TablePublish(t) /\ e.won = (table = NULL)
      \* thread IDs (slot.rs:789-839)
      [] e.event = "TidLoadHandedOut" -> TidLoadHandedOut(t) /\ e.handed = nextTid
      [] e.event = "TidLoadWord" ->
            /\ TidLoadWord(t)
            /\ loc[t].w * WordBits < loc[t].handed
            /\ e.w = loc[t].w
            /\ SeenIds(e) = released \cap WordIds(e.w)
      [] e.event = "TidClaim" ->
            /\ TidClaim(t)
            /\ loc[t].seen /= {}
            /\ e.id = Lowest(loc[t].seen)
            /\ e.got = (e.id \in released)
      [] e.event = "TidFreshLoad" -> TidFreshLoad(t) /\ e.cur = nextTid
      [] e.event = "TidFreshCas"  ->
            TidFreshCas(t) /\ e.cur = loc[t].cur /\ e.ok = (nextTid = loc[t].cur)
      [] e.event = "CleanupRelease" -> CleanupRelease(t) /\ e.tid = id
      \* pages (slot.rs:719-737, 379-403, 569-589)
      [] e.event = "PageLoad" ->
            PageLoad(t) /\ e.page = PageOf(loc[t].cur) /\ e.null = (pagePtr[e.page] = NULL)
      [] e.event = "PageAlloc"  -> PageAlloc(t)
      [] e.event = "GroupZero"  -> GroupZero(t) /\ e.g = loc[t].g /\ e.nonzero = 0
      [] e.event = "GroupPairs" -> GroupPairs(t) /\ e.g = loc[t].g /\ e.pairs
      [] e.event = "GroupHelp"  -> GroupHelp(t) /\ e.g = loc[t].g /\ e.whole
      [] e.event = "PagePublish" ->
            /\ PagePublish(t)
            /\ e.page = PageOf(loc[t].cur)
            /\ e.won = (pagePtr[e.page] = NULL)
            /\ e.whole = Cardinality({g \in Groups : GroupWhole(pageMem[<<t, e.page>>][g])})
      \* the reservation (guard.rs:265-272, 568-712, 344-415; slot.rs:606-640)
      [] e.event = "ClaimDone"      -> ClaimDone(t) /\ e.tid = loc[t].tid
      [] e.event = "ActClearTag"    -> ActClearTag(t) /\ e.tagged = tagged[id] /\ e.era = era[id]
      [] e.event = "ActExchange"    -> ActExchange(t) /\ e.prev = Class(first[id])
      [] e.event = "EnterReadEpoch" -> EnterReadEpoch(t) /\ e.epoch = epoch
      [] e.event = "UpdLoadFirst"   -> UpdLoadFirst(t) /\ e.first = Class(first[id])
      [] e.event = "UpdReadEpoch"   -> UpdReadEpoch(t) /\ e.epoch = epoch
      [] e.event = "UpdStoreEra"    -> UpdStoreEra(t) /\ e.era = loc[t].curr
      [] e.event = "TransReadEpoch" -> TransReadEpoch(t) /\ e.epoch = epoch
      [] e.event = "LoadPtr"        -> LoadPtr(t)
      [] e.event = "LoadEpoch"      -> LoadEpoch(t) /\ e.epoch = epoch
      [] e.event = "ColdStoreEra"   -> ColdStoreEra(t) /\ e.era = loc[t].curr
      [] e.event = "ColdLoadPtr"    -> ColdLoadPtr(t)
      [] e.event = "ColdReadEpoch"  -> ColdReadEpoch(t) /\ e.epoch = epoch
      [] e.event = "LeaveMark"      -> LeaveMark(t) /\ e.era = era[id]
      [] e.event = "LeaveExchange"  -> LeaveExchange(t) /\ e.prev = Class(first[id])
      [] OTHER -> FALSE

\* The steps of the model that touch nothing another thread can see: control flow of one
\* thread. The code has no operation to record for them. A thread at one of them takes
\* it before anything else happens, which loses no behaviour: such a step commutes with
\* every step of another thread.
LocalLabels ==
    {"ct_start", "en_act", "en_cold", "en_cold2", "en_done", "up_act", "dp_left",
     "dp_drain", "cu_start", "cu_claimed", "cu_left", "cu_place", "ex_done", "pa_loop",
     "pa_drain", "pa_check", "fl_start", "fl_place"}

IsLocal(t) ==
    \/ pc[t] \in LocalLabels
    \/ pc[t] = "at_word" /\ loc[t].w * WordBits >= loc[t].handed    \* the pass is over
    \/ pc[t] = "at_claim" /\ loc[t].seen = {}                       \* the word is done
    \/ pc[t] = "dr" /\ h[t].cache = {}
    \/ pc[t] = "idle" /\ phase[t] = "post" /\ ~Pending(t)           \* the thread ends

TraceInit == Init /\ cur = [t \in Threads |-> 1] /\ TLCSet(1, 0)

TraceNext ==
    IF \E t \in Threads : IsLocal(t)
    THEN /\ LET t == CHOOSE u \in Threads : IsLocal(u) IN
              IF pc[t] = "idle" THEN OpEnd(t) ELSE Internal(t)
         /\ UNCHANGED cur
    ELSE \E t \in Threads :
            /\ Viable(t)
            /\ Match(t)
            /\ cur' = [cur EXCEPT ![t] = @ + 1]

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

Total    == FoldSet(LAMBDA t, n : n + Len(Log[t]), 0, Threads)
Progress == FoldSet(LAMBDA t, n : n + cur[t] - 1, 0, Threads)

\* The number of events to match: all of them, or fewer (GOAL) to find where a trace
\* that does not match stops.
Goal == IF "GOAL" \in DOMAIN IOEnv THEN atoi(IOEnv.GOAL) ELSE Total

\* What each thread with an event left is at.
Where == [t \in {u \in Threads : Pending(u)} |-> <<cur[t], pc[t], Ev(t).event>>]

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
