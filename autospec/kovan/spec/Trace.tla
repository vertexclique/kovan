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

\* As ../harness/preprocess.py writes it: events, [thread -> the sequence of its events];
\* ids, the thread IDs of the copy that ran; dtor and ops, the number among its thread's values
\* of the one whose destructor calls kovan (0: none), and how many operations it starts; nodes
\* and batches, how many values one thread made and how many batches it placed at most.
Recorded == JsonDeserialize(JsonFile)
Log      == Recorded.events

\* The constants of the model that a trace gives (Trace.cfg). Of the code's 65,536 thread IDs
\* the model keeps those of two pages: a run that hands out more does not validate.
TraceThreads   == DOMAIN Log
TraceIds       == IF Recorded.ids > 256 THEN 256 ELSE Recorded.ids
TraceNodes     == Recorded.nodes
TraceBatches   == Recorded.batches + 1   \* one more: a batch left that no scan was made for
TraceDtorNodes == {Recorded.dtor} \ {0}
TraceDtorLen   == Recorded.ops + 1       \* the last is its end, which the code records (DtorEnd)

VARIABLES
    cur,        \* per thread, the index of its next event
    dropped     \* the values whose destructor the code was seen to run
traceVars == <<vars, cur, dropped>>

Pending(t) == cur[t] <= Len(Log[t])
Ev(t)      == Log[t][cur[t]]

\* The threads whose next event may be the next step: no thread has an event left that ended
\* before it started.
Viable ==
    LET left    == {t \in Threads : Pending(t)}
        soonest == Min({Ev(t).end : t \in left})
    IN  {t \in left : Ev(t).start <= soonest}

Class(x) == IF x = INV THEN "inv" ELSE IF x = EMPTY THEN "empty" ELSE "list"

SeenIds(e) == {e.w * WordBits + e.seen[k] : k \in DOMAIN e.seen}

\* The step of the model an event records, and what the code observed in it. The checks
\* read the state before the step.
Match(t) ==
    LET e   == Ev(t)
        id  == h[t].tid
        ent == Entry(loc[t].b, loc[t].s)
    IN
    CASE e.event = "OpPin"  -> OpPin(t)
      [] e.event = "OpLoad" -> OpLoad(t, e.g)
      [] e.event = "OpDrop" -> OpDrop(t, e.g)
      [] e.event = "OpExit" -> OpExit(t)
      [] e.event = "OpReplace"     -> OpReplace(t, e.g, e.give)
      [] e.event = "OpRetireOwn"   -> OpRetireOwn(t)
      [] e.event = "OpRetireGiven" -> OpRetireGiven(t) /\ loc'[t].node = e.n
      [] e.event = "OpFlush"       -> OpFlush(t)
      [] e.event = "DtorEnd"       -> DtorEnd(t)
      \* the table (slot.rs:933-935, 684-716)
      [] e.event = "GlobalLoad"   -> GlobalLoad(t) /\ e.published = (table /= NULL)
      [] e.event = "TableBuild"   -> TableBuild(t) /\ e.nonzero = 0
      [] e.event = "TablePublish" -> TablePublish(t) /\ e.won = (table = NULL)
      \* thread IDs (slot.rs:799-904)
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
      [] e.event = "CleanupSettle" -> CleanupSettle(t) /\ e.tid = id /\ released' /= released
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
      \* the reservation (guard.rs:296-311, 414-485, 552-817; slot.rs:606-640)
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
      \* births and the epoch (guard.rs:249-258, 329-331, 1360-1391, 1926-1929)
      [] e.event = "NodeNew"        -> (ReplaceNew(t) \/ RetireOwnNew(t)) /\ e.birth = Birth(t)
      [] e.event = "ReplaceSwap"    -> ReplaceSwap(t) /\ e.old = cell
      [] e.event = "EpochAdvance"   ->
            (RetireAdvance(t) \/ PlaceAdvance(t)) /\ epoch' = epoch + 1 /\ e.epoch = epoch'
      [] e.event = "BirthRefresh"   ->
            (RetireAdvance(t) \/ PlaceAdvance(t)) /\ epoch' = epoch /\ e.epoch = epoch
      \* a batch placed (guard.rs:1537-1750)
      [] e.event = "ScanReadMax"    -> ScanReadMax(t) /\ e.max = nextTid
      [] e.event = "ScanFirst"      ->
            ScanFirst(t) /\ loc[t].i < loc[t].max /\ e.i = loc[t].i /\ e.first = Class(first[e.i])
      [] e.event = "ScanEra"        ->
            /\ ScanEra(t)
            /\ e.i = loc[t].i
            /\ e.min = bMin[loc[t].b]
            /\ e.covers = Covers(e.i, e.min)
      [] e.event = "InsertCheckFirst" ->
            InsertCheckFirst(t) /\ e.i = loc[t].s /\ e.left = (first[e.i] = INV)
      [] e.event = "InsertCheckEra" ->
            InsertCheckEra(t) /\ e.covers = Covers(loc[t].s, bMin[loc[t].b])
      [] e.event = "InsertExchange" -> InsertExchange(t) /\ e.prev = Class(first[loc[t].s])
      [] e.event = "InsertRollback" -> InsertRollback(t) /\ e.ok = (first[loc[t].s] = ent)
      [] e.event = "InsertLink"     -> InsertLink(t) /\ e.ok = (nxt[ent] = NULL)
      [] e.event = "InsertCheckTag" -> InsertCheckTag(t) /\ e.left = tagged[loc[t].s]
      [] e.event = "InsertUndo"     -> InsertUndo(t) /\ e.ok = (first[loc[t].s] = ent)
      [] e.event = "InsertAdjust"   -> InsertAdjust(t) /\ e.refs = refs[loc[t].b] + loc[t].adjs
      \* a list walked (reclaim.rs:260-299)
      [] e.event = "TravSwap"       -> TravSwap(t) /\ e.last = (nxt[loc[t].trav] = NULL)
      [] e.event = "TravDec"        -> TravDec(t) /\ e.free = (refs[loc[t].trav[1]] = 1)
      [] OTHER -> FALSE

\* What the thread's own code saw, which is no step of the model: the value its last load
\* returned; a pin that panicked, so that no guard was made; a destructor run, once for a
\* value and only for one the model has freed.
Saw(t) ==
    LET e == Ev(t) IN
    /\ UNCHANGED vars
    /\ CASE e.event = "Loaded" ->
              Between(t) /\ loc[t].tok = e.g /\ loc[t].ptr = e.n /\ UNCHANGED dropped
         [] e.event = "Panicked" ->
              pc[t] = "idle" /\ guards[t] = {} /\ h[t].pin = 0 /\ h[t].panicked = "pin" /\ UNCHANGED dropped
         [] e.event = "Freed" ->
              nodeSt[e.n] = "freed" /\ e.n \notin dropped /\ dropped' = dropped \cup {e.n}
         [] OTHER -> FALSE

\* The steps the code has no operation to record for: a thread's control flow, and its end. A
\* thread at one of them takes it before anything else happens, which loses no behaviour: such
\* a step commutes with every step of another thread.
IsLocal(t) == Control(t) \/ (pc[t] = "idle" /\ phase[t] = "post" /\ ~Pending(t))

TraceInit == Init /\ cur = [t \in Threads |-> 1] /\ dropped = {} /\ TLCSet(1, 0)

TraceNext ==
    IF \E t \in Threads : IsLocal(t)
    THEN /\ LET t == CHOOSE u \in Threads : IsLocal(u) IN
              IF pc[t] = "idle" THEN OpEnd(t) ELSE Internal(t)
         /\ UNCHANGED <<cur, dropped>>
    ELSE \E t \in Viable :
            /\ (Match(t) /\ UNCHANGED dropped) \/ Saw(t)
            /\ cur' = [cur EXCEPT ![t] = @ + 1]

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

Total    == FoldSet(LAMBDA t, n : n + Len(Log[t]), 0, Threads)
Progress == FoldSet(LAMBDA t, n : n + cur[t] - 1, 0, Threads)

\* The number of events to match: all of them, or fewer (GOAL) to find where a trace
\* that does not match stops.
Goal == IF "GOAL" \in DOMAIN IOEnv THEN atoi(IOEnv.GOAL) ELSE Total

\* With every event matched the threads have ended, none of them inside an operation, and the
\* destructors the code ran are those of the values the model freed, no fewer.
AtGoal ==
    /\ Progress >= Goal
    /\ Goal = Total => (AllDone /\ dropped = {n \in NodeIds : nodeSt[n] = "freed"})

\* What each thread with an event left is at.
Where == [t \in {u \in Threads : Pending(u)} |-> <<cur[t], pc[t], Ev(t).event>>]

\* When the goal is reached TLC prints it and stops: with every event matched, the trace
\* is a behaviour of the model. TLC ending without it means no order of the events is one.
\* (Always true: it is listed as an invariant so that TLC evaluates it in every state.)
NotReached ==
    ~AtGoal \/ (PrintT(<<"reached", Progress, "of", Total, Where>>) /\ TLCSet("exit", TRUE))

\* The largest number of events matched so far, printed each time it grows (TLC's
\* register 1, one for each worker: the largest number printed is the largest reached).
\* For a trace that does not match, it says how far the trace can be followed.
\* (Always true, an invariant for the same reason.)
Deepest ==
    Progress <= TLCGet(1) \/ (TLCSet(1, Progress) /\ PrintT(<<"matched", Progress>>))

====
