---- MODULE Trace ----
(***************************************************************************)
(* Trace validation of base.tla against the instrumented code              *)
(* (../../harness): is a recorded run of HopscotchMap a behaviour of the   *)
(* model?                                                                  *)
(*                                                                         *)
(* The map is lock-free, so a run is not one sequence of events. Each      *)
(* thread recorded its own events in order, each with the interval in      *)
(* which its one operation ran (one clock for all threads) and with what   *)
(* the operation itself observed. TLC searches the orders of the threads'  *)
(* events that the intervals allow (Viable) for one in which every event   *)
(* is a step of the model that observes what the code observed.            *)
(*                                                                         *)
(* An entry and a table of the model are bound to an address of the run by *)
(* the event that first shows them; from there on every word the code read *)
(* has to name the address its model word is bound to. An address may name *)
(* a second entry only when the model says that the first could be freed   *)
(* (Fresh): retired, with no guard left that loaded it before.             *)
(***************************************************************************)
EXTENDS base, Json, IOUtils, FiniteSetsExt

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "../../traces/hopscotch/conditional-1.json"

\* As ../../harness/preprocess.py writes it: [events: thread -> its events, and the constants].
Data == JsonDeserialize(JsonFile)
Log  == Data.events
TraceThreads == DOMAIN Log
TraceKeys    == {Data.keys[i] : i \in DOMAIN Data.keys}
TraceNodes   == Data.nodes
TraceTabs    == Data.tabs
TracePanics  == Data.panics
HashId(k)    == k

VARIABLES
    cur,   \* per thread, the index of its next event
    at     \* [nd: entry -> its address, tb: table -> its address], 0: not seen yet
traceVars == <<vars, cur, at>>

Pending(t) == cur[t] <= Len(Log[t])
Ev(t)      == Log[t][cur[t]]

\* A thread's next event may be the next step unless another thread has an event left that ended
\* before this one started.
Viable(t) ==
    /\ Pending(t)
    /\ \A u \in Procs \ {t} : Pending(u) => Ev(u).end >= Ev(t).start

\* ---------------------------------------------------------------------------
\* What an event says of words, entries and tables
\* ---------------------------------------------------------------------------
Word(e) == [hop |-> {e.hop[i] : i \in DOMAIN e.hop}, g |-> e.g, s |-> e.s]
Names(w, a) == IF w > 0 THEN at.nd[w] = a ELSE w = a
Same == UNCHANGED at
\* The allocator gives an address out again only when what had it was freed.
Fresh(n, a) ==
    \A x \in NodeIds \ {n} : at.nd[x] = a => (mem.st[x] = "free" \/ Reclaimed(mem, x))
BindNode(n, a) == a > 0 /\ Fresh(n, a) /\ at' = [at EXCEPT !.nd[n] = a]
\* The entry a failed claim would have linked is still its thread's own: no entry in use has its
\* address.
OwnNode(n, a) == a > 0 /\ Fresh(n, a) /\ Same
BindTab(t, a) ==
    /\ \A x \in TabIds \ {t} : at.tb[x] = a =>
          (mem.tst[x] = "ret" /\ \A q \in Procs : loc[q].t /= x)
    /\ at' = [at EXCEPT !.tb[t] = a]
\* The current table, read: its address is known, or shows here first (the map's first table).
SeesTable(e) == IF at.tb[mem.cur] = 0 THEN BindTab(mem.cur, e.tab) ELSE at.tb[mem.cur] = e.tab /\ Same
Ctl(l, h) == mem.ctl[l.t][h]
Owner(l) == OwnerOf(mem, l)

\* The call an event starts; contains_key is get, which answers whether.
Call(e) == [o |-> IF e.o = "contains" THEN "get" ELSE e.o, k |-> e.k, v |-> e.v]

\* ---------------------------------------------------------------------------
\* The step of the model an event records, and what the code observed in it. A check that follows
\* the step reads the state it leaves (primed), any other the state before it.
\* ---------------------------------------------------------------------------
MatchCall(t, e, l) ==
    CASE e.event = "Call"     -> Start(t, Call(e)) /\ Same
      [] e.event = "Return"   ->
            /\ At(t, "idle") /\ UNCHANGED vars /\ Same
            /\ IF e.o = "contains" THEN e.ans = (IF l.ans = NONE THEN 0 ELSE 1) ELSE e.ans = l.ans
      [] e.event = "Panicked" -> At(t, "idle") /\ UNCHANGED vars /\ Same

\* Reads (hop_read.tla).
MatchRead(t, e, l) ==
    CASE e.event = "LookTable" -> LookTable(t) /\ SeesTable(e)
      [] e.event = "LookCtl"   -> LookCtl(t) /\ e.h = l.h /\ Word(e) = Ctl(l, l.h) /\ Same
      [] e.event = "LookSlot"  ->
            /\ LookSlot(t) /\ e.slot = l.h + Lowest(l.rest)
            /\ Names(mem.slt[l.t][e.slot], e.node) /\ Same
      [] e.event = "LookHit"   -> LookHit(t) /\ e.val = mem.nd[l.e].v /\ Same
      [] e.event = "LookAgain" -> LookAgain(t) /\ e.h = l.h /\ Word(e) = Ctl(l, l.h) /\ Same
      [] e.event = "IterTable" -> IterTable(t) /\ SeesTable(e)
      [] e.event = "IterSlot"  ->
            /\ IterSlot(t) /\ e.slot = l.i
            /\ LET w == mem.slt[l.t][l.i] IN
               /\ Names(IF w = RSV THEN 0 ELSE w, e.node)
               /\ w > 0 => /\ e.k = mem.nd[w].k /\ e.val = mem.nd[w].v
                           /\ e.got = (e.k \notin l.met)
            /\ Same

\* The home guard and the writes under it (hop_write.tla). A guard is taken and released by the
\* writer of its home and by a displacement that moves an entry of it.
MatchWrite(t, e, l) ==
    CASE e.event = "WriteWait" -> WriteWait(t) /\ Same
      [] e.event = "HomeTable" -> HomeTable(t) /\ SeesTable(e)
      [] e.event = "HomeLatch" -> HomeLatch(t) /\ e.latched = mem.latch /\ Same
      [] e.event = "GuardLoad" ->
            /\ \/ HomeCtl(t) /\ e.h = l.h
               \/ MoveCtl(t) /\ e.h = Owner(l)
            /\ Word(e) = Ctl(l, e.h) /\ Same
      [] e.event = "GuardCas"  ->
            /\ \/ HomeCas(t) /\ e.h = l.h
               \/ MoveGuard(t) /\ e.h = Owner(l)
            /\ Word(e) = Ctl(l, e.h) /\ e.ok = (Ctl(l, e.h) = l.cw) /\ Same
      [] e.event = "HomeScan"  ->
            /\ HomeScan(t)
            /\ LET os == KeySlots(mem, l) IN
               IF os = {} THEN e.node = 0
               ELSE e.slot = l.h + Lowest(os) /\ Names(Slot(mem, l.t, e.slot), e.node)
            /\ Same
      [] e.event = "Release"   ->
            /\ \/ (HomeRelease(t) \/ HeldRefuse(t)) /\ e.h = l.h
               \/ MoveRelease(t) /\ e.h = Owner(l)
            /\ Word(e) = mem'.ctl[l.t][e.h] /\ Same
      [] e.event = "HeldReplace" ->
            /\ HeldReplace(t) /\ e.slot = l.h + l.i
            /\ mem'.slt[l.t][e.slot] > 0 /\ BindNode(mem'.slt[l.t][e.slot], e.node)
      [] e.event = "Retire"    ->
            /\ ReplaceRetire(t) \/ UnlinkRetire(t) \/ ClearRetire(t)
            /\ Names(l.e, e.node) /\ Same
      [] e.event = "HeldUnlink" -> HeldUnlink(t) /\ e.slot = l.h + l.i /\ Same
      [] e.event = "CountOut"  -> CountOut(t) /\ e.prev = mem.cnt /\ e.shk = mem.shk[l.t] /\ Same
      [] e.event = "Look"      ->
            /\ PlaceLook(t) \/ Probe(t)
            /\ e.slot = l.h + l.i /\ e.free = (Slot(mem, l.t, e.slot) = 0) /\ Same
      [] e.event = "PlaceBit"  -> PlaceBit(t) /\ e.h = l.h /\ Word(e) = mem'.ctl[l.t][l.h] /\ Same
      [] e.event = "PlaceCas"  ->
            /\ PlaceCas(t) /\ e.slot = l.h + l.i /\ e.ok = (Slot(mem, l.t, e.slot) = 0)
            /\ (e.node = RSV) = IsCompute(l)
            /\ CASE IsCompute(l) -> Same
                 [] e.ok         -> BindNode(l.new, e.node)
                 [] OTHER        -> OwnNode(l.new, e.node)
      [] e.event = "PlaceBack" -> PlaceBack(t) /\ e.h = l.h /\ Word(e) = mem'.ctl[l.t][l.h] /\ Same
      [] e.event = "CountIn"   -> CountIn(t) /\ e.count = mem.cnt + 1 /\ Same
      [] e.event = "ReadOwn"   -> ReadOwn(t) /\ e.val = l.ans /\ Same
      [] e.event = "ReservedFill" ->
            /\ ReservedFill(t) /\ e.slot = l.h + l.i
            /\ mem'.slt[l.t][e.slot] > 0 /\ BindNode(mem'.slt[l.t][e.slot], e.node)
      [] e.event = "ReservedDrop" -> ReservedDrop(t) /\ e.slot = l.h + l.i /\ Same

\* Displacement (hop_move.tla).
MatchMove(t, e, l) ==
    CASE e.event = "MoveLoad"  ->
            /\ MoveLoad(t) /\ e.slot = l.from
            /\ Names(Slot(mem, l.t, l.from), e.node) /\ Same
      [] e.event = "MoveSame"  -> MoveSame(t) /\ e.same = (Slot(mem, l.t, l.from) = l.mw) /\ Same
      [] e.event = "MoveLink"  ->
            MoveLink(t) /\ e.slot = l.free /\ e.ok = (Slot(mem, l.t, l.free) = 0) /\ Same
      [] e.event = "MoveStamp" ->
            MoveStamp(t) /\ e.h = Owner(l) /\ Word(e) = mem'.ctl[l.t][e.h] /\ Same
      [] e.event = "MoveFree"  -> MoveFree(t) /\ e.slot = l.from /\ Same

\* Resize, its undo, clear (hop_table.tla).
\* A copy that fits: every slot of the new table holds the key and the value the code put there.
Layout(e, m, nt) ==
    LET seen == {e.nodes[i] : i \in DOMAIN e.nodes}      \* <<slot, address, key, value>>
        of(n) == {x \in seen : m.slt[nt][x[1]] = n}
    IN /\ {x[1] : x \in seen} = {i \in Slots(m, nt) : m.slt[nt][i] /= 0}
       /\ \A x \in seen : LET n == m.slt[nt][x[1]] IN
             m.nd[n].k = x[3] /\ m.nd[n].v = x[4] /\ x[2] > 0 /\ Fresh(n, x[2])
       /\ at' = [at EXCEPT !.nd = [n \in NodeIds |->
                    IF of(n) = {} THEN @[n] ELSE (CHOOSE x \in of(n) : TRUE)[2]]]

MatchTable(t, e, l) ==
    CASE e.event = "ResizeLatch" -> ResizeLatch(t) /\ e.ok = ~mem.latch /\ Same
      [] e.event = "ClearLatch"  -> ClearLatch(t) /\ Same
      [] e.event = "ResizeTable" -> ResizeTable(t) /\ SeesTable(e)
      [] e.event = "HoldHome"    -> HoldHome(t) /\ e.h = l.i /\ Word(e) = Ctl(l, l.i) /\ Same
      [] e.event = "Copy"        ->
            /\ Copy(t) /\ e.cap = l.want /\ e.ok = (pc'[t] = "z_publish")
            /\ pc'[t] \in {"z_publish", "z_shk", "z_copy"}
            /\ IF e.ok THEN Layout(e, mem', loc'[t].nt) ELSE Same
      [] e.event = "CopyPanic"   -> Copy(t) /\ pc'[t] = "z_give" /\ Same
      [] e.event = "Publish"     -> Publish(t) /\ BindTab(l.nt, e.tab)
      [] e.event = "TableRetire" -> TableRetire(t) /\ e.tab = at.tb[l.t] /\ Same
      [] e.event = "FailedShrink" -> FailedShrink(t) /\ e.shk = mem'.shk[l.t] /\ Same
      [] e.event = "GiveHome"    -> GiveHome(t) /\ e.h = l.i /\ Word(e) = Ctl(l, l.i) /\ Same
      [] e.event = "Unlatch"     -> Unlatch(t) /\ Same
      [] e.event = "ClearSlot"   ->
            ClearSlot(t) /\ e.slot = l.i /\ Names(Slot(mem, l.t, l.i), e.node) /\ Same
      [] e.event = "ClearBits"   -> ClearBits(t) /\ e.h = l.i /\ Word(e) = Ctl(l, l.i) /\ Same
      [] e.event = "ClearCount"  -> ClearCount(t) /\ e.shk = mem'.shk[l.t] /\ Same

Calls  == {"Call", "Return", "Panicked"}
Reads  == {"LookTable", "LookCtl", "LookSlot", "LookHit", "LookAgain", "IterTable", "IterSlot"}
Moves1 == {"MoveLoad", "MoveSame", "MoveLink", "MoveStamp", "MoveFree"}
Tables == {"ResizeLatch", "ClearLatch", "ResizeTable", "HoldHome", "Copy", "CopyPanic", "Publish",
           "TableRetire", "FailedShrink", "GiveHome", "Unlatch", "ClearSlot", "ClearBits", "ClearCount"}
Match(t) ==
    LET e == Ev(t) l == loc[t] IN
    CASE e.event \in Calls  -> MatchCall(t, e, l)
      [] e.event \in Reads  -> MatchRead(t, e, l)
      [] e.event \in Moves1 -> MatchMove(t, e, l)
      [] e.event \in Tables -> MatchTable(t, e, l)
      [] OTHER              -> MatchWrite(t, e, l)

\* The one step of the model with no operation behind it: a displacement's look for a free slot is
\* past its reach. A thread there takes it before anything else happens, which loses no
\* behaviour: it touches nothing another thread sees.
IsLocal(t) ==
    pc[t] = "d_probe" /\ LET l == loc[t] IN l.h + l.i >= Min2(mem.cap[l.t] + N, l.h + MaxProbe)

TraceInit ==
    /\ InitWith(Data.cap, <<>>)
    /\ cur = [t \in Procs |-> 1]
    /\ at = [nd |-> [n \in NodeIds |-> 0], tb |-> [t \in TabIds |-> 0]]
    /\ TLCSet(1, 0)

TraceNext ==
    IF \E t \in Procs : IsLocal(t)
    THEN Probe(CHOOSE t \in Procs : IsLocal(t)) /\ UNCHANGED <<cur, at>>
    ELSE \E t \in Procs :
            /\ Viable(t)
            /\ Match(t)
            /\ cur' = [cur EXCEPT ![t] = @ + 1]

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

Total    == FoldSet(LAMBDA t, n : n + Len(Log[t]), 0, Procs)
Progress == FoldSet(LAMBDA t, n : n + cur[t] - 1, 0, Procs)

\* The number of events to match: all of them, or fewer (GOAL) to find where a trace that does not
\* match stops.
Goal == IF "GOAL" \in DOMAIN IOEnv THEN atoi(IOEnv.GOAL) ELSE Total

\* What each thread with an event left is at.
Where == [t \in {u \in Procs : Pending(u)} |-> <<cur[t], pc[t], Ev(t).event>>]

\* When the goal is reached TLC prints it and stops: with every event matched, the trace is a
\* behaviour of the model. TLC ending without it means no order of the events is one. (Always
\* true: it is listed as an invariant so that TLC evaluates it in every state.)
NotReached ==
    Progress < Goal \/ (PrintT(<<"reached", Progress, "of", Total, Where>>) /\ TLCSet("exit", TRUE))

\* The largest number of events matched so far, printed each time it grows (TLC's register 1, one
\* for each worker: the largest number printed is the largest reached). For a trace that does not
\* match, it says how far the trace can be followed. (Always true, an invariant for the same
\* reason.)
Deepest ==
    Progress <= TLCGet(1) \/ (TLCSet(1, Progress) /\ PrintT(<<"matched", Progress>>))

====
