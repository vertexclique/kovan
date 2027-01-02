---- MODULE Trace ----
(***************************************************************************)
(* Trace validation of base.tla against the instrumented code              *)
(* (../../harness): is a recorded run of HashMap a behaviour of the model? *)
(*                                                                         *)
(* The map is lock-free, so a run is not one sequence of events. Each      *)
(* thread recorded its own events in order, each with the interval in      *)
(* which its one operation ran (one clock for all threads) and with what   *)
(* the operation itself observed. TLC searches the orders of the threads'  *)
(* events that the intervals allow (Viable) for one in which every event   *)
(* is a step of the model that observes what the code observed.            *)
(*                                                                         *)
(* A node and a table of the model are bound to an address of the run by   *)
(* the event that first shows them; from there on every word the code read *)
(* has to name the address its model word is bound to. An address may name *)
(* a second node only when the model says that the first could be freed    *)
(* (Fresh): retired, with no guard left that loaded it before.             *)
(***************************************************************************)
EXTENDS base, Json, IOUtils, FiniteSetsExt

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "../../traces/chained/conditional-1.json"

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
    at,    \* [nd: node -> its address, tb: table -> its address], 0: not seen yet
    due    \* per thread, what the last bucket its walk went through still has to yield
traceVars == <<vars, cur, at, due>>

Pending(t) == cur[t] <= Len(Log[t])
Ev(t)      == Log[t][cur[t]]

\* A thread's next event may be the next step unless another thread has an event left that ended
\* before this one started.
Viable(t) ==
    /\ Pending(t)
    /\ \A u \in Procs \ {t} : Pending(u) => Ev(u).end >= Ev(t).start

\* ---------------------------------------------------------------------------
\* What an event says of words, nodes and tables
\* ---------------------------------------------------------------------------
Same == UNCHANGED <<at, due>>
Sees(w, e) == e.fl = w[2] /\ e.to = (IF w[1] = 0 THEN 0 ELSE at.nd[w[1]])
\* A compare-exchange of the link from `want`: the word it found, and whether it took it.
Cas(e, link, want) == Sees(Get(mem, link), e) /\ e.ok = (Get(mem, link) = want)

\* The allocator gives an address out again only when what had it was freed.
Fresh(n, a) ==
    \A x \in NodeIds \ {n} : at.nd[x] = a => (mem.st[x] = "free" \/ Reclaimed(mem, x))
BindNode(n, a) == /\ a > 0 /\ Fresh(n, a)
                  /\ at' = [at EXCEPT !.nd[n] = a] /\ UNCHANGED due
\* The node a failed compare-exchange would have linked is still its thread's own: no node in use
\* has its address.
OwnNode(n, a) == a > 0 /\ Fresh(n, a) /\ Same
BindTab(t, a) ==
    /\ \A x \in TabIds \ {t} : at.tb[x] = a =>
          (mem.tst[x] = "ret" /\ \A q \in Procs : loc[q].t /= x)
    /\ at' = [at EXCEPT !.tb[t] = a] /\ UNCHANGED due
\* The current table, read: its address is known, or shows here first (the map's first table).
SeesTable(e) == IF at.tb[mem.cur] = 0 THEN BindTab(mem.cur, e.tab) ELSE at.tb[mem.cur] = e.tab /\ Same

\* The call an event starts; contains_key is get, which answers whether.
Call(e) == [o |-> IF e.o = "contains" THEN "get" ELSE e.o, k |-> e.k, v |-> e.v]

\* ---------------------------------------------------------------------------
\* The step of the model an event records, and what the code observed in it. A check that follows
\* the step reads the state it leaves (primed), any other the state before it.
\* ---------------------------------------------------------------------------
MatchCall(t, e, l) ==
    CASE e.event = "Call"     -> Start(t, Call(e)) /\ Same
      [] e.event = "Return"   ->
            /\ At(t, "idle") /\ due[t] = <<>> /\ UNCHANGED vars /\ Same
            /\ IF e.o = "contains" THEN e.ans = (IF l.ans = NONE THEN 0 ELSE 1) ELSE e.ans = l.ans
      [] e.event = "Panicked" -> At(t, "idle") /\ UNCHANGED vars /\ Same

\* Reads (chained_read.tla). A pass over a bucket that is complete owes its entries, in order: the
\* iterator yields them before it goes on.
Owes(t, l, got) ==
    /\ due[t] = <<>> /\ UNCHANGED at
    /\ due' = [due EXCEPT ![t] = IF pc'[t] = "idle" \/ loc'[t].b /= l.b THEN got ELSE <<>>]
MatchRead(t, e, l) ==
    CASE e.event = "LookTable" -> LookTable(t) /\ SeesTable(e)
      [] e.event = "LookHead"  -> LookHead(t) /\ Sees(Get(mem, l.prev), e) /\ Same
      [] e.event = "LookNext"  ->
            LookNext(t) /\ e.node = at.nd[l.cur] /\ Sees(mem.nxt[l.cur], e) /\ Same
      [] e.event = "Check"     ->
            /\ Sees(Get(mem, l.prev), e)
            /\ \/ LookCheck(t) /\ Same
               \/ IterCheck(t) /\ Owes(t, l, l.got)
      [] e.event = "IterTable" -> IterTable(t) /\ SeesTable(e)
      [] e.event = "IterHead"  -> IterHead(t) /\ Sees(Get(mem, l.prev), e) /\ Owes(t, l, l.got)
      [] e.event = "IterNext"  ->
            /\ IterNext(t) /\ e.node = at.nd[l.cur] /\ Sees(mem.nxt[l.cur], e)
            /\ LET entry == <<mem.nd[l.cur].k, mem.nd[l.cur].v>> IN
               Owes(t, l, IF IsMarked(mem.nxt[l.cur]) THEN l.got ELSE Append(l.got, entry))

\* The writers' walk and the writes (chained_write.tla).
MatchWrite(t, e, l) ==
    CASE e.event = "WaitForResize" -> WaitForResize(t) /\ Same
      [] e.event = "FindTable"   -> FindTable(t) /\ SeesTable(e)
      [] e.event = "FindHead"    -> FindHead(t) /\ Sees(Get(mem, l.prev), e) /\ Same
      [] e.event = "FindNext"    ->
            FindNext(t) /\ e.node = at.nd[l.cur] /\ Sees(mem.nxt[l.cur], e) /\ Same
      [] e.event = "FindSnip"    -> FindSnip(t) /\ Cas(e, l.prev, W(l.cur, 0)) /\ Same
      [] e.event = "FindRetire"  -> FindRetire(t) /\ e.node = at.nd[l.cur] /\ Same
      [] e.event = "Link"        ->
            /\ Link(t) /\ Cas(e, l.prev, NullW)
            /\ IF e.ok THEN BindNode(l.new, e.node) ELSE OwnNode(l.new, e.node)
      [] e.event = "ReadOwn"     ->
            ReadOwn(t) /\ pc'[t] = "count_in" /\ e.val = mem.nd[l.new].v /\ Same
      [] e.event = "CountIn"     -> CountIn(t) /\ e.count = mem.cnt[l.t] + 1 /\ Same
      [] e.event = "MarkReplace" ->
            /\ MarkReplace(t) /\ Cas(e, NextOf(l.cur), W(l.nxt, 0))
            /\ IF e.ok THEN BindNode(l.new, e.node) ELSE OwnNode(l.new, e.node)
      [] e.event = "MarkRemove"  -> MarkRemove(t) /\ Cas(e, NextOf(l.cur), W(l.nxt, 0)) /\ Same
      [] e.event = "CountOut"    -> CountOut(t) /\ e.count = mem.cnt[l.t] - 1 /\ Same
      [] e.event = "Unlink"      -> Unlink(t) /\ Cas(e, l.prev, W(l.cur, 0)) /\ Same
      [] e.event = "UnlinkRetire" -> UnlinkRetire(t) /\ e.node = at.nd[l.cur] /\ Same
      [] e.event = "HoldTake"    -> HoldTake(t) /\ Cas(e, HoldLink(l), W(l.nxt, 0)) /\ Same
      [] e.event = "HeldRefuse"  -> HeldRefuse(t) /\ Sees(Get(mem', HoldLink(l)), e) /\ Same
      \* One store ends a hold that writes: the node marked keeps its successor (HeldRemove), or
      \* the word names a node made for it.
      [] e.event = "HeldWrite"   ->
            \/ HeldRemove(t) /\ Sees(Get(mem', HoldLink(l)), e) /\ Same
            \/ /\ HeldReplace(t) \/ HeldLink(t)
               /\ LET w == Get(mem', HoldLink(l)) IN w[2] = e.fl /\ BindNode(w[1], e.to)

\* Resize, its undo, clear (chained_table.tla).
MatchTable(t, e, l) ==
    CASE e.event = "ResizeLatch" -> ResizeLatch(t) /\ e.ok = ~mem.latch /\ Same
      [] e.event = "ClearLatch"  -> ClearLatch(t) /\ Same
      [] e.event = "ResizeTable" -> ResizeTable(t) /\ SeesTable(e)
      [] e.event = "FreezeLoad"  -> FreezeLoad(t) /\ Sees(Get(mem, l.prev), e) /\ Same
      [] e.event = "FreezeCas"   -> FreezeCas(t) /\ Cas(e, l.prev, l.w) /\ Same
      [] e.event = "Publish"     ->
            Publish(t) /\ e.count = mem'.cnt[l.nt] /\ BindTab(l.nt, e.tab)
      [] e.event = "TableRetire" -> TableRetire(t) /\ e.tab = at.tb[l.t] /\ Same
      [] e.event = "Unlatch"     -> Unlatch(t) /\ Same
      [] e.event = "Thaw"        -> UndoStep(t) /\ Sees(Get(mem, l.prev), e) /\ Same

Calls  == {"Call", "Return", "Panicked"}
Reads  == {"LookTable", "LookHead", "LookNext", "Check", "IterTable", "IterHead", "IterNext"}
Tables == {"ResizeLatch", "ClearLatch", "ResizeTable", "FreezeLoad", "FreezeCas", "Publish",
           "TableRetire", "Unlatch", "Thaw"}
Match(t) ==
    LET e == Ev(t) l == loc[t] IN
    CASE e.event \in Calls  -> MatchCall(t, e, l)
      [] e.event \in Reads  -> MatchRead(t, e, l)
      [] e.event \in Tables -> MatchTable(t, e, l)
      [] OTHER              -> MatchWrite(t, e, l)

\* Two events are no step of the model. `Copy` says at which address, with which key and value, the
\* resizer put the copy that the model made as it froze the node's next (Copied): the front of its
\* new bucket. `Yield` is an entry the iterator hands out. Neither touches anything another
\* thread sees, so a thread there takes it before anything else happens, which loses no behaviour.
IsLocal(t) == Pending(t) /\ Ev(t).event \in {"Copy", "Yield"}
Local(t) ==
    LET e == Ev(t) l == loc[t] IN
    /\ UNCHANGED vars
    /\ IF e.event = "Copy"
       THEN /\ l.nt /= 0
            /\ LET n == Get(mem, BucketLink(mem, l.nt, e.k))[1] IN
               n /= 0 /\ mem.nd[n].k = e.k /\ mem.nd[n].v = e.val /\ BindNode(n, e.node)
       ELSE /\ due[t] /= <<>> /\ Head(due[t]) = <<e.k, e.val>>
            /\ due' = [due EXCEPT ![t] = Tail(@)] /\ UNCHANGED at

TraceInit ==
    /\ InitWith(Data.cap, <<>>)
    /\ cur = [t \in Procs |-> 1]
    /\ at = [nd |-> [n \in NodeIds |-> 0], tb |-> [t \in TabIds |-> 0]]
    /\ due = [t \in Procs |-> <<>>]
    /\ TLCSet(1, 0)

TraceNext ==
    IF \E t \in Procs : IsLocal(t)
    THEN LET t == CHOOSE t \in Procs : IsLocal(t) IN Local(t) /\ cur' = [cur EXCEPT ![t] = @ + 1]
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
