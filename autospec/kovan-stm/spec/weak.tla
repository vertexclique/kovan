---- MODULE weak ----
(***************************************************************************)
(* The protocol of kovan-stm with the memory orderings the code writes.     *)
(* base.tla takes every atomic operation as sequentially consistent; here a *)
(* load may return an old value unless something the thread has             *)
(* synchronized with forbids it. Line references are to kovan-stm/src/.     *)
(*                                                                          *)
(* The memory is the one of C11 and Rust without load buffering (the RC11   *)
(* model), as an operational model with views. A location keeps every       *)
(* message written to it, in modification order. A thread has a view: for   *)
(* each location, the oldest message it may still read. A release store     *)
(* puts the writer's view on its message, an acquire load of the message    *)
(* adds that view to the reader's. A read-modify-write reads the newest     *)
(* message and passes on the view that message carried (a release           *)
(* sequence).                                                               *)
(*                                                                          *)
(* A store goes to the end of the modification order. That is no loss here: *)
(* the only plain store is the one of 82, by the holder of the lock, whose  *)
(* own compare-exchange is the newest message of the word; everything else  *)
(* that writes is a read-modify-write.                                      *)
(*                                                                          *)
(* Left out: the fences and SeqCst accesses inside kovan (its loads are     *)
(* SeqCst whatever ordering is asked for, kovan/src/atomic.rs:99-102).      *)
(* That makes this model weaker than the code. What base.tla has beyond the *)
(* protocol (nested transactions, destructors, engines, hooks, the end of a *)
(* closure with an error) is not here either.                               *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Threads,
    NVars,          \* as in stm_state.tla
    Prog,           \* [Threads -> Seq(set of [r, w])], as in stm_state.tla
    MaxAttempts,    \* [Threads -> number]: attempts of a thread
    Tell,           \* TRUE: between two transactions a thread may hand its view to another one,
                    \* as a channel or a join outside the STM would
    ClockLate,      \* TRUE: the clock moves after the validation (transaction.rs:321)
    Fence,          \* TRUE: a SeqCst fence between the last lock and the validation
    Relaxed,        \* the operations whose ordering is weakened, by name (Names)
    Fresh

Names ==
    { "begin",          \* 131, Acquire        the clock at the begin
      "load_word",      \* 192, Acquire        the word, first look (var.rs:47)
      "load_ptr",       \* 200, Acquire        the pointer
      "load_again",     \* 203, Acquire        the word again (var.rs:47)
      "lock_load",      \* 278, Acquire        the word, before the lock
      "lock_cas",       \* 290, Acquire        the lock
      "clock_acquire",  \* 323, AcqRel         its acquire half
      "clock_release",  \* 323, AcqRel         its release half
      "validate",       \* 340, Acquire        the word of a read entry
      "swap_acquire",   \* 74, AcqRel          its acquire half
      "swap_release",   \* 74, AcqRel          its release half
      "unlock",         \* 82, Release         the new version
      "abort_unlock" }  \* 91, Release         a lock given back

ASSUME Relaxed \subseteq Names

Vars == 1..NVars

\* The locations: the clock, the word of each variable, its pointer.
Clk == 0
Lk(x) == x
Dt(x) == NVars + x
Locs == 0..(2 * NVars)
\* A view also has an entry for each thread: how many of the nodes it made are known, that
\* is, their initialization (plain writes) happens before what comes next.
Dims == Locs \cup Threads

VARIABLES
    mem,    \* per location, its messages in modification order: [val, view]. A pointer's
            \* value is the node: the attempt that made it, and its number among the nodes
            \* of that thread
    view,   \* per thread, its view: location -> index of the oldest message it may read
    sc,     \* the view of the last SeqCst fence
    at,     \* per thread, its attempt
    over,   \* per thread, transactions finished
    hist,   \* the attempts that ended: [rd |-> variable -> index of the pointer's message,
            \* ok, bf |-> the attempts whose end happens before its begin, end |-> a view]
    odd

vars == <<mem, view, sc, at, over, hist, odd>>

Min(S) == CHOOSE x \in S : \A y \in S : x <= y

Oldest == [l \in Dims |-> IF l \in Threads THEN 0 ELSE 1]
Join(a, b) == [l \in Dims |-> IF a[l] >= b[l] THEN a[l] ELSE b[l]]
Below(a, b) == \A l \in Dims : a[l] <= b[l]
Only(l, i) == [Oldest EXCEPT ![l] = i]
Strong(name) == name \notin Relaxed

\* The view of thread t after it read message i of location l.
AfterRead(t, l, i, acquire) ==
    LET v == [view[t] EXCEPT ![l] = i] IN IF acquire THEN Join(v, mem[l][i].view) ELSE v

\* The messages of l that t may read.
MayRead(t, l) == view[t][l]..Len(mem[l])

\* Whether the initialization of a node happens before what a thread with view v does next.
Known(v, node) == node.by = Fresh \/ v[node.by[1]] >= node.n

\* A read-modify-write of l by t: the new memory and the new view.
Newest(l) == mem[l][Len(mem[l])]
Rmw(t, l, val, acquire, release) ==
    LET n == Len(mem[l]) + 1
        \* a swap of a pointer publishes a node t has just made
        w == IF l > NVars THEN [view[t] EXCEPT ![t] = @ + 1] ELSE view[t]
        v == [Join(w, AfterRead(t, l, n - 1, acquire)) EXCEPT ![l] = n]
        m == Join(Newest(l).view, IF release THEN v ELSE Only(l, n))
    IN /\ mem' = [mem EXCEPT ![l] = Append(@, [val |-> val, view |-> m])]
       /\ view' = [view EXCEPT ![t] = v]

\* A plain store.
Store(t, l, val, release) ==
    LET n == Len(mem[l]) + 1
        v == [view[t] EXCEPT ![l] = n]
    IN /\ mem' = [mem EXCEPT ![l] = Append(@, [val |-> val, view |-> IF release THEN v ELSE Only(l, n)])]
       /\ view' = [view EXCEPT ![t] = v]

Idle == [pc |-> "idle", k |-> 0, rv |-> 0, rs |-> <<>>, ws |-> {}, wv |-> 0, x |-> 0,
         seen |-> 0, ptr |-> 0, held |-> {}, todo |-> {}, bf |-> {}]

Init ==
    /\ mem = [l \in Locs |->
                <<[ val |-> CASE l = Clk -> 0
                              [] l \in Vars -> [lock |-> FALSE, ver |-> 0]
                              [] OTHER -> [by |-> Fresh, n |-> 0],
                    view |-> Oldest ]>>]
    /\ view = [t \in Threads |-> Oldest]
    /\ sc = Oldest
    /\ at = [t \in Threads |-> Idle]
    /\ over = [t \in Threads |-> 0]
    /\ hist = <<>>
    /\ odd = {}

Programs(t) == Prog[t][over[t] + 1]
Go(t, f)    == at' = [at EXCEPT ![t] = f]

\* The attempt ends. The next one is told apart by k.
End(t, f, ok) ==
    /\ Go(t, [Idle EXCEPT !.k = f.k])
    /\ over' = IF ok THEN [over EXCEPT ![t] = @ + 1] ELSE over
    /\ hist' = IF ok \/ DOMAIN f.rs /= {}
               THEN hist @@ (<<t, f.k>> :> [ rd |-> [x \in DOMAIN f.rs |-> f.rs[x].i], ok |-> ok,
                                             bf |-> f.bf, end |-> view'[t] ])
               ELSE hist

\* ---------------------------------------------------------------------------
\* The closure
\* ---------------------------------------------------------------------------

Begin(t) ==
    /\ at[t].pc = "idle" /\ over[t] < Len(Prog[t]) /\ at[t].k < MaxAttempts[t]
    /\ \E i \in MayRead(t, Clk) :
        LET v == AfterRead(t, Clk, i, Strong("begin")) IN
        /\ view' = [view EXCEPT ![t] = v]
        /\ Go(t, [Idle EXCEPT !.pc = "run", !.k = at[t].k + 1, !.rv = mem[Clk][i].val,
                              !.bf = {a \in DOMAIN hist : Below(hist[a].end, v)}])
    /\ UNCHANGED <<mem, sc, over, hist, odd>>

LoadWord(t, x) ==
    LET f == at[t] IN
    /\ f.pc = "run" /\ x \notin DOMAIN f.rs
    /\ \E p \in Programs(t) : DOMAIN f.rs \cup {x} \subseteq p.r
    /\ \E i \in MayRead(t, Lk(x)) :
        LET w == mem[Lk(x)][i].val IN
        /\ view' = [view EXCEPT ![t] = AfterRead(t, Lk(x), i, Strong("load_word"))]
        /\ IF w.lock \/ w.ver > f.rv
           THEN End(t, f, FALSE)
           ELSE Go(t, [f EXCEPT !.pc = "ld_ptr", !.x = x, !.seen = w.ver]) /\ UNCHANGED <<over, hist>>
    /\ UNCHANGED <<mem, sc, odd>>

LoadPtr(t) ==
    LET f == at[t] IN
    /\ f.pc = "ld_ptr"
    /\ \E i \in MayRead(t, Dt(f.x)) :
        /\ view' = [view EXCEPT ![t] = AfterRead(t, Dt(f.x), i, Strong("load_ptr"))]
        /\ Go(t, [f EXCEPT !.pc = "ld_again", !.ptr = i])
    /\ UNCHANGED <<mem, sc, over, hist, odd>>

LoadAgain(t) ==
    LET f == at[t] IN
    /\ f.pc = "ld_again"
    /\ \E i \in MayRead(t, Lk(f.x)) :
        LET w == mem[Lk(f.x)][i].val IN
        /\ view' = [view EXCEPT ![t] = AfterRead(t, Lk(f.x), i, Strong("load_again"))]
        /\ IF w.lock \/ w.ver /= f.seen
           THEN End(t, f, FALSE)
           ELSE /\ Go(t, [f EXCEPT !.pc = "run", !.x = 0, !.seen = 0, !.ptr = 0,
                                   !.rs = @ @@ (f.x :> [ver |-> f.seen, i |-> f.ptr])])
                /\ UNCHANGED <<over, hist>>
        \* The clone (227-230) reads the node.
        /\ odd' = odd \cup (IF ~w.lock /\ w.ver = f.seen /\ ~Known(view'[t], mem[Dt(f.x)][f.ptr].val)
                            THEN {"a node was read before it was known"} ELSE {})
    /\ UNCHANGED <<mem, sc>>

EndOk(t, W) ==
    LET f == at[t] IN
    /\ f.pc = "run"
    /\ \E p \in Programs(t) : p.r = DOMAIN f.rs /\ p.w = W
    /\ UNCHANGED view
    /\ IF W = {} THEN End(t, f, TRUE)
       ELSE /\ Go(t, [f EXCEPT !.pc = "lk_load", !.ws = W, !.x = Min(W),
                               !.todo = DOMAIN f.rs \ W, !.rv = 0])
            /\ UNCHANGED <<over, hist>>
    /\ UNCHANGED <<mem, sc, odd>>

\* ---------------------------------------------------------------------------
\* The commit
\* ---------------------------------------------------------------------------

StartPublish(f) == [f EXCEPT !.pc = "swap", !.x = Min(f.ws)]

\* A failed commit gives back its locks, or ends when it has none.
GiveUp(t, f) ==
    IF f.held = {} THEN End(t, f, FALSE)
    ELSE Go(t, [f EXCEPT !.pc = "undo", !.x = 0, !.seen = 0, !.todo = {}]) /\ UNCHANGED <<over, hist>>

LockLoad(t) ==
    LET f == at[t] IN
    /\ f.pc = "lk_load"
    /\ \E i \in MayRead(t, Lk(f.x)) :
        LET w == mem[Lk(f.x)][i].val IN
        /\ view' = [view EXCEPT ![t] = AfterRead(t, Lk(f.x), i, Strong("lock_load"))]
        /\ IF w.lock THEN GiveUp(t, f)
           ELSE Go(t, [f EXCEPT !.pc = "lk_cas", !.seen = w.ver]) /\ UNCHANGED <<over, hist>>
    /\ UNCHANGED <<mem, sc, odd>>

\* The order of what follows the last lock.
AfterLocks(f) ==
    CASE Fence -> [f EXCEPT !.pc = "fence", !.x = 0]
      [] ClockLate /\ f.todo /= {} -> [f EXCEPT !.pc = "val", !.x = 0]
      [] OTHER -> [f EXCEPT !.pc = "clk", !.x = 0]

\* 287-307. It wins when the newest message is the unlocked word it expects. Otherwise the
\* value it finds is that of any message the thread may still read (its failure ordering is
\* Relaxed, and compare_exchange_weak may fail for no reason): locked, the commit fails;
\* unlocked, the exchange is tried again with it.
LockCas(t) ==
    LET f == at[t]
        x == f.x
        l == Lk(x)
        g == [f EXCEPT !.held = @ \cup {x}, !.seen = 0]
        rest == {y \in f.ws : y > x}
    IN
    /\ f.pc = "lk_cas"
    /\ \/ /\ Newest(l).val = [lock |-> FALSE, ver |-> f.seen]
          /\ Rmw(t, l, [lock |-> TRUE, ver |-> f.seen], Strong("lock_cas"), FALSE)
          /\ IF x \in DOMAIN f.rs /\ f.seen > f.rs[x].ver
             THEN GiveUp(t, g)
             ELSE /\ Go(t, IF rest = {} THEN AfterLocks(g) ELSE [g EXCEPT !.pc = "lk_load", !.x = Min(rest)])
                  /\ UNCHANGED <<over, hist>>
       \/ \E i \in MayRead(t, l) :
            LET w == mem[l][i].val IN
            /\ w /= [lock |-> FALSE, ver |-> f.seen]
            /\ view' = [view EXCEPT ![t] = AfterRead(t, l, i, FALSE)]
            /\ IF w.lock THEN GiveUp(t, f)
               ELSE Go(t, [f EXCEPT !.seen = w.ver]) /\ UNCHANGED <<over, hist>>
            /\ UNCHANGED mem
    /\ UNCHANGED <<sc, odd>>

\* fence(SeqCst): the fences of all threads are in one order, and each knows what the
\* fences before it knew.
FenceStep(t) ==
    LET f == at[t]
        v == Join(view[t], sc)
    IN
    /\ f.pc = "fence"
    /\ view' = [view EXCEPT ![t] = v]
    /\ sc' = v
    /\ Go(t, [f EXCEPT !.pc = IF ClockLate /\ f.todo /= {} THEN "val" ELSE "clk"])
    /\ UNCHANGED <<mem, over, hist, odd>>

AbortUnlock(t) ==
    LET f == at[t]
        x == Min(f.held)
        g == [f EXCEPT !.held = @ \ {x}]
    IN
    /\ f.pc = "undo"
    /\ Rmw(t, Lk(x), [Newest(Lk(x)).val EXCEPT !.lock = FALSE], FALSE, Strong("abort_unlock"))
    /\ IF g.held = {} THEN End(t, g, FALSE) ELSE Go(t, g) /\ UNCHANGED <<over, hist>>
    /\ UNCHANGED <<sc, odd>>

ClockBump(t) ==
    LET f  == at[t]
        wv == Newest(Clk).val + 1
        g  == [f EXCEPT !.wv = wv]
    IN
    /\ f.pc = "clk"
    /\ Rmw(t, Clk, wv, Strong("clock_acquire"), Strong("clock_release"))
    /\ Go(t, IF ClockLate \/ f.todo = {} THEN StartPublish(g) ELSE [g EXCEPT !.pc = "val"])
    /\ UNCHANGED <<sc, over, hist, odd>>

Validate(t) ==
    LET f == at[t]
        x == Min(f.todo)
        g == [f EXCEPT !.todo = @ \ {x}]
    IN
    /\ f.pc = "val"
    /\ \E i \in MayRead(t, Lk(x)) :
        LET w == mem[Lk(x)][i].val IN
        /\ view' = [view EXCEPT ![t] = AfterRead(t, Lk(x), i, Strong("validate"))]
        /\ IF w.lock \/ w.ver > f.rs[x].ver THEN GiveUp(t, f)
           ELSE /\ Go(t, IF g.todo /= {} THEN g
                         ELSE IF ClockLate THEN [g EXCEPT !.pc = "clk"] ELSE StartPublish(g))
                /\ UNCHANGED <<over, hist>>
    /\ UNCHANGED <<mem, sc, odd>>

Swap(t) ==
    LET f == at[t]
        x == f.x
    IN
    /\ f.pc = "swap"
    /\ Rmw(t, Dt(x), [by |-> <<t, f.k>>, n |-> view[t][t] + 1], Strong("swap_acquire"), Strong("swap_release"))
    /\ Go(t, [f EXCEPT !.pc = "unlock"])
    \* The retire (79) reads and writes the header of the node that came out.
    /\ odd' = odd \cup (IF x \in DOMAIN f.rs /\ f.rs[x].i /= Len(mem[Dt(x)]) THEN {"an update was lost"} ELSE {})
                  \cup (IF ~Known(view'[t], Newest(Dt(x)).val) THEN {"a node was retired before it was known"} ELSE {})
    /\ UNCHANGED <<sc, over, hist>>

Unlock(t) ==
    LET f == at[t]
        g == [f EXCEPT !.held = @ \ {f.x}]
        rest == {y \in f.ws : y > f.x}
    IN
    /\ f.pc = "unlock"
    /\ Store(t, Lk(f.x), [lock |-> FALSE, ver |-> f.wv], Strong("unlock"))
    /\ IF rest = {} THEN End(t, g, TRUE)
       ELSE Go(t, [g EXCEPT !.pc = "swap", !.x = Min(rest)]) /\ UNCHANGED <<over, hist>>
    /\ UNCHANGED <<sc, odd>>

\* Thread t tells thread u, outside the STM, that it is done with a transaction.
TellStep(t, u) ==
    /\ Tell /\ t /= u /\ at[t].pc = "idle" /\ at[u].pc = "idle"
    /\ ~Below(view[t], view[u])
    /\ view' = [view EXCEPT ![u] = Join(@, view[t])]
    /\ UNCHANGED <<mem, sc, at, over, hist, odd>>

Step(t) ==
    \/ Begin(t)
    \/ \E x \in Vars : LoadWord(t, x)
    \/ LoadPtr(t) \/ LoadAgain(t)
    \/ \E W \in SUBSET Vars : EndOk(t, W)
    \/ LockLoad(t) \/ LockCas(t) \/ AbortUnlock(t) \/ FenceStep(t)
    \/ ClockBump(t) \/ Validate(t) \/ Swap(t) \/ Unlock(t)
    \/ \E u \in Threads : TellStep(t, u)

AtRest == \A t \in Threads : at[t].pc = "idle" /\ (over[t] = Len(Prog[t]) \/ at[t].k = MaxAttempts[t])
Next == (\E t \in Threads : Step(t)) \/ (AtRest /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* The graph of dependencies, as in base.tla. The order of the installs is the
\* modification order of the pointer; "before" is happens-before.
\* ---------------------------------------------------------------------------

Running == {t \in Threads : at[t].pc /= "idle"}
IdOf(t) == <<t, at[t].k>>
Reads(a) == IF a \in DOMAIN hist THEN hist[a].rd
            ELSE LET f == at[a[1]] IN [x \in DOMAIN f.rs |-> f.rs[x].i]
Before(a) == IF a \in DOMAIN hist THEN hist[a].bf ELSE at[a[1]].bf
Made(x, i) == mem[Dt(x)][i].val.by

Preds(a, S) ==
    LET rd == Reads(a)
        overwrote(x) ==
            UNION { {Made(x, i - 1)} \cup {b \in S : x \in DOMAIN Reads(b) /\ Reads(b)[x] = i - 1}
                    : i \in {j \in 2..Len(mem[Dt(x)]) : Made(x, j) = a} }
    IN (({Made(x, rd[x]) : x \in DOMAIN rd} \cup Before(a) \cup UNION {overwrote(x) : x \in Vars}) \cap S) \ {a}

RECURSIVE Acyclic(_, _)
Acyclic(S, P) ==
    IF S = {} THEN TRUE
    ELSE LET free == {a \in S : P[a] \cap S = {}}
         IN free /= {} /\ Acyclic(S \ free, P)

InOrder(S) == Acyclic(S, [a \in S |-> Preds(a, S)])

Committed == {a \in DOMAIN hist : hist[a].ok} \cup {IdOf(t) : t \in {u \in Running : at[u].pc \in {"swap", "unlock"}}}
Attempts  == DOMAIN hist \cup Committed \cup {IdOf(t) : t \in {u \in Running : DOMAIN at[u].rs /= {}}}

NoLostUpdate == "an update was lost" \notin odd
NodesKnown   == odd \subseteq {"an update was lost"}
Serializable == InOrder(Committed)
Opaque       == InOrder(Attempts)

\* ---------------------------------------------------------------------------
\* The programs
\* ---------------------------------------------------------------------------

CONSTANT First
Does(r, w)  == {[r |-> r, w |-> w]}
Whatever    == [r : SUBSET Vars, w : SUBSET Vars]
Roles(a, b) == [t \in Threads |-> IF t = First THEN a ELSE b]

Any1       == [t \in Threads |-> <<Whatever>>]
Any2       == [t \in Threads |-> <<Whatever, Whatever>>]
Any12      == Roles(<<Whatever>>, <<Whatever, Whatever>>)
Skew       == Roles(<<Does({1, 2}, {1})>>, <<Does({1, 2}, {2})>>)
StoreRead  == Roles(<<Does({}, {1, 2})>>, <<Does({1, 2}, {})>>)
StoreRead2 == Roles(<<Does({}, {1, 2}), Does({}, {1, 2})>>, <<Does({1, 2}, {})>>)

\* The threads numbered 1 to 4, whatever they are called. Two store a variable each, two read
\* both: the readers have to agree on the order of the stores.
Place4(t) == (CHOOSE f \in [Threads -> 1..4] : \A a, b \in Threads : a /= b => f[a] /= f[b])[t]
Observers == [t \in Threads |-> IF Place4(t) <= 2 THEN <<Does({}, {Place4(t)})>> ELSE <<Does({1, 2}, {})>>]

Each1  == [t \in Threads |-> 1]
Each2  == [t \in Threads |-> 2]
OneTwo == Roles(1, 2)
TwoOne == Roles(2, 1)

Symm == Permutations(Threads)

====
