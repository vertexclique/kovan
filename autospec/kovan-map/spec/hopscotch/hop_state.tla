---- MODULE hop_state ----
(***************************************************************************)
(* kovan-map's HopscotchMap: the shared memory, what a call keeps for      *)
(* itself, and what the checks keep beside both. See base.tla for the map  *)
(* of the modules and for what is not modeled.                             *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Procs,        \* the threads
    Keys,
    HashOf(_),    \* a key's hash; its home in a table of c buckets is HashOf(k) % c
    N,            \* NEIGHBORHOOD_SIZE: the slots of a home are home .. home + N - 1
    MaxProbe,     \* MAX_PROBE_DISTANCE: how far an insert looks for a free slot to move closer
    MaxNode,      \* entries the allocator has
    MaxTab,       \* tables the run may allocate (a resize past the last one is not started)
    MinCap,       \* MIN_CAPACITY
    ShrinkDiv,    \* a table shrinks when less than 1/ShrinkDiv full; 4 in the code
    NONE,         \* no value: the key is absent
    Reuse,        \* TRUE: the allocator hands out a reclaimed entry before a fresh one
    EpochMoves,   \* TRUE: any retire may advance kovan's epoch
    ClonePanics,  \* TRUE: a V::clone may panic where that leaves something to undo
    KeepAnswer,   \* TRUE: a call's answer stays visible after it (trace validation)
    Seeded,       \* the defects planted in the model, for the checks of the checks
    Fixed         \* the suggested fixes switched on ({}: the code as it is)

VARIABLES
    mem,   \* the shared memory
    pc,    \* for each thread, the step it takes next
    loc,   \* for each thread, the locals of its call
    gh     \* ghosts: the abstract map and what the invariants need
vars == <<mem, pc, loc, gh>>

NodeIds == 1..MaxNode
TabIds  == 1..MaxTab
Lowest(S) == CHOOSE n \in S : \A x \in S : n <= x
Max2(a, b) == IF a > b THEN a ELSE b
Min2(a, b) == IF a < b THEN a ELSE b

\* ---------------------------------------------------------------------------
\* Memory
\*   ctl  table -> home -> its control word (table.rs:19-42): the hop bits (the offsets of the
\*        slots that hold an entry of this home), the writer guard, the move stamp
\*   slt  table -> slot -> its word (table.rs:135-151): 0 free, RSV reserved by a compute, or the
\*        entry
\*   nd   entry -> [k, v, t]: key, value, table
\*   st   entry -> "free" (the allocator has it), "priv" (made, not linked), "link", "unl"
\*        (unlinked, its retire still to come), "ret" (retired)
\*   cap  table -> homes (0: not allocated)      shk  table -> `shrink_at`
\*   tst  table -> "none", "priv", "live", "old" (replaced), "ret"
\*   cnt  the map's count      cur  the current table      latch  `resizing`
\* ---------------------------------------------------------------------------
RSV == -1
NoCtl == [hop |-> {}, g |-> FALSE, s |-> 0]
NoNode == [k |-> 0, v |-> NONE, t |-> 0]
Slots(m, t) == 0..(m.cap[t] + N - 1)
Home(m, t, k) == HashOf(k) % m.cap[t]                      \* table.rs:466-468
Offsets == 0..(N - 1)

Overfull(c, cap) == 4 * c > 3 * cap                         \* hopscotch.rs:52-54
ShrinkAt(cap) == IF cap > MinCap THEN (cap + ShrinkDiv - 1) \div ShrinkDiv ELSE 0  \* hopscotch.rs:62-69

\* ---------------------------------------------------------------------------
\* The locals of a call
\* ---------------------------------------------------------------------------
NoOp == [o |-> "none", k |-> 0, v |-> NONE]
Blank == [op |-> NoOp,        \* the call: operation, key, the value it writes
          t |-> 0,            \* the table loaded in this attempt
          h |-> 0,            \* the key's home there
          cw |-> NoCtl,       \* the control word a lookup or a compare-exchange goes by
          rest |-> {},        \* a lookup's offsets still to scan
          hw |-> NoCtl,       \* HomeGuard: the home's control word as its holder writes it next
          e |-> 0,            \* the key's entry, found under the home guard
          i |-> 0,            \* an index: offset in `place`, slot in a walk or a clear, home
          new |-> 0,          \* the entry this call made and has not linked (Pending::Built)
          gap |-> FALSE,      \* that entry was made while the thread's birth epoch was ahead
          free |-> 0,         \* displacement: the free slot being moved towards the home
          from |-> 0,         \* displacement: the slot whose entry may move there
          cont |-> FALSE,     \* displacement: a step of this move lost a race
          mw |-> 0,           \* displacement: the entry read in `from`
          ow |-> NoCtl,       \* displacement: the owner's HomeGuard word
          want |-> 0,         \* the capacity this call asks a resize for (0: none)
          fcap |-> 0,         \* the capacity that request was computed from
          back |-> FALSE,     \* the call goes on after the resize it asks for (NeedResize)
          then |-> "",        \* where the call goes on after a guard's release
          nt |-> 0,           \* resizer: the new table
          met |-> {},         \* walk: the keys met
          out |-> <<>>,       \* walk: for each key, how often it was yielded (2: twice or more)
          ans |-> NONE]       \* the answer

\* The entries a call's locals name.
Refs(l) == {l.e, l.new, l.mw} \ {0}

\* ---------------------------------------------------------------------------
\* Ghosts (as in ../chained/chained_state.tla)
\*   abs    key -> its value, changed by the step that carries a write out
\*   saw    thread -> key -> the values the key held since the thread's call began
\*   bad    thread -> what it loaded under its guard and its guard does not protect: an entry
\*          retired before the load; 0 stands for the table
\*   ahead  thread -> its birth epoch is ahead of the era its slot publishes
\*   did    thread -> its call has made its write
\*   err    the contracts broken so far
\* ---------------------------------------------------------------------------
Lin(g, ok) == IF ok THEN g ELSE [g EXCEPT !.err = @ \cup {"lin"}]

\* The write of p: the key's value becomes v; p says it was `old`. A call writes once.
SetAbs(g, p, k, old, v) ==
    LET g2 == [g EXCEPT !.abs[k] = v,
                        !.did[p] = TRUE,
                        !.saw = [q \in Procs |->
                                   IF k \in DOMAIN g.saw[q]
                                   THEN [g.saw[q] EXCEPT ![k] = g.saw[q][k] \cup {v}]
                                   ELSE g.saw[q]]]
    IN Lin(g2, g.abs[k] = old /\ ~g.did[p])

\* A clear takes the keys of `ks` away.
DropKeys(g, ks) ==
    [g EXCEPT !.abs = [k \in Keys |-> IF k \in ks THEN NONE ELSE g.abs[k]],
              !.saw = [q \in Procs |-> [k \in DOMAIN g.saw[q] |->
                          g.saw[q][k] \cup (IF k \in ks THEN {NONE} ELSE {})]]]

\* ---------------------------------------------------------------------------
\* kovan, by its contract (kovan/src/atomic.rs, Atomic::load): a guard keeps an entry from
\* being freed when the entry was not retired at a load made under the guard that named it.
\* ---------------------------------------------------------------------------
Covered(q) == Refs(loc[q]) \ gh.bad[q]

\* p loads, under its guard, a word that names w (0, RSV: no entry).
Loaded(p, w) ==
    [gh EXCEPT !.ahead[p] = FALSE,
               !.bad[p] = IF w > 0 /\ mem.st[w] \notin {"link", "unl"} /\ w \notin Covered(p)
                          THEN gh.bad[p] \cup {w} ELSE gh.bad[p] \ {w}]

\* p loads a slot's word and reads no entry through it (`looks_free`, table.rs:509-513).
Glanced(p) == [gh EXCEPT !.ahead[p] = FALSE]

\* p loads the current table.
TabLoaded(p) ==
    [gh EXCEPT !.ahead[p] = FALSE,
               !.bad[p] = IF mem.tst[mem.cur] = "ret" THEN gh.bad[p] \cup {0}
                          ELSE gh.bad[p] \ {0}]

\* p drops its guard (and may pin again: a pin publishes the current epoch).
Unpinned(g, p) == [g EXCEPT !.bad[p] = {}, !.ahead[p] = FALSE]

\* p retires n: `retire_node`, whose contract is that n is unlinked and retired once. The retire
\* may advance the epoch, which puts p's next birth epoch ahead of the era its slot publishes
\* (kovan/src/guard.rs:1267-1276) until p loads or pins again.
Moves == IF EpochMoves THEN BOOLEAN ELSE {FALSE}
RetireMem(m, n) == [m EXCEPT !.st[n] = "ret"]
\* n leaves its slot. (One that is retired already stays so: its second retire is to be seen.)
UnlinkMem(m, n) == [m EXCEPT !.st[n] = IF @ = "link" THEN "unl" ELSE @]
RetireGhost(g, p, m, n, moved) ==
    [g EXCEPT !.ahead[p] = @ \/ moved,
              !.err = IF m.st[n] \in {"ret", "free"} THEN @ \cup {"twice"} ELSE @]

\* ---------------------------------------------------------------------------
\* The allocator
\* ---------------------------------------------------------------------------
\* A retired entry no guard protects may be handed out again, and so may an entry of a retired
\* table nobody is in (the table's destructor frees the entries of its slots, table.rs:720-740).
Reclaimed(m, n) ==
    \/ m.st[n] = "ret" /\ \A q \in Procs : n \notin Covered(q)
    \/ /\ m.st[n] = "link" /\ m.nd[n].t /= 0 /\ m.tst[m.nd[n].t] = "ret"
       /\ \A q \in Procs : loc[q].t /= m.nd[n].t /\ n \notin Covered(q)

PickNode(m) ==
    LET free == {n \in NodeIds : m.st[n] = "free"}
        back == IF Reuse THEN {n \in NodeIds : Reclaimed(m, n)} ELSE {}
    IN IF back /= {} THEN Lowest(back) ELSE IF free /= {} THEN Lowest(free) ELSE 0

PickTab(m) ==
    LET free == {t \in TabIds : m.tst[t] = "none"}
    IN IF free /= {} THEN Lowest(free) ELSE 0

MakeNode(m, n, k, v, t) == [m EXCEPT !.st[n] = "priv", !.nd[n] = [k |-> k, v |-> v, t |-> t]]
DropNodes(m, ns) == [m EXCEPT !.st = [n \in NodeIds |-> IF n \in ns THEN "free" ELSE @[n]],
                              !.nd = [n \in NodeIds |-> IF n \in ns THEN NoNode ELSE @[n]]]

\* ---------------------------------------------------------------------------
\* Steps
\* ---------------------------------------------------------------------------
At(p, l) == pc[p] = l
L(p) == loc[p]

\* What one step of p leaves: memory, its locals, its next step, the ghosts.
To(p, m, l, lab, g) ==
    /\ mem' = m
    /\ loc' = [loc EXCEPT ![p] = l]
    /\ pc'  = [pc EXCEPT ![p] = lab]
    /\ gh'  = g

\* The call returns `a`. The entry it made and never linked is dropped with it.
Finish(p, m, l, g, a) ==
    To(p, IF l.new /= 0 THEN DropNodes(m, {l.new}) ELSE m,
       [Blank EXCEPT !.ans = IF KeepAnswer THEN a ELSE NONE], "idle",
       [Unpinned(g, p) EXCEPT !.saw[p] = <<>>, !.did[p] = FALSE])

\* The call returns `a` and changed nothing: the key held `seen` at a moment of the call.
Answer(p, m, l, g, seen, a) ==
    Finish(p, m, l, Lin(g, seen \in g.saw[p][l.op.k] /\ ~g.did[p]), a)

\* The attempt failed: the guard is dropped, the entry it made is kept, and the call waits for a
\* resize in flight, if any, and starts again.
Again(p, m, l, g) ==
    To(p, m, [Blank EXCEPT !.op = l.op, !.new = l.new], "w_wait", Unpinned(g, p))

\* A resize is asked for with both guards dropped (hopscotch.rs:375-378, 383-388).
AskResize(p, m, l, g) ==
    To(p, m, [Blank EXCEPT !.op = l.op, !.want = l.want, !.fcap = l.fcap, !.ans = l.ans,
                           !.back = l.back, !.new = l.new], "z_latch", Unpinned(g, p))

\* The end of a write: the resize it asks for, or the return.
WriteDone(p, m, l, g) ==
    IF l.want /= 0 THEN AskResize(p, m, l, g) ELSE Finish(p, m, l, g, l.ans)

\* The run needs more entries than the model has: a bound of the model, reported as such.
OutOfNodes(p, m, l, g) == To(p, m, l, "stuck", [g EXCEPT !.err = @ \cup {"nodes"}])

====
