---- MODULE chained_state ----
(***************************************************************************)
(* kovan-map's chained HashMap: the shared memory, what a call keeps for   *)
(* itself, and what the checks keep beside both. See base.tla for the      *)
(* map of the modules and for what is not modeled.                         *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Procs,        \* the threads
    Keys,
    HashOf(_),    \* a key's hash; its bucket in a table of c buckets is HashOf(k) % c
    MaxNode,      \* nodes the allocator has
    MaxTab,       \* tables the run may allocate (a resize past the last one is not started)
    MinCap,       \* MIN_CAPACITY, and the capacity the map was made with (its floor)
    NONE,         \* no value: the key is absent
    Reuse,        \* TRUE: the allocator hands out a reclaimed node before a fresh one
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

\* ---------------------------------------------------------------------------
\* Link words (hashmap/node.rs): <<node, flags>>, node 0 for null
\* ---------------------------------------------------------------------------
MARK == 1      \* node.rs:50, the node whose next this is, is deleted
FROZEN == 2    \* node.rs:52, a resize or a clear took the link
HELD == 4      \* node.rs:54, a conditional write holds the link
W(n, f) == <<n, f>>
NullW == W(0, 0)
IsMarked(w) == w[2] % 2 = 1
IsFrozen(w) == (w[2] \div 2) % 2 = 1
IsHeld(w)   == w[2] >= 4

\* A link: bucket b of table t is <<t, b>>, the next of node n is <<0, n>>.
NextOf(n) == <<0, n>>
NoLink == <<0, 0>>
Get(m, l) == IF l[1] = 0 THEN m.nxt[l[2]] ELSE m.bkt[l[1]][l[2]]
Put(m, l, w) == IF l[1] = 0 THEN [m EXCEPT !.nxt[l[2]] = w]
                            ELSE [m EXCEPT !.bkt[l[1]][l[2]] = w]
BucketLink(m, t, k) == <<t, HashOf(k) % m.cap[t]>>    \* table.rs:251-253

\* ---------------------------------------------------------------------------
\* Memory
\*   nxt  node -> its next word          nd   node -> [k, v, t]: key, value, table
\*   st   node -> "free" (the allocator has it), "priv" (made, not linked), "link",
\*                "unl" (unlinked, its retire still to come), "ret" (retired)
\*   bkt  table -> bucket -> word        cap  table -> buckets (0: not allocated)
\*   cnt  table -> its entry count       tst  table -> "none", "priv", "live", "old", "ret"
\*   cur  the current table              latch  `resizing`
\* ---------------------------------------------------------------------------
NoNode == [k |-> 0, v |-> NONE, t |-> 0]

\* hashmap.rs:467 and conditional.rs:336: the load factor's two bounds.
Overfull(c, cap)  == 4 * Max2(c, 0) > 3 * cap
Underfull(c, cap) == 4 * Max2(c, 0) < cap /\ cap > MinCap

\* ---------------------------------------------------------------------------
\* The locals of a call
\* ---------------------------------------------------------------------------
NoOp == [o |-> "none", k |-> 0, v |-> NONE]
Blank == [op |-> NoOp,       \* the call: operation, key, the value it writes
          t |-> 0,           \* the table loaded in this attempt
          prev |-> NoLink,   \* the link the walk came through
          cur |-> 0,         \* the node the walk stands on; the node a write is about
          nxt |-> 0,         \* its successor, as the walk loaded it
          run |-> 0,         \* the first deleted node of the run a reader is in
          new |-> 0,         \* the node this call made and has not linked (Pending::Built)
          gap |-> FALSE,     \* that node was made while the thread's birth epoch was ahead
          clean |-> FALSE,   \* the walk is the cleanup after a failed unlink
          kn |-> 0,          \* the node whose key the cleanup compares with (0: the caller's)
          want |-> 0,        \* the capacity this call asks a resize for (0: none)
          from |-> 0,        \* the capacity that request was computed from
          nt |-> 0,          \* resizer: the new table
          b |-> 0,           \* resizer, iterator: the bucket
          w |-> NullW,       \* resizer: the word it read and will freeze
          n |-> 0,           \* resizer: nodes copied
          got |-> <<>>,      \* iterator: what the pass over this bucket collected
          out |-> <<>>,      \* iterator: for each key, how often it was yielded (2: twice or more)
          ans |-> NONE]      \* the answer

\* The nodes a call's locals name.
Refs(l) == ({l.cur, l.nxt, l.run, l.new, l.kn, l.w[1]}
            \cup (IF l.prev[1] = 0 THEN {l.prev[2]} ELSE {})) \ {0}

\* ---------------------------------------------------------------------------
\* Ghosts
\*   abs    key -> its value, changed by the step that carries a write out
\*   saw    thread -> key -> the values the key held since the thread's call began
\*   bad    thread -> what it loaded under its guard and its guard does not protect: a node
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

\* Every key is absent from this step on.
ClearAbs(g, p) ==
    [g EXCEPT !.abs = [k \in Keys |-> NONE],
              !.did[p] = TRUE,
              !.saw = [q \in Procs |-> [k \in DOMAIN g.saw[q] |-> g.saw[q][k] \cup {NONE}]]]

\* ---------------------------------------------------------------------------
\* kovan, by its contract (kovan/src/atomic.rs, Atomic::load): a guard keeps a node from being
\* freed when the node was not retired at a load made under the guard that named it.
\* A node a thread loaded, left behind, and loads again after its retirement is taken as
\* unprotected here, which is stricter than kovan.
\* ---------------------------------------------------------------------------
Covered(q) == Refs(loc[q]) \ gh.bad[q]

\* p loads, under its guard, a word that names n. The load raises the slot's era to the
\* current epoch (kovan/src/guard.rs:344-376), so the birth epoch is no longer ahead.
Loaded(p, n) ==
    [gh EXCEPT !.ahead[p] = FALSE,
               !.bad[p] = IF n /= 0 /\ mem.st[n] \notin {"link", "unl"} /\ n \notin Covered(p)
                          THEN gh.bad[p] \cup {n} ELSE gh.bad[p] \ {n}]

\* p loads the current table.
TabLoaded(p) ==
    [gh EXCEPT !.ahead[p] = FALSE,
               !.bad[p] = IF mem.tst[mem.cur] = "ret" THEN gh.bad[p] \cup {0}
                          ELSE gh.bad[p] \ {0}]

\* p drops its guard (and may pin again: a pin publishes the current epoch).
Unpinned(g, p) == [g EXCEPT !.bad[p] = {}, !.ahead[p] = FALSE]

\* p retires n: `retire_node`, whose contract is that n is unlinked and retired once. The
\* retire may advance the epoch (`moved`), which puts p's next birth epoch ahead of the era its
\* slot publishes (kovan/src/guard.rs:1267-1276) until p loads or pins again.
Moves == IF EpochMoves THEN BOOLEAN ELSE {FALSE}
RetireMem(m, n) == [m EXCEPT !.st[n] = "ret"]
\* The state of a node as it leaves its chain. (One that is retired already stays so: its second
\* retire is to be seen.)
Unlinked(st) == IF st = "link" THEN "unl" ELSE st
RetireGhost(g, p, m, n, moved) ==
    [g EXCEPT !.ahead[p] = @ \/ moved,
              !.err = IF m.st[n] \in {"ret", "free"} THEN @ \cup {"twice"} ELSE @]

\* ---------------------------------------------------------------------------
\* The allocator
\* ---------------------------------------------------------------------------
\* A retired node no guard protects may be handed out again, and so may a node of a retired
\* table nobody is in (the table's destructor frees the nodes its chains hold,
\* table.rs:181-200).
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

\* A node made, not linked: key, value, the table it is meant for, its next.
MakeNode(m, n, k, v, t, next) ==
    [m EXCEPT !.st[n] = "priv", !.nd[n] = [k |-> k, v |-> v, t |-> t], !.nxt[n] = W(next, 0)]
DropNode(m, n) == [m EXCEPT !.st[n] = "free", !.nd[n] = NoNode, !.nxt[n] = NullW]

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

\* The call returns `a`. The node it made and never linked is dropped with it.
Finish(p, m, l, g, a) ==
    To(p, IF l.new /= 0 THEN DropNode(m, l.new) ELSE m,
       [Blank EXCEPT !.ans = IF KeepAnswer THEN a ELSE NONE], "idle",
       [Unpinned(g, p) EXCEPT !.saw[p] = <<>>, !.did[p] = FALSE])

\* The call returns `a` and changed nothing: the key held `seen` at a moment of the call.
Answer(p, m, l, g, seen, a) ==
    Finish(p, m, l, Lin(g, seen \in g.saw[p][l.op.k] /\ ~g.did[p]), a)

\* The attempt failed: the guard is dropped, the node it made is kept (hashmap.rs:306, 333, 403).
Retry(p, m, l, lab, g) ==
    To(p, m, [Blank EXCEPT !.op = l.op, !.new = l.new], lab, Unpinned(g, p))

\* The run needs more nodes than the model has: a bound of the model, reported as such.
OutOfNodes(p, m, l, g) == To(p, m, l, "stuck", [g EXCEPT !.err = @ \cup {"nodes"}])

====
