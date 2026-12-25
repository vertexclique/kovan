---- MODULE base ----
(***************************************************************************)
(* kovan-map's chained HashMap, built from the code at db65b61 (see        *)
(* ../../modeling-brief.md), one action for each load, store or            *)
(* read-modify-write of a word another thread can reach. Every line        *)
(* reference is to kovan-map/src/hashmap/ (hashmap.rs: the file beside it) *)
(* at that revision. The model is sequentially consistent.                 *)
(*                                                                         *)
(* The parts: chained_state (memory, locals, ghosts, kovan's contract),    *)
(* chained_write (the writers' walk and every write), chained_read (get    *)
(* and the walk of iter), chained_table (resize, clear, undo), and this    *)
(* module (calls, Next, the invariants).                                   *)
(*                                                                         *)
(* Steps on memory nobody else can reach (a new node, a new table, a copy) *)
(* are folded into the shared step before them. A guard's pin and drop are *)
(* folded into the step beside them: they change only what the guard       *)
(* protects. Spinning on the latch or on a held link that a resize waits   *)
(* for is waiting: the step is taken when the word lets the thread on.     *)
(*                                                                         *)
(* Not modeled (../../modeling-brief.md, 3.2): memory orderings, kovan's   *)
(* own algorithm, destructors that call the map, the exclusive operations  *)
(* (drop, into_iter) and compositions (extend, force_remove, keys, len).   *)
(***************************************************************************)
EXTENDS chained_write, chained_read, chained_table

\* ---------------------------------------------------------------------------
\* Calls
\* ---------------------------------------------------------------------------
KeyOps == {"get", "insert", "claim", "goi", "remove", "remove_if", "replace_if", "compute"}
FirstStep(o) == CASE o = "get"   -> "g_table"
                  [] o = "iter"  -> "i_table"
                  [] o = "clear" -> "c_latch"
                  [] OTHER       -> "f_table"

\* A call starts: `claim` is insert_if_absent, `goi` is get_or_insert, `get` also contains_key.
\* From here on every value its key holds may be its answer.
Start(p, op) ==
    /\ At(p, "idle")
    /\ LET ks == IF op.o = "iter" THEN Keys ELSE IF op.o = "clear" THEN {} ELSE {op.k} IN
       To(p, mem, [Blank EXCEPT !.op = op], FirstStep(op.o),
          [Unpinned(gh, p) EXCEPT !.saw[p] = [k \in ks |-> {gh.abs[k]}]])

Internal(p) == WriteStep(p) \/ ReadStep(p) \/ TableStep(p)

\* ---------------------------------------------------------------------------
\* The initial map: one table, its chains filled with the keys of a sequence, in order
\* ---------------------------------------------------------------------------
RECURSIVE LastLink(_, _)
LastLink(m, l) == IF Get(m, l)[1] = 0 THEN l ELSE LastLink(m, NextOf(Get(m, l)[1]))
RECURSIVE Fill(_, _)
Fill(m, ks) ==
    IF ks = <<>> THEN m
    ELSE LET n == Lowest({x \in NodeIds : m.st[x] = "free"})
             k == Head(ks)
             made == MakeNode(m, n, k, <<"init", k>>, 1, 0)
         IN Fill([Put(made, LastLink(m, BucketLink(m, 1, k)), W(n, 0)) EXCEPT
                    !.st[n] = "link", !.cnt[1] = @ + 1], Tail(ks))
InitWith(cap, ks) ==
    /\ mem = Fill([nxt |-> [n \in NodeIds |-> NullW], nd |-> [n \in NodeIds |-> NoNode],
                   st |-> [n \in NodeIds |-> "free"],
                   bkt |-> [t \in TabIds |-> IF t = 1 THEN [b \in 0..(cap - 1) |-> NullW] ELSE <<>>],
                   cap |-> [t \in TabIds |-> IF t = 1 THEN cap ELSE 0],
                   cnt |-> [t \in TabIds |-> 0],
                   tst |-> [t \in TabIds |-> IF t = 1 THEN "live" ELSE "none"],
                   cur |-> 1, latch |-> FALSE], ks)
    /\ pc = [p \in Procs |-> "idle"]
    /\ loc = [p \in Procs |-> Blank]
    /\ gh = [abs |-> [k \in Keys |-> IF \E i \in DOMAIN ks : ks[i] = k THEN <<"init", k>> ELSE NONE],
             saw |-> [p \in Procs |-> <<>>], bad |-> [p \in Procs |-> {}],
             ahead |-> [p \in Procs |-> FALSE], did |-> [p \in Procs |-> FALSE], err |-> {}]

\* ---------------------------------------------------------------------------
\* Invariants
\* ---------------------------------------------------------------------------

\* The nodes of the chain that starts at link l, in order.
RECURSIVE ChainFrom(_, _)
ChainFrom(n, fuel) ==
    IF n = 0 \/ fuel = 0 THEN <<>> ELSE <<n>> \o ChainFrom(mem.nxt[n][1], fuel - 1)
ChainOf(t, b) == ChainFrom(mem.bkt[t][b][1], MaxNode)
NodesOf(t) == UNION {{ChainOf(t, b)[i] : i \in DOMAIN ChainOf(t, b)} : b \in DOMAIN mem.bkt[t]}
LiveIn(t) == {n \in NodesOf(t) : ~IsMarked(mem.nxt[n])}

\* Every answer was the key's value at a moment of its call, every write replaced the value it says
\* it replaced, and no call writes twice or writes and then answers that it did not.
Linearizable == "lin" \notin gh.err

\* The current table holds each key in at most one node that is not deleted, in the key's bucket,
\* with the key's value.
AbsIsContent ==
    LET t == mem.cur IN
    /\ \A k \in Keys :
          LET mine == {n \in LiveIn(t) : mem.nd[n].k = k} IN
          IF gh.abs[k] = NONE THEN mine = {}
          ELSE \E n \in mine : mine = {n} /\ mem.nd[n].v = gh.abs[k]
    /\ \A b \in DOMAIN mem.bkt[t] : \A i \in DOMAIN ChainOf(t, b) :
          HashOf(mem.nd[ChainOf(t, b)[i]].k) % mem.cap[t] = b

\* What the next step of p reads or writes through a pointer: nodes, and 0 for the table.
In(link) == IF link[1] = 0 THEN {link[2]} ELSE {0}
Touched(p) ==
    LET l == loc[p] IN
    CASE pc[p] \in {"f_head", "g_head", "i_head", "count_in", "count_out"} -> {0}
      [] pc[p] \in {"f_next", "g_next", "i_next"} ->
            {l.cur} \cup (IF l.clean /\ l.kn /= 0 THEN {l.kn} ELSE {})
      [] pc[p] \in {"f_snip", "g_check", "i_check", "link", "unlink", "z_load", "z_cas",
                    "z_undo"} -> In(l.prev)
      [] pc[p] \in {"mark_rep", "mark_rem"} -> {l.cur}
      [] pc[p] \in {"hold", "held"} -> In(HoldLink(l))
      [] OTHER -> {}

\* No thread touches a node that was retired before the thread loaded the pointer to it, nor the
\* node it made itself once that is retired, when the node was born after the era its guard
\* publishes.
NoUnprotectedRead ==
    \A p \in Procs :
        /\ Touched(p) \cap gh.bad[p] = {}
        /\ ~(pc[p] = "readown" /\ loc[p].gap /\ mem.st[loc[p].new] = "ret")

\* No node of a chain of a table in use is retired or back at the allocator.
RetiredUnreachable ==
    \A t \in TabIds : mem.tst[t] \in {"live", "priv"} => \A n \in NodesOf(t) : mem.st[n] = "link"

\* A node is retired once.
RetiredOnce == "twice" \notin gh.err

\* A held link has one holder, and its word is what the holder left there.
HeldByOne ==
    LET holders == {p \in Procs : pc[p] = "held"} IN
    /\ \A p \in holders : Get(mem, HoldLink(loc[p])) = W(loc[p].nxt, HELD)
    /\ \A p, q \in holders : p /= q => HoldLink(loc[p]) /= HoldLink(loc[q])
    /\ \A n \in NodeIds : (mem.st[n] = "link" /\ IsHeld(mem.nxt[n])) =>
          \E p \in holders : HoldLink(loc[p]) = NextOf(n)
    /\ \A t \in TabIds : \A b \in DOMAIN mem.bkt[t] : IsHeld(mem.bkt[t][b]) =>
          \E p \in holders : HoldLink(loc[p]) = <<t, b>>

\* A replaced table is frozen, every link of it.
OldFrozen ==
    \A t \in TabIds : mem.tst[t] = "old" =>
        /\ \A b \in DOMAIN mem.bkt[t] : IsFrozen(mem.bkt[t][b])
        /\ \A n \in NodesOf(t) : IsFrozen(mem.nxt[n])

\* A frozen link never changes again, but for the undo of a migration.
FrozenKept ==
    /\ \A n \in NodeIds :
          (/\ mem.st[n] = "link" /\ IsFrozen(mem.nxt[n])
           /\ mem'.st[n] = "link" /\ mem'.nd[n] = mem.nd[n]) => mem'.nxt[n] = mem.nxt[n]
    /\ \A t \in TabIds : \A b \in DOMAIN mem.bkt[t] :
          IsFrozen(mem.bkt[t][b]) => (b \in DOMAIN mem'.bkt[t] /\ mem'.bkt[t][b] = mem.bkt[t][b])
FrozenFinal == [][FrozenKept \/ \E p \in Procs : pc[p] = "z_undo"]_vars

\* The count of the current table is the number of its entries, but for the calls that have made
\* their write in it and not counted it yet.
CountExact ==
    LET t == mem.cur IN
    mem.cnt[t] = Cardinality(LiveIn(t))
        - Cardinality({p \in Procs : pc[p] \in {"count_in", "readown", "reval"} /\ loc[p].t = t})
        + Cardinality({p \in Procs : pc[p] \in {"count_out", "u_early"} /\ loc[p].t = t})

\* An entry present for a whole walk is yielded once, with a value it held.
WalkExact == "walk" \notin gh.err

\* With no call under way: the latch is free, no link of the current table is held or frozen, no
\* deleted node is left in it (after the undo of a migration a deleted node may stay until the
\* next walk), and every node is in a table, retired, or at the allocator.
AtRest == \A p \in Procs : pc[p] = "idle"
CleanAtRest ==
    AtRest =>
        /\ ~mem.latch
        /\ \A n \in NodeIds : mem.st[n] \notin {"priv", "unl"}
        /\ \A b \in DOMAIN mem.bkt[mem.cur] : mem.bkt[mem.cur][b][2] = 0
        /\ \A n \in NodesOf(mem.cur) :
              mem.nxt[n][2] = 0 \/ (ClonePanics /\ mem.nxt[n][2] = MARK)

\* For a hunt: a resize asked for by an overfull table makes the current table larger, one asked
\* for by an underfull table makes it smaller.
ResizeDirection ==
    \A p \in Procs :
        (pc[p] \in {"z_load", "z_cas", "z_publish"} /\ ~IsClear(loc[p])) =>
            LET l == loc[p] IN
            IF l.want > l.from THEN mem.cap[l.nt] > mem.cap[l.t] ELSE mem.cap[l.nt] < mem.cap[l.t]

\* The model's own bound: the run did not need more nodes than MaxNode.
NodesSuffice == "nodes" \notin gh.err

TypeOK ==
    /\ mem.cur \in TabIds /\ mem.tst[mem.cur] \in {"live", "ret"}
    /\ \A n \in NodeIds : mem.nxt[n][1] \in 0..MaxNode /\ mem.nxt[n][2] \in 0..7
    /\ \A p \in Procs : gh.bad[p] \subseteq 0..MaxNode
    /\ gh.err \subseteq {"lin", "twice", "walk", "nodes"}

====
