---- MODULE base ----
(***************************************************************************)
(* kovan-map's HopscotchMap, built from the code at db65b61 (see           *)
(* ../../modeling-brief.md), one action for each load, store or            *)
(* read-modify-write of a word another thread can reach. Every line        *)
(* reference is to kovan-map/src/hopscotch/ (hopscotch.rs: the file beside *)
(* it) at that revision. The model is sequentially consistent.             *)
(*                                                                         *)
(* The parts: hop_state (memory, locals, ghosts, kovan's contract),        *)
(* hop_write (the home guard and every write under it), hop_move           *)
(* (displacement), hop_table (resize, clear, undo), hop_read (lookup and   *)
(* the walk of iter), and this module (calls, Next, the invariants).       *)
(*                                                                         *)
(* One step stands for several loads in three places, where every word     *)
(* loaded is one no other thread may write then: the scan under a held     *)
(* home guard, the copy of a table whose homes are all held, and a clear's *)
(* load and CAS of a slot. GuardExclusive checks that claim. A guard's pin *)
(* and drop are folded into the step beside them. Spinning on the latch or *)
(* on a home guard that a resize waits for is waiting.                     *)
(*                                                                         *)
(* Not modeled (../../modeling-brief.md, 3.2): memory orderings, kovan's   *)
(* own algorithm, the tag bits, the wrap of the move stamp, destructors    *)
(* that call the map, the exclusive operations (drop, into_iter), and      *)
(* compositions (extend, force_remove, keys, len).                         *)
(***************************************************************************)
EXTENDS hop_read, hop_table

\* ---------------------------------------------------------------------------
\* Calls
\* ---------------------------------------------------------------------------
KeyOps == {"get", "insert", "claim", "goi", "remove", "remove_if", "replace_if", "compute"}
FirstStep(o) == CASE o \in {"get"} \cup Claims -> "g_table"
                  [] o = "iter"  -> "i_table"
                  [] o = "clear" -> "c_latch"
                  [] OTHER       -> "w_wait"

\* A call starts: `claim` is insert_if_absent, `goi` is get_or_insert, `get` also contains_key.
\* From here on every value its key holds may be its answer.
Start(p, op) ==
    /\ At(p, "idle")
    /\ LET ks == IF op.o = "iter" THEN Keys ELSE IF op.o = "clear" THEN {} ELSE {op.k} IN
       To(p, mem, [Blank EXCEPT !.op = op], FirstStep(op.o),
          [Unpinned(gh, p) EXCEPT !.saw[p] = [k \in ks |-> {gh.abs[k]}]])

Internal(p) == WriteStep(p) \/ MoveStep(p) \/ ReadStep(p) \/ TableStep(p)

\* ---------------------------------------------------------------------------
\* The initial map: one table of `cap` homes; ks[i + 1] is the key in slot i, 0 for none
\* ---------------------------------------------------------------------------
InitWith(cap, ks) ==
    LET at(i) == IF i + 1 \in DOMAIN ks THEN ks[i + 1] ELSE 0
        slots == 0..(cap + N - 1)
        full == {i \in slots : at(i) /= 0}
    IN
    /\ mem = [ctl |-> [t \in TabIds |-> IF t = 1
                 THEN [h \in 0..(cap - 1) |->
                         [hop |-> {o \in Offsets : at(h + o) /= 0 /\ HashOf(at(h + o)) % cap = h},
                          g |-> FALSE, s |-> 0]]
                 ELSE <<>>],
              slt |-> [t \in TabIds |-> IF t = 1
                 THEN [i \in slots |-> IF at(i) = 0 THEN 0 ELSE i + 1] ELSE <<>>],
              nd |-> [n \in NodeIds |-> IF n - 1 \in full
                        THEN [k |-> at(n - 1), v |-> <<"init", at(n - 1)>>, t |-> 1] ELSE NoNode],
              st |-> [n \in NodeIds |-> IF n - 1 \in full THEN "link" ELSE "free"],
              cap |-> [t \in TabIds |-> IF t = 1 THEN cap ELSE 0],
              shk |-> [t \in TabIds |-> IF t = 1 THEN ShrinkAt(cap) ELSE 0],
              tst |-> [t \in TabIds |-> IF t = 1 THEN "live" ELSE "none"],
              cnt |-> Cardinality(full), cur |-> 1, latch |-> FALSE]
    /\ pc = [p \in Procs |-> "idle"]
    /\ loc = [p \in Procs |-> Blank]
    /\ gh = [abs |-> [k \in Keys |-> IF \E i \in slots : at(i) = k THEN <<"init", k>> ELSE NONE],
             saw |-> [p \in Procs |-> <<>>], bad |-> [p \in Procs |-> {}],
             ahead |-> [p \in Procs |-> FALSE], did |-> [p \in Procs |-> FALSE], err |-> {}]

\* ---------------------------------------------------------------------------
\* Who holds a home guard
\* ---------------------------------------------------------------------------
HomeSteps == {"h_scan", "h_rel", "held", "p_retire", "u_count", "pl_look", "pl_bit",
              "pl_cas", "pl_back", "d_probe", "m_load", "m_ctl", "m_gcas", "m_same", "m_link",
              "m_stamp", "m_free", "m_rel", "count_in", "reserved"}
OwnerSteps == {"m_same", "m_link", "m_stamp", "m_free", "m_rel"}
ClearSteps == {"c_slot", "c_retire", "c_bits", "c_count"}

HoldsHome(p, t, h) == pc[p] \in HomeSteps /\ loc[p].t = t /\ loc[p].h = h
HoldsOwner(p, t, h) == pc[p] \in OwnerSteps /\ loc[p].t = t /\ OwnerOf(mem, loc[p]) = h
HoldsAll(p, t, h) ==
    /\ loc[p].t = t
    /\ \/ pc[p] = "z_hold" /\ h < loc[p].i
       \/ pc[p] = "z_give" /\ h >= loc[p].i
       \/ pc[p] \in {"z_copy", "z_publish", "z_shk"} \cup ClearSteps
Holders(t, h) == {p \in Procs : HoldsHome(p, t, h) \/ HoldsOwner(p, t, h) \/ HoldsAll(p, t, h)}

\* ---------------------------------------------------------------------------
\* Invariants
\* ---------------------------------------------------------------------------
LiveTabs == {t \in TabIds : mem.tst[t] = "live"}

\* Every answer was the key's value at a moment of its call, every write replaced the value it says
\* it replaced, and no call writes twice or writes and then answers that it did not.
Linearizable == "lin" \notin gh.err

\* The entries of k that a lookup in table t can find: those in the slots its home's bits name.
Found(t, k) ==
    LET h == Home(mem, t, k) IN
    {mem.slt[t][h + o] : o \in {x \in mem.ctl[t][h].hop : LET w == mem.slt[t][h + x] IN
                                                         w > 0 /\ mem.nd[w].k = k}}
AbsIsContent ==
    \A k \in Keys : LET es == Found(mem.cur, k) IN
        IF gh.abs[k] = NONE THEN es = {}
        ELSE \E n \in es : es = {n} /\ mem.nd[n].v = gh.abs[k]

\* The hop bits and the slots of a live table agree: an entry sits in its home's neighborhood, in a
\* slot its home's bits name (but for the slot a move has just linked it in, and for what a clear
\* has still to unlink), and a bit of a home nobody holds names an entry of that home.
BitsExact ==
    \A t \in LiveTabs :
        /\ \A i \in Slots(mem, t) : LET w == mem.slt[t][i] IN w > 0 =>
              LET h == Home(mem, t, mem.nd[w].k) IN
              /\ i - h \in Offsets
              /\ \/ i - h \in mem.ctl[t][h].hop
                 \/ \E p \in Procs : pc[p] = "m_stamp" /\ loc[p].t = t /\ loc[p].free = i
                 \/ \E p \in Procs : pc[p] \in ClearSteps /\ loc[p].t = t
        /\ \A h \in DOMAIN mem.ctl[t] : ~mem.ctl[t][h].g => \A o \in mem.ctl[t][h].hop :
              LET w == mem.slt[t][h + o] IN w > 0 /\ Home(mem, t, mem.nd[w].k) = h

\* What a thread loads from a slot and reads was not retired before the load. The entry the holder
\* of a home guard works on, which it loads unprotected, is linked. The entry a get_or_insert
\* reads after its release is not retired and unprotected (its birth after the guard's era).
NoUnprotectedRead ==
    \A p \in Procs :
        /\ gh.bad[p] = {}
        /\ pc[p] = "held" => mem.st[loc[p].e] = "link"
        /\ ~(pc[p] = "readown" /\ loc[p].gap /\ mem.st[loc[p].e] = "ret")

\* No entry in a slot of a table in use is retired or back at the allocator.
RetiredUnreachable == \A t \in LiveTabs : \A n \in Entries(mem, t) : mem.st[n] = "link"

\* An entry is retired once.
RetiredOnce == "twice" \notin gh.err

\* A guard bit of a live table is set exactly while one thread holds that home.
GuardByOne ==
    \A t \in LiveTabs : \A h \in DOMAIN mem.ctl[t] :
        Cardinality(Holders(t, h)) = (IF mem.ctl[t][h].g THEN 1 ELSE 0)

\* A replaced table keeps every guard: no writer enters it again.
OldHeld ==
    \A t \in TabIds : mem.tst[t] \in {"old", "ret"} => \A h \in DOMAIN mem.ctl[t] : mem.ctl[t][h].g

\* Only its holder changes the word of a held home, and an entry leaves its slot (and a reserved
\* slot its reservation) only by a holder of its home. The folded scans rest on this.
Mover == {p \in Procs : pc'[p] /= pc[p] \/ loc'[p] /= loc[p]}
Kept ==
    \A t \in TabIds : mem.tst[t] \in {"live", "old", "ret"} =>
        /\ \A h \in DOMAIN mem.ctl[t] :
              (mem.ctl[t][h].g /\ mem'.ctl[t][h] /= mem.ctl[t][h]) => Mover \subseteq Holders(t, h)
        /\ \A i \in Slots(mem, t) :
              LET w == mem.slt[t][i] IN
              (w /= 0 /\ mem'.slt[t][i] /= w) =>
                  IF w = RSV THEN \A p \in Mover : pc[p] = "reserved" /\ loc[p].h + loc[p].i = i
                  ELSE Mover \subseteq Holders(t, Home(mem, t, mem.nd[w].k))
GuardExclusive == [][Kept]_vars

\* The count is the number of entries, but for the calls that have linked or unlinked an entry and
\* not counted it yet, and for a clear, which counts at its end.
CountExact ==
    (\E p \in Procs : pc[p] \in ClearSteps) \/
    mem.cnt = Cardinality(Entries(mem, mem.cur))
        - Cardinality({p \in Procs : pc[p] \in {"count_in", "count_late"}})
        + Cardinality({p \in Procs : pc[p] = "u_count"})

\* An entry present for a whole walk is yielded once, and no key twice.
WalkExact == "walk" \notin gh.err
\* What a walk yields is a value the key held during the walk. (Not among the invariants of every
\* configuration: MC_hunt_clear_walk is about it.)
WalkValues == "yield" \notin gh.err

\* With no call under way: the latch and every guard of the current table are free, no slot is
\* reserved, and every entry is in a table, retired, or at the allocator.
AtRest == \A p \in Procs : pc[p] = "idle"
CleanAtRest ==
    AtRest =>
        /\ ~mem.latch
        /\ \A h \in DOMAIN mem.ctl[mem.cur] : ~mem.ctl[mem.cur][h].g
        /\ \A i \in Slots(mem, mem.cur) : mem.slt[mem.cur][i] /= RSV
        /\ \A n \in NodeIds : mem.st[n] \notin {"priv", "unl"}

\* For a hunt: a resize asked for by an overfull table (or one with no room) makes the current
\* table larger, one asked for by an underfull table makes it smaller.
ResizeDirection ==
    \A p \in Procs :
        (pc[p] \in {"z_copy", "z_publish"} /\ ~IsClear(loc[p])) =>
            LET l == loc[p] IN
            IF l.want > l.fcap THEN l.want > mem.cap[l.t] ELSE l.want < mem.cap[l.t]

\* For a hunt: no insert works towards a slot that another home's compute has reserved.
NoWaitForReserved ==
    \A p \in Procs : (pc[p] \in {"m_load", "m_link", "pl_cas"} /\ loc[p].free /= 0) =>
        mem.slt[loc[p].t][loc[p].free] /= RSV

\* The model's own bound: the run did not need more entries than MaxNode.
NodesSuffice == "nodes" \notin gh.err

TypeOK ==
    /\ mem.cur \in TabIds /\ mem.tst[mem.cur] \in {"live", "ret"}
    /\ mem.cnt \in Nat
    /\ \A t \in TabIds : mem.cap[t] > 0 =>
          /\ DOMAIN mem.slt[t] = Slots(mem, t)
          /\ \A i \in Slots(mem, t) : mem.slt[t][i] \in {RSV} \cup 0..MaxNode
    /\ gh.err \subseteq {"lin", "twice", "walk", "yield", "nodes"}

====
