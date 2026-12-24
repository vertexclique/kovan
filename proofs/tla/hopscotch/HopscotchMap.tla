---------------------------- MODULE HopscotchMap ----------------------------
(***************************************************************************)
(* kovan_map::HopscotchMap (kovan-map/src/hopscotch.rs and hopscotch/) at   *)
(* the grain of its atomic steps.                                           *)
(*                                                                          *)
(* A bucket is a slot (an entry or nothing) and, as a home, a control word: *)
(* its hop bits (bit i: slot home+i holds an entry of this home), its       *)
(* writer guard and its move stamp. Every write that links, replaces,       *)
(* unlinks or moves an entry of a home holds that home's guard, and only    *)
(* the holder changes the home's bits and stamp: it keeps its own copy of   *)
(* the word and publishes it with a store (at the release, or earlier for a *)
(* move). An insert links its entry in the first free slot of its           *)
(* neighborhood, or frees one by moving entries of other homes toward it;   *)
(* a move holds the moved entry's home guard (taken without waiting), links *)
(* the same entry at its new slot, publishes the new bit with the stamp     *)
(* advanced, then empties the old slot. A lookup takes no guard: it scans   *)
(* the slots its home's bits name and, on a miss, scans again when the      *)
(* stamp moved. A resize or a clear takes every home guard of the table     *)
(* before it copies or clears a slot, and a resize keeps the guards of the  *)
(* table it replaced; an insert that landed is final. A walk keeps the      *)
(* table it started on and skips an entry whose key it met in the lower     *)
(* slots of that key's neighborhood.                                        *)
(*                                                                          *)
(* The conditional writes (remove_if, replace_if, compute) run their        *)
(* closure once, under the key's home guard, and write what it decided      *)
(* before the guard is released. A compute of an absent key first reserves  *)
(* the slot its entry would take (RSV: no entry to a reader, taken to a     *)
(* writer), placing it as an insert places an entry, so the entry lands     *)
(* without the guard ever being released after the closure ran.            *)
(*                                                                          *)
(* A remove that leaves fewer entries than its table's shrink word asks for *)
(* a shrink to half the size (`unlink_held`). A table's word (`shrink_at`,  *)
(* `tb.shk` here) starts at a quarter of its capacity, so a remove asks     *)
(* once the table is less than a quarter full; a shrink whose copy does not *)
(* fit is given up (`try_resize`) and lowers the word to half its count (at *)
(* least 1), so a remove asks again only below that; a clear sets the word  *)
(* back. A published table starts with its own word, so a publication      *)
(* forgets every failed shrink of the table it replaced.                    *)
(*                                                                          *)
(* The hash of key k is k (the tests' identity hasher); NH is the           *)
(* neighborhood size (32 in the code). `Mutation` puts back one wrong rule *)
(* at a time (a 0.1.20 rule, or the bug a property is there to catch); see *)
(* README.md.                                                               *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Workers,     \* worker thread ids (numbers)
    RZ,          \* the resizer's id
    Keys,        \* keys (numbers; hash = key)
    Prog,        \* [Workers -> Seq of [op, k, v]]
    InitSlots,   \* Seq of <<k, v>> or <<>>: the initial table's slots in order (0-based)
    InitCap,     \* the initial table's bucket count
    RzProg,      \* Seq of [kind |-> "resize" | "clear", cap |-> n]
    NH,          \* neighborhood size
    MaxEntries,  \* entry pool bound
    MaxTables,   \* table pool bound
    MaxCap,      \* the largest bucket count a table may have
    MaxStamp,    \* move stamps wrap at MaxStamp + 1
    MinCap,      \* MIN_CAPACITY (64 in the code): no table of MinCap buckets or fewer shrinks
    Mutation     \* "none" or one wrong rule put back

None == 0
\* A reserved slot's word (`Word::reserved`): no entry, and not free.
RSV == -1
Procs == Workers \cup {RZ}
Ents == 1..MaxEntries
TIds == 1..MaxTables
Idx == 0..(MaxCap + NH - 1)
Homes == 0..(MaxCap - 1)
Offs == 0..(NH - 1)
Span(t, x) == x.cap[t] + NH
Home(k, c) == k % c

Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Max2(a, b) == IF a > b THEN a ELSE b

\* "No threshold" in the history `recorded`: above every count (a count never exceeds the entry
\* pool), so it holds back no remove.
ShrinkAny == MaxEntries + 1
\* The rule the code's shrink word folds in, as the history checks state it: fewer than a quarter
\* of the buckets hold an entry, in a table bigger than the smallest.
Underfull(n, c) == 4 * n < c /\ c > MinCap
\* `shrink_at` (hopscotch.rs): where a new table's shrink word starts, the count below which a
\* remove asks to halve a table of c buckets. A quarter rounded up, so `n < ShrinkAt(c)` is exactly
\* `Underfull(n, c)`; zero for the smallest table, which never shrinks.
ShrinkAt(c) == IF c > MinCap THEN (c + 3) \div 4 ELSE 0
Min2(a, b) == IF a < b THEN a ELSE b
\* No failed copy yet since the last publication or clear: every worker's history is empty.
NoWork == [first |-> [q \in Workers |-> 0], sum |-> [q \in Workers |-> 0],
           ins |-> [q \in Workers |-> 0]]
\* An entry was counted in (an insert landed): one more insert after the first failed copy of
\* every worker that has made one. A worker with none counts nothing yet, so a configuration
\* where no shrink fails never moves this history.
CountedIn(w) == [w EXCEPT !.ins = [q \in Workers |-> IF w.first[q] > 0 THEN w.ins[q] + 1
                                                    ELSE w.ins[q]]]

VARIABLES
    ent,    \* entries: [st, key, val]
    tb,     \* tables: [slot, hops, grd, stamp, cap, st, shk (the shrink word, `shrink_at`)]
    cur,    \* the current table
    latch,  \* `resizing`
    count,  \* the map's count
    abs,    \* the abstract map
    hist,   \* its changes
    err,    \* the first broken check
    prot,   \* entries each thread's guard protects
    ts,     \* threads
    recorded,    \* history: what the last failed shrink since the last published resize or
                 \* clear wrote (ShrinkAny when none did), whatever the code does with it
    work         \* history of the failed copies since the last publication or clear, per
                 \* worker: `first` its first failed copy's count (0: none yet), `sum` the
                 \* counts of all its failed copies, `ins` the entries counted in since `first`

vars == <<ent, tb, cur, latch, count, abs, hist, err, prot, ts, recorded, work>>
\* The threshold's histories. Only a failed shrink, a publication and a clear write them, except
\* `work.ins`, which an entry counted in (ICnt, CX) also moves. (The shrink word itself is a field
\* of `tb`, written by the same three steps.)
Thresholds == <<recorded, work>>

InitEntry(i) == Len(InitSlots[i + 1]) = 2
InitIds == {i \in 0..(Len(InitSlots) - 1) : InitEntry(i)}
\* Entry ids of the initial slots: slot i holds entry i + 1.
InitAbs(k) == LET is == {i \in InitIds : InitSlots[i + 1][1] = k}
              IN IF is = {} THEN None ELSE InitSlots[Min(is) + 1][2]
InitHops(h) == {i - h : i \in {j \in InitIds : Home(InitSlots[j + 1][1], InitCap) = h}}

Protect(P, e) == IF e \in Ents /\ ent.st[e] = "live" THEN P \cup {e} ELSE P
FreeEnts == {e \in Ents : ent.st[e] = "free"}
Alloc(en, e, k, v) == [en EXCEPT !.st[e] = "live", !.key[e] = k, !.val[e] = v]
Fail(e) == IF err = "none" THEN e ELSE err
\* A scan by the holder of home h's guard in table t (`find_held`) loads the words of the slots
\* `hops` names without protecting the entries they name (IS, RS), and uses those entries (their
\* keys compared, the found one's value read) a step later (IU, RU): each must still be live
\* then, a use after free otherwise. The load and the use are separate steps, so a thread that
\* could unlink and retire an entry between them breaks NoUseAfterFree.
HeldLoad(t, h, hops) == [o \in Offs |-> IF o \in hops THEN tb.slot[t][h + o] ELSE 0]
HeldUse(rd) == IF \A o \in Offs : rd[o] \notin Ents \/ ent.st[rd[o]] = "live" THEN err ELSE Fail("uaf")
Unloaded == [o \in Offs |-> 0]

Op(p) == Prog[p][ts[p].i]
K(p) == Op(p).k
V(p) == Op(p).v

EvAfter(i) == {hist[j] : j \in (i + 1)..Len(hist)}
SeenDuring(p, k, v) == ts[p].abs0[k] = v \/ <<k, v>> \in EvAfter(ts[p].inv)
PresentThroughout(p, k) == ts[p].abs0[k] # None /\ <<k, None>> \notin EvAfter(ts[p].inv)
Removals(p, k) == Cardinality({j \in (ts[p].inv + 1)..Len(hist) : hist[j] = <<k, None>>})

\* The entry of key k a lookup finds in table t through its home's bits.
Visible(t, k) == LET h == Home(k, tb.cap[t])
                     es == {tb.slot[t][h + o] : o \in tb.hops[t][h]}
                 IN {e \in es : e \in Ents /\ ent.key[e] = k}
ValIn(t, k) == LET es == Visible(t, k) IN IF es = {} THEN None ELSE ent.val[CHOOSE e \in es : TRUE]
InSlots(t) == {tb.slot[t][i] : i \in 0..(Span(t, tb) - 1)} \cap Ents

Word(t, h) == [hops |-> tb.hops[t][h], stamp |-> tb.stamp[t][h]]
Bump(s) == (s + 1) % (MaxStamp + 1)

Idle == [pc |-> "next", i |-> 1, t |-> 0, h |-> 0, hw |-> [hops |-> {}, stamp |-> 0],
         off |-> 0, e |-> 0, n |-> 0, out |-> "none", res |-> None, ins |-> FALSE,
         cnt |-> FALSE, rmv |-> FALSE, inv |-> 0, abs0 |-> [k \in Keys |-> None],
         free |-> 0, from |-> 0, con |-> FALSE, own |-> 0, ow |-> [hops |-> {}, stamp |-> 0],
         rest |-> {}, idx |-> 0, recent |-> [o \in Offs |-> 0],
         ycnt |-> [k \in Keys |-> 0], yv |-> {}, old |-> 0, nt |-> 0, j |-> 1, gc |-> 0,
         rsc |-> FALSE, skp |-> FALSE, rk |-> "none", rc |-> 0, ce |-> 0, rd |-> [o \in Offs |-> 0],
         dec |-> "none", saw |-> None, nv |-> None, runs |-> 0, pre |-> None, rsv |-> FALSE,
         met |-> FALSE, shr |-> FALSE, left |-> 0, ret |-> "IW", stale |-> FALSE, rf |-> 0]

Go(p, lbl) == [ts EXCEPT ![p].pc = lbl]

Init ==
    /\ ent = [st |-> [e \in Ents |-> IF e - 1 \in InitIds THEN "live" ELSE "free"],
              key |-> [e \in Ents |-> IF e - 1 \in InitIds THEN InitSlots[e][1] ELSE 0],
              val |-> [e \in Ents |-> IF e - 1 \in InitIds THEN InitSlots[e][2] ELSE 0]]
    /\ tb = [slot |-> [t \in TIds |-> [i \in Idx |-> IF t = 1 /\ i \in InitIds THEN i + 1 ELSE 0]],
             hops |-> [t \in TIds |-> [h \in Homes |-> IF t = 1 /\ h < InitCap THEN InitHops(h) ELSE {}]],
             grd |-> [t \in TIds |-> [h \in Homes |-> FALSE]],
             stamp |-> [t \in TIds |-> [h \in Homes |-> 0]],
             cap |-> [t \in TIds |-> IF t = 1 THEN InitCap ELSE 0],
             st |-> [t \in TIds |-> IF t = 1 THEN "current" ELSE "unused"],
             \* `Table::new` starts the word at `shrink_at(capacity)`.
             shk |-> [t \in TIds |-> IF t = 1 THEN ShrinkAt(InitCap) ELSE 0]]
    /\ cur = 1
    /\ latch = FALSE
    /\ count = Cardinality(InitIds)
    /\ abs = [k \in Keys |-> InitAbs(k)]
    /\ hist = <<>>
    /\ err = "none"
    /\ prot = [p \in Procs |-> {}]
    /\ ts = [p \in Procs |-> Idle]
    /\ recorded = ShrinkAny
    /\ work = NoWork

\* ---------------------------------------------------------------- dispatch

\* The conditional writes: remove_if and replace_if take the remove's way to the guard (a home
\* with no bits answers absent), compute takes the insert's (the guard always, and an absent key
\* places a reservation as an insert places its entry).
CondRP == {"rif", "rpi"}
CondCmp == {"cmp", "cmpx"}
Cond == CondRP \cup CondCmp
\* A conditional write decides on a value a lookup read before it took the guard.
MutCheck == Mutation = "unguarded_check"

Dispatch(p) ==
    /\ ts[p].pc = "next"
    /\ IF ts[p].i > Len(Prog[p])
       THEN ts' = Go(p, "done")
       ELSE LET o == Prog[p][ts[p].i].op
                lbl == CASE o \in {"ins", "iia", "goi"} \cup CondCmp -> "IW"
                         [] o \in {"rem", "frm"} \cup CondRP -> "RW"
                         [] o = "get" -> "G0"
                         [] o = "iter" -> "T0"
            IN ts' = [ts EXCEPT ![p].pc = IF o \in Cond /\ MutCheck THEN "CP" ELSE lbl,
                                ![p].inv = Len(hist), ![p].abs0 = abs,
                                ![p].res = None, ![p].ins = FALSE, ![p].cnt = FALSE,
                                ![p].rmv = FALSE, ![p].ycnt = [k \in Keys |-> 0], ![p].yv = {},
                                ![p].dec = "none", ![p].saw = None, ![p].nv = None,
                                ![p].runs = 0, ![p].rsv = FALSE, ![p].e = 0, ![p].shr = FALSE]
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, err, prot, Thresholds>>

Finish(p, e) ==
    /\ err' = e
    /\ prot' = [prot EXCEPT ![p] = {}]
    /\ ts' = [ts EXCEPT ![p].pc = "next", ![p].i = ts[p].i + 1]

\* ---------------------------------------------------------------- insert (ins, iia, goi)

\* wait_for_resize, then the table.
IW(p) ==
    /\ ts[p].pc = "IW"
    /\ ~latch
    /\ ts' = [ts EXCEPT ![p].t = cur, ![p].pc = "IC"]
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* The home guard, taken without waiting (a held one sends the writer back).
IC(p) ==
    /\ ts[p].pc = "IC"
    /\ LET t == ts[p].t
           h == Home(K(p), tb.cap[t])
       IN IF latch \/ tb.grd[t][h]
          THEN /\ ts' = Go(p, "IW")
               /\ UNCHANGED tb
          ELSE /\ tb' = [tb EXCEPT !.grd[t][h] = TRUE]
               /\ ts' = [ts EXCEPT ![p].h = h, ![p].hw = Word(t, h), ![p].pc = "IS"]
    /\ UNCHANGED <<ent, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* The key's entry under the guard (a stable scan): the words of the slots the home's bits name,
\* loaded without protecting their entries (`find_held`).
IS(p) ==
    /\ ts[p].pc = "IS"
    /\ ts' = [ts EXCEPT ![p].rd = HeldLoad(ts[p].t, ts[p].h, ts[p].hw.hops), ![p].pc = "IU"]
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* Mutation "insert_skips_lookup": a write does not look for the key's entry among the slots it
\* loaded and goes straight to linking a new one, so a key that has an entry gets a second entry a
\* lookup can find (NoDuplicate catches it).
SkipLookup == Mutation = "insert_skips_lookup"

\* The entries IS loaded, used: the key's entry answered, replaced, or absent.
IU(p) ==
    /\ ts[p].pc = "IU"
    /\ LET t == ts[p].t
           h == ts[p].h
           rd == ts[p].rd
           found == IF SkipLookup THEN {}
                    ELSE {o \in ts[p].hw.hops : rd[o] \in Ents /\ ent.key[rd[o]] = K(p)}
           e == IF found = {} THEN 0 ELSE rd[Min(found)]
           used == HeldUse(rd)
       IN CASE e # 0 /\ Op(p).op \in CondCmp ->
                 /\ ts' = [ts EXCEPT ![p].e = e, ![p].off = Min(found), ![p].rd = Unloaded,
                                     ![p].pc = "CF"]
                 /\ err' = used
                 /\ UNCHANGED <<ent, tb, abs, hist>>
            [] e # 0 /\ Op(p).op \in {"iia", "goi"} ->
                 /\ ts' = [ts EXCEPT ![p].res = ent.val[e], ![p].out = "exists", ![p].rd = Unloaded,
                                     ![p].pc = "IR"]
                 /\ err' = used
                 /\ UNCHANGED <<ent, tb, abs, hist>>
            [] e # 0 /\ FreeEnts = {} ->
                 /\ err' = Fail("pool")
                 /\ ts' = Go(p, "done")
                 /\ UNCHANGED <<ent, tb, abs, hist>>
            [] e # 0 ->
                 LET n == Min(FreeEnts) IN
                 \* The replaced entry is unlinked here and retired once the guard is released
                 \* (IA), as a remove retires the entry it unlinked (RT).
                 /\ ent' = Alloc(ent, n, K(p), V(p))
                 /\ tb' = [tb EXCEPT !.slot[t][h + Min(found)] = n]
                 /\ abs' = [abs EXCEPT ![K(p)] = V(p)]
                 /\ hist' = Append(hist, <<K(p), V(p)>>)
                 /\ ts' = [ts EXCEPT ![p].res = ent.val[e], ![p].out = "replaced", ![p].rd = Unloaded,
                                     ![p].e = e, ![p].pc = "IR"]
                 /\ err' = used
            [] OTHER ->
                 /\ ts' = [ts EXCEPT ![p].off = 0, ![p].rd = Unloaded, ![p].pc = "IFr"]
                 /\ err' = used
                 /\ UNCHANGED <<ent, tb, abs, hist>>
    /\ UNCHANGED <<cur, latch, count, prot, Thresholds>>

Late == Mutation = "link_then_publish"

\* Publish the hop bit of the first free slot of the neighborhood (the guard held), then link
\* (IL). 0.1.20 and the first fix ("link_then_publish"): link first, the bit staged until the
\* guard's release.
IFr(p) ==
    /\ ts[p].pc = "IFr"
    /\ LET t == ts[p].t
           h == ts[p].h
           o == ts[p].off
       IN CASE o = NH ->
                 /\ ts' = Go(p, "D0")
                 /\ UNCHANGED <<ent, tb, err>>
            [] tb.slot[t][h + o] # 0 ->
                 /\ ts' = [ts EXCEPT ![p].off = o + 1]
                 /\ UNCHANGED <<ent, tb, err>>
            [] FreeEnts = {} /\ Op(p).op \notin CondCmp ->
                 /\ err' = Fail("pool")
                 /\ ts' = Go(p, "done")
                 /\ UNCHANGED <<ent, tb>>
            [] Late ->
                 LET n == Min(FreeEnts) IN
                 /\ ent' = Alloc(ent, n, K(p), V(p))
                 /\ tb' = [tb EXCEPT !.slot[t][h + o] = n]
                 /\ ts' = [ts EXCEPT ![p].hw.hops = @ \cup {o}, ![p].n = n, ![p].out = "linked",
                                     ![p].pc = "ICnt"]
                 /\ UNCHANGED err
            [] OTHER ->
                 /\ tb' = [tb EXCEPT !.hops[t][h] = ts[p].hw.hops \cup {o}]
                 /\ ts' = [ts EXCEPT ![p].hw.hops = @ \cup {o}, ![p].free = h + o, ![p].pc = "IL"]
                 /\ UNCHANGED <<ent, err>>
    /\ UNCHANGED <<cur, latch, count, abs, hist, prot, Thresholds>>

\* The link CAS into the slot whose bit is published: the insert's linearization point. A lost
\* slot takes the bit back; from the first free slot the next is tried, after a displacement the
\* insert retries. A compute links the reserved word instead, and runs its closure next.
IL(p) ==
    /\ ts[p].pc = "IL"
    /\ LET t == ts[p].t
           h == ts[p].h
           f == ts[p].free
           after == IF f < h + NH /\ ts[p].off < NH THEN "first" ELSE "displaced"
       IN IF tb.slot[t][f] = 0 /\ Op(p).op \in CondCmp
          THEN /\ tb' = [tb EXCEPT !.slot[t][f] = RSV]
               /\ ts' = [ts EXCEPT ![p].off = f - h, ![p].e = 0, ![p].rsv = TRUE, ![p].pc = "CF"]
               /\ UNCHANGED <<ent, abs, hist>>
          ELSE IF tb.slot[t][f] = 0 /\ FreeEnts # {}
          THEN LET n == Min(FreeEnts) IN
               /\ ent' = Alloc(ent, n, K(p), V(p))
               /\ tb' = [tb EXCEPT !.slot[t][f] = n]
               /\ abs' = [abs EXCEPT ![K(p)] = V(p)]
               /\ hist' = Append(hist, <<K(p), V(p)>>)
               /\ ts' = [ts EXCEPT ![p].n = n, ![p].out = "linked", ![p].ins = TRUE, ![p].pc = "ICnt"]
          ELSE /\ tb' = [tb EXCEPT !.hops[t][h] = ts[p].hw.hops \ {f - h}]
               /\ ts' = IF after = "first"
                        THEN [ts EXCEPT ![p].hw.hops = @ \ {f - h}, ![p].off = @ + 1, ![p].pc = "IFr"]
                        ELSE [ts EXCEPT ![p].hw.hops = @ \ {f - h}, ![p].out = "retry", ![p].pc = "IR"]
               /\ UNCHANGED <<ent, abs, hist>>
    /\ UNCHANGED <<cur, latch, count, err, prot, Thresholds>>

\* Displacement: the first free slot past the neighborhood.
D0(p) ==
    /\ ts[p].pc = "D0"
    /\ LET t == ts[p].t
           h == ts[p].h
           frees == {i \in (h + NH)..(Span(t, tb) - 1) : tb.slot[t][i] = 0}
       IN ts' = IF frees = {} THEN [ts EXCEPT ![p].out = "needresize", ![p].pc = "IR"]
                ELSE [ts EXCEPT ![p].free = Min(frees), ![p].pc = "D1"]
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* One step toward the home: done when the free slot is in the neighborhood.
D1(p) ==
    /\ ts[p].pc = "D1"
    /\ ts' = IF ts[p].free < ts[p].h + NH
             THEN Go(p, "DL")
             ELSE [ts EXCEPT ![p].from = ts[p].free + 1 - NH, ![p].con = FALSE, ![p].pc = "D2"]
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, err, prot, Thresholds>>

Old == Mutation = "move_clear_first"
\* Mutation "move_takes_reserved" (the code before the fix): a displacement step takes a slot
\* a compute reserved for one freed meanwhile. The link into it fails, the insert starts over
\* and meets the same slot, for as long as that compute's closure runs (ReaderEnds catches it,
\* with the compute stopped at its closure).
TakesReserved == Mutation = "move_takes_reserved"

\* The candidates before the free slot, nearest the home first.
D2(p) ==
    /\ ts[p].pc = "D2"
    /\ LET t == ts[p].t
           from == ts[p].from
           free == ts[p].free
           e == tb.slot[t][from]
       IN IF from = free
          THEN /\ ts' = [ts EXCEPT ![p].out = IF ts[p].con THEN "retry" ELSE "needresize",
                                   ![p].pc = "IR"]
               /\ UNCHANGED <<tb, err, prot>>
          ELSE IF e = RSV /\ ~TakesReserved
          \* Reserved by a compute of another home: no entry to move and no slot to take, so a
          \* candidate further on moves (`move_toward`, which notes the step as contended).
          THEN /\ ts' = [ts EXCEPT ![p].from = from + 1, ![p].con = TRUE]
               /\ UNCHANGED <<tb, err, prot>>
          ELSE IF e \notin Ents
          THEN /\ ts' = [ts EXCEPT ![p].free = from, ![p].pc = "D1"]
               /\ UNCHANGED <<tb, err, prot>>
          ELSE LET own == Home(ent.key[e], tb.cap[t]) IN
               /\ prot' = [prot EXCEPT ![p] = Protect(@, e)]
               /\ err' = IF e \in Protect(prot[p], e) THEN err ELSE Fail("uaf")
               /\ CASE free >= own + NH ->
                         /\ ts' = [ts EXCEPT ![p].from = from + 1]
                         /\ UNCHANGED tb
                    [] Old ->
                         /\ ts' = [ts EXCEPT ![p].own = own, ![p].e = e, ![p].pc = "O1"]
                         /\ UNCHANGED tb
                    [] tb.grd[t][own] ->
                         /\ ts' = [ts EXCEPT ![p].from = from + 1, ![p].con = TRUE]
                         /\ UNCHANGED tb
                    [] OTHER ->
                         /\ tb' = [tb EXCEPT !.grd[t][own] = TRUE]
                         /\ ts' = [ts EXCEPT ![p].own = own, ![p].ow = Word(t, own), ![p].e = e,
                                             ![p].pc = "M1"]
    /\ UNCHANGED <<ent, cur, latch, count, abs, hist, Thresholds>>

\* Release the moved entry's home guard, publishing the word as the mover staged it.
RelOwner(t, p) == [tb EXCEPT !.grd[t][ts[p].own] = FALSE, !.hops[t][ts[p].own] = ts[p].ow.hops,
                             !.stamp[t][ts[p].own] = ts[p].ow.stamp]

\* The move under the entry's home guard: still there, then linked at the free slot too.
M1(p) ==
    /\ ts[p].pc = "M1"
    /\ LET t == ts[p].t IN
       CASE tb.slot[t][ts[p].from] # ts[p].e ->
              /\ tb' = RelOwner(t, p)
              /\ ts' = [ts EXCEPT ![p].from = @ + 1, ![p].con = TRUE, ![p].pc = "D2"]
         [] tb.slot[t][ts[p].free] # 0 ->
              /\ tb' = RelOwner(t, p)
              /\ ts' = [ts EXCEPT ![p].out = "retry", ![p].pc = "IR"]
         [] OTHER ->
              /\ tb' = [tb EXCEPT !.slot[t][ts[p].free] = ts[p].e]
              /\ ts' = Go(p, "M2")
    /\ UNCHANGED <<ent, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* Publish the new bit with the stamp advanced, the guard still held.
M2(p) ==
    /\ ts[p].pc = "M2"
    /\ LET t == ts[p].t
           own == ts[p].own
           ow2 == [hops |-> ts[p].ow.hops \cup {ts[p].free - own}, stamp |-> Bump(ts[p].ow.stamp)]
       IN /\ tb' = [tb EXCEPT !.hops[t][own] = ow2.hops, !.stamp[t][own] = ow2.stamp]
          /\ ts' = [ts EXCEPT ![p].ow = ow2, ![p].pc = "M3"]
    /\ UNCHANGED <<ent, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* Empty the old slot; its bit is dropped at the release.
M3(p) ==
    /\ ts[p].pc = "M3"
    /\ LET t == ts[p].t IN
       /\ tb' = [tb EXCEPT !.slot[t][ts[p].from] = 0]
       /\ ts' = [ts EXCEPT ![p].ow.hops = @ \ {ts[p].from - ts[p].own}, ![p].pc = "M4"]
    /\ UNCHANGED <<ent, cur, latch, count, abs, hist, err, prot, Thresholds>>

M4(p) ==
    /\ ts[p].pc = "M4"
    /\ tb' = RelOwner(ts[p].t, p)
    /\ ts' = [ts EXCEPT ![p].free = ts[p].from, ![p].pc = "D1"]
    /\ UNCHANGED <<ent, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* 0.1.20's move ("move_clear_first"): no guard of the entry's home; a copy linked at the free
\* slot, the original unlinked, the old bit cleared, then the new bit set; no stamp.
O1(p) ==
    /\ ts[p].pc = "O1"
    /\ LET t == ts[p].t IN
       IF tb.slot[t][ts[p].free] # 0 \/ FreeEnts = {}
       THEN /\ ts' = [ts EXCEPT ![p].from = @ + 1, ![p].con = TRUE, ![p].pc = "D2"]
            /\ UNCHANGED <<ent, tb>>
       ELSE LET c == Min(FreeEnts) IN
            /\ ent' = Alloc(ent, c, ent.key[ts[p].e], ent.val[ts[p].e])
            /\ tb' = [tb EXCEPT !.slot[t][ts[p].free] = c]
            /\ ts' = [ts EXCEPT ![p].n = c, ![p].pc = "O2"]
    /\ UNCHANGED <<cur, latch, count, abs, hist, err, prot, Thresholds>>

O2(p) ==
    /\ ts[p].pc = "O2"
    /\ LET t == ts[p].t IN
       IF tb.slot[t][ts[p].from] = ts[p].e
       THEN /\ tb' = [tb EXCEPT !.slot[t][ts[p].from] = 0]
            /\ ent' = [ent EXCEPT !.st[ts[p].e] = "retired"]
            /\ ts' = Go(p, "O3")
       ELSE /\ tb' = [tb EXCEPT !.slot[t][ts[p].free] = 0]
            /\ ent' = [ent EXCEPT !.st[ts[p].n] = "free"]
            /\ ts' = [ts EXCEPT ![p].from = @ + 1, ![p].con = TRUE, ![p].pc = "D2"]
    /\ UNCHANGED <<cur, latch, count, abs, hist, err, prot, Thresholds>>

O3(p) ==
    /\ ts[p].pc = "O3"
    /\ LET t == ts[p].t IN
       tb' = [tb EXCEPT !.hops[t][ts[p].own] = @ \ {ts[p].from - ts[p].own}]
    /\ ts' = Go(p, "O4")
    /\ UNCHANGED <<ent, cur, latch, count, abs, hist, err, prot, Thresholds>>

O4(p) ==
    /\ ts[p].pc = "O4"
    /\ LET t == ts[p].t IN
       tb' = [tb EXCEPT !.hops[t][ts[p].own] = @ \cup {ts[p].free - ts[p].own}]
    /\ ts' = [ts EXCEPT ![p].free = ts[p].from, ![p].pc = "D1"]
    /\ UNCHANGED <<ent, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* Link the new entry in the slot the displacement freed: its bit first, then IL (0.1.20 and
\* "link_then_publish": the link, the bit staged).
DL(p) ==
    /\ ts[p].pc = "DL"
    /\ LET t == ts[p].t
           f == ts[p].free
       IN CASE tb.slot[t][f] # 0 ->
                 /\ ts' = [ts EXCEPT ![p].out = "retry", ![p].pc = "IR"]
                 /\ UNCHANGED <<ent, tb, err>>
            [] FreeEnts = {} /\ Op(p).op \notin CondCmp ->
                 /\ err' = Fail("pool")
                 /\ ts' = Go(p, "done")
                 /\ UNCHANGED <<ent, tb>>
            [] Late ->
                 LET n == Min(FreeEnts) IN
                 /\ ent' = Alloc(ent, n, K(p), V(p))
                 /\ tb' = [tb EXCEPT !.slot[t][f] = n]
                 /\ ts' = [ts EXCEPT ![p].hw.hops = @ \cup {f - ts[p].h}, ![p].n = n,
                                     ![p].out = "linked", ![p].pc = "ICnt"]
                 /\ UNCHANGED err
            [] OTHER ->
                 /\ tb' = [tb EXCEPT !.hops[t][ts[p].h] = ts[p].hw.hops \cup {f - ts[p].h}]
                 /\ ts' = [ts EXCEPT ![p].hw.hops = @ \cup {f - ts[p].h}, ![p].off = NH, ![p].pc = "IL"]
                 /\ UNCHANGED <<ent, err>>
    /\ UNCHANGED <<cur, latch, count, abs, hist, prot, Thresholds>>

\* A new entry is counted before its home guard is released.
ICnt(p) ==
    /\ ts[p].pc = "ICnt"
    /\ count' = IF ts[p].cnt THEN count ELSE count + 1
    \* The insert's entry counted in: one more insert for the work history.
    /\ work' = IF ts[p].cnt THEN work ELSE CountedIn(work)
    /\ ts' = [ts EXCEPT ![p].cnt = TRUE, ![p].pc = "IR"]
    /\ UNCHANGED <<ent, tb, cur, latch, abs, hist, err, prot, recorded>>

\* Mutation "insert_keeps_guard": an insert publishes its bits but never lets go of the home
\* guard, so the next writer of that home waits for it forever (Termination catches it).
KeepGuard == Mutation = "insert_keeps_guard"

\* Release the home guard: the staged bits published; a linked entry becomes visible here.
IR(p) ==
    /\ ts[p].pc = "IR"
    /\ LET t == ts[p].t
           h == ts[p].h
           linked == ts[p].out = "linked"
       IN /\ tb' = [tb EXCEPT !.grd[t][h] = KeepGuard, !.hops[t][h] = ts[p].hw.hops,
                              !.stamp[t][h] = ts[p].hw.stamp]
          /\ abs' = IF linked /\ Late THEN [abs EXCEPT ![K(p)] = V(p)] ELSE abs
          /\ hist' = IF linked /\ Late THEN Append(hist, <<K(p), V(p)>>) ELSE hist
          /\ ts' = [ts EXCEPT ![p].ins = ts[p].ins \/ linked, ![p].pc = "IA"]
    /\ UNCHANGED <<ent, cur, latch, count, err, prot, Thresholds>>

\* The answer, and before it the retire of the entry a replace unlinked (the guard is released:
\* `insert_impl` retires after `drop(home)`). 0.1.20 ("resize_retry"): a landed write
\* re-validates and retries in the new table.
IA(p) ==
    /\ ts[p].pc = "IA"
    /\ LET o == ts[p].out
           r == IF o = "linked" THEN None ELSE ts[p].res
       IN CASE o = "linked" /\ Mutation = "resize_retry" /\ (latch \/ cur # ts[p].t) ->
                 /\ ts' = Go(p, "IW")
                 /\ UNCHANGED <<ent, err, prot>>
            [] o = "retry" ->
                 /\ ts' = Go(p, "IW")
                 /\ UNCHANGED <<ent, err, prot>>
            [] o = "needresize" ->
                 /\ ts' = Go(p, "NR")
                 /\ UNCHANGED <<ent, err, prot>>
            [] OTHER ->
                 LET exact == Op(p).op = "ins" \/ (r = None) = ts[p].ins
                     lin == r = None \/ SeenDuring(p, K(p), r)
                     twice == o = "replaced" /\ ent.st[ts[p].e] = "retired"
                 IN /\ ent' = IF o = "replaced" THEN [ent EXCEPT !.st[ts[p].e] = "retired"] ELSE ent
                    /\ Finish(p, IF twice THEN Fail("double_retire")
                                 ELSE IF exact /\ lin THEN err ELSE Fail("insert_exact"))
    /\ UNCHANGED <<tb, cur, latch, count, abs, hist, Thresholds>>

\* No room: the writer resizes to twice its table's capacity itself (`try_resize`), unless the
\* latch is taken (a resize or a clear in flight), and then writes again. `rf` is the capacity
\* the request was worked out from (`Resize::from`): Z1 gives the request up when the current
\* table is no longer of that capacity.
NR(p) ==
    /\ ts[p].pc = "NR"
    /\ IF latch
       THEN /\ ts' = Go(p, "IW")
            /\ UNCHANGED latch
       ELSE /\ latch' = TRUE
            /\ ts' = [ts EXCEPT ![p].old = cur, ![p].gc = 0, ![p].rk = "resize",
                                ![p].rc = 2 * tb.cap[ts[p].t], ![p].rf = tb.cap[ts[p].t],
                                ![p].ret = "IW", ![p].pc = "Z1"]
    /\ prot' = [prot EXCEPT ![p] = {}]
    /\ UNCHANGED <<ent, tb, cur, count, abs, hist, err, Thresholds>>

\* ---------------------------------------------------------------- the shrink a remove asks for

\* `unlink_held` asks for a shrink when the count n it left is below the shrink word of its table
\* t, one compare. "no_shrink_bound" (the code before the threshold): below a quarter alone, as
\* if no failed shrink ever lowered the word.
AsksShrink(n, t) ==
    IF Mutation = "no_shrink_bound" THEN n < ShrinkAt(tb.cap[t]) ELSE n < tb.shk[t]

\* The thread state once the remove decided: `shr` whether it asked, `rc` the capacity it asks
\* for (half its table's), `rf` its table's capacity, `left` the count it left (rc, rf and left
\* only change when it asks).
AskShrink(p, n, t) ==
    LET ask == AsksShrink(n, t) IN
    [ts EXCEPT ![p].shr = ask,
               ![p].rc = IF ask THEN tb.cap[t] \div 2 ELSE @,
               ![p].rf = IF ask THEN tb.cap[t] ELSE @,
               ![p].left = IF ask THEN n ELSE @]

\* The two checks of the threshold, at every remove's decision (`e` the error so far):
\* - "shrink_retry": it asked although the count it left is not below what the last failed
\*   shrink since the last publication or clear recorded (NoShrinkRetry);
\* - "shrink_blocked": it did not ask although the map is underfull and no shrink failed since
\*   the last publication or clear (ShrinkUnblocked).
ShrinkCheck(e, n, t) ==
    LET ask == AsksShrink(n, t)
        first(x) == IF e = "none" THEN x ELSE e
    IN CASE ask /\ n >= recorded -> first("shrink_retry")
         [] ~ask /\ Underfull(n, tb.cap[t]) /\ recorded = ShrinkAny -> first("shrink_blocked")
         [] OTHER -> e

\* Where a remove goes once its shrink is over: its answer (R9; CA for a conditional write).
AfterShrink(p) == IF Op(p).op \in Cond THEN "CA" ELSE "R9"

\* ---------------------------------------------------------------- remove (rem, frm)

RW(p) ==
    /\ ts[p].pc = "RW"
    /\ ~latch
    /\ ts' = [ts EXCEPT ![p].t = cur, ![p].pc = "RC"]
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, err, prot, Thresholds>>

Unguarded == Mutation = "unguarded_remove"

\* No bits, no entry; otherwise the home guard (0.1.20: none).
RC(p) ==
    /\ ts[p].pc = "RC"
    /\ LET t == ts[p].t
           h == Home(K(p), tb.cap[t])
       IN CASE latch -> /\ ts' = Go(p, "RW")
                        /\ UNCHANGED tb
            [] tb.hops[t][h] = {} -> /\ ts' = [ts EXCEPT ![p].pc = IF Op(p).op \in CondRP
                                                                  THEN "CA" ELSE "R9"]
                                     /\ UNCHANGED tb
            [] Unguarded /\ Op(p).op \notin CondRP ->
                   /\ ts' = [ts EXCEPT ![p].h = h, ![p].hw = Word(t, h), ![p].pc = "RS"]
                   /\ UNCHANGED tb
            [] tb.grd[t][h] -> /\ ts' = Go(p, "RW")
                               /\ UNCHANGED tb
            [] OTHER -> /\ tb' = [tb EXCEPT !.grd[t][h] = TRUE]
                        /\ ts' = [ts EXCEPT ![p].h = h, ![p].hw = Word(t, h),
                                            ![p].pc = IF Op(p).op \in CondRP THEN "CS" ELSE "RS"]
    /\ UNCHANGED <<ent, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* The key's entry under the guard: the words of the slots the home's bits name, loaded without
\* protecting their entries (`find_held`); RU uses them. 0.1.20 ("unguarded_remove"): a scan with
\* no guard, protecting the entry it finds, then the unlink CAS (RX).
RS(p) ==
    /\ ts[p].pc = "RS"
    /\ LET t == ts[p].t
           h == ts[p].h
           found == {o \in ts[p].hw.hops : tb.slot[t][h + o] \in Ents /\ ent.key[tb.slot[t][h + o]] = K(p)}
           o == IF found = {} THEN 0 ELSE Min(found)
           e == IF found = {} THEN 0 ELSE tb.slot[t][h + o]
       IN CASE ~Unguarded ->
                 /\ ts' = [ts EXCEPT ![p].rd = HeldLoad(t, h, ts[p].hw.hops), ![p].pc = "RU"]
                 /\ UNCHANGED prot
            [] e = 0 ->
                 /\ ts' = Go(p, "R9")
                 /\ UNCHANGED prot
            [] OTHER ->
                 /\ ts' = [ts EXCEPT ![p].e = e, ![p].off = o, ![p].pc = "RX"]
                 /\ prot' = [prot EXCEPT ![p] = Protect(@, e)]
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, err, Thresholds>>

\* The entries RS loaded, used: the key's entry unlinked by a store (0.1.20: found, then a CAS),
\* or none, and the guard released.
RU(p) ==
    /\ ts[p].pc = "RU"
    /\ LET t == ts[p].t
           h == ts[p].h
           rd == ts[p].rd
           found == {o \in ts[p].hw.hops : rd[o] \in Ents /\ ent.key[rd[o]] = K(p)}
           o == IF found = {} THEN 0 ELSE Min(found)
           e == IF found = {} THEN 0 ELSE rd[o]
       IN /\ err' = HeldUse(rd)
          /\ IF e = 0
             THEN /\ tb' = [tb EXCEPT !.grd[t][h] = FALSE]
                  /\ ts' = [ts EXCEPT ![p].rd = Unloaded, ![p].pc = "R9"]
                  /\ UNCHANGED <<abs, hist>>
             ELSE /\ tb' = [tb EXCEPT !.slot[t][h + o] = 0]
                  /\ abs' = [abs EXCEPT ![K(p)] = None]
                  /\ hist' = Append(hist, <<K(p), None>>)
                  /\ ts' = [ts EXCEPT ![p].e = e, ![p].hw.hops = @ \ {o}, ![p].rd = Unloaded,
                                      ![p].res = IF ts[p].res # None THEN @ ELSE ent.val[e],
                                      ![p].rmv = TRUE, ![p].pc = "RN"]
    /\ UNCHANGED <<ent, cur, latch, count, prot, Thresholds>>

\* 0.1.20: the unlink CAS; an entry moved meanwhile makes the call answer None.
RX(p) ==
    /\ ts[p].pc = "RX"
    /\ LET t == ts[p].t
           s == ts[p].h + ts[p].off
       IN IF tb.slot[t][s] = ts[p].e
          THEN /\ tb' = [tb EXCEPT !.slot[t][s] = 0]
               /\ abs' = [abs EXCEPT ![K(p)] = None]
               /\ hist' = Append(hist, <<K(p), None>>)
               /\ ts' = [ts EXCEPT ![p].res = IF ts[p].res # None THEN @ ELSE ent.val[ts[p].e],
                                   ![p].rmv = TRUE, ![p].pc = "RB"]
          ELSE /\ ts' = Go(p, "R9")
               /\ UNCHANGED <<tb, abs, hist>>
    /\ UNCHANGED <<ent, cur, latch, count, err, prot, Thresholds>>

\* 0.1.20: the bit cleared in the live word, with no guard.
RB(p) ==
    /\ ts[p].pc = "RB"
    /\ tb' = [tb EXCEPT !.hops[ts[p].t][ts[p].h] = @ \ {ts[p].off}]
    /\ ts' = Go(p, "RN")
    /\ UNCHANGED <<ent, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* The count down by one (under the guard), and `unlink_held`'s decision to ask for a shrink.
RN(p) ==
    /\ ts[p].pc = "RN"
    /\ LET n == count - 1        \* the count this remove leaves
           t == ts[p].t
       IN /\ count' = n
          /\ ts' = [AskShrink(p, n, t) EXCEPT ![p].pc = IF Unguarded THEN "RT" ELSE "RR"]
          /\ err' = ShrinkCheck(err, n, t)
    /\ UNCHANGED <<ent, tb, cur, latch, abs, hist, prot, Thresholds>>

RR(p) ==
    /\ ts[p].pc = "RR"
    /\ LET t == ts[p].t
           h == ts[p].h
       IN tb' = [tb EXCEPT !.grd[t][h] = FALSE, !.hops[t][h] = ts[p].hw.hops,
                           !.stamp[t][h] = ts[p].hw.stamp]
    /\ ts' = Go(p, "RT")
    /\ UNCHANGED <<ent, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* Retire the unlinked entry; then the shrink, if RN asked for one (RQ), or the answer.
RT(p) ==
    /\ ts[p].pc = "RT"
    /\ ent' = [ent EXCEPT !.st[ts[p].e] = "retired"]
    /\ err' = IF ent.st[ts[p].e] = "retired" THEN Fail("double_retire") ELSE err
    /\ ts' = Go(p, IF ts[p].shr THEN "RQ" ELSE "R9")
    /\ UNCHANGED <<tb, cur, latch, count, abs, hist, prot, Thresholds>>

\* The remove's `try_resize(capacity / 2)`, after the guard was released and the entry retired:
\* the latch taken (then Z1 as any resize, coming back to the answer), or, when a resize or a
\* clear holds it, nothing (`try_resize` returns at its compare_exchange).
RQ(p) ==
    /\ ts[p].pc = "RQ"
    /\ IF latch
       THEN /\ ts' = [ts EXCEPT ![p].shr = FALSE, ![p].pc = AfterShrink(p)]
            /\ UNCHANGED latch
       ELSE /\ latch' = TRUE
            /\ ts' = [ts EXCEPT ![p].shr = FALSE, ![p].old = cur, ![p].gc = 0, ![p].rk = "resize",
                                ![p].ret = AfterShrink(p), ![p].pc = "Z1"]
    /\ prot' = [prot EXCEPT ![p] = {}]
    /\ UNCHANGED <<ent, tb, cur, count, abs, hist, err, Thresholds>>

R9(p) ==
    /\ ts[p].pc = "R9"
    /\ LET r == ts[p].res
           ok == r = None \/ SeenDuring(p, K(p), r)
       IN IF Op(p).op = "frm" /\ ts[p].rmv
          THEN /\ ts' = [ts EXCEPT ![p].rmv = FALSE, ![p].pc = "RW"]
               /\ err' = IF ok THEN err ELSE Fail("lin_remove")
               /\ UNCHANGED prot
          ELSE Finish(p, IF ok /\ (r # None \/ SeenDuring(p, K(p), None))
                         THEN err ELSE Fail("lin_remove"))
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, Thresholds>>

\* ---------------------------------------------------------------- get

\* Mutation "get_waits_for_guard": a lookup waits for its home's writer guard, as a lock would,
\* so a writer stopped while it holds the guard stops every lookup of that home (ReaderEnds
\* catches it: in the code a lookup takes no guard and waits for nobody).
GetWaits == Mutation = "get_waits_for_guard"

G0(p) ==
    /\ ts[p].pc = "G0"
    /\ LET t == cur
           h == Home(K(p), tb.cap[t])
       IN /\ ~(GetWaits /\ tb.grd[t][h])
          /\ ts' = [ts EXCEPT ![p].t = t, ![p].h = h, ![p].hw = Word(t, h),
                              ![p].rest = tb.hops[t][h], ![p].pc = "G2"]
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* Scan the slots the bits name, one load each.
G2(p) ==
    /\ ts[p].pc = "G2"
    /\ LET t == ts[p].t
           h == ts[p].h
       IN IF ts[p].rest = {}
          THEN /\ ts' = Go(p, IF ts[p].hw.hops = {} THEN "G8" ELSE "G3")
               /\ UNCHANGED <<err, prot>>
          ELSE LET o == Min(ts[p].rest)
                   e == tb.slot[t][h + o]
                   P2 == Protect(prot[p], e)
               IN /\ prot' = [prot EXCEPT ![p] = P2]
                  /\ err' = IF e \notin Ents \/ e \in P2 THEN err ELSE Fail("uaf")
                  /\ ts' = IF e \in Ents /\ ent.key[e] = K(p)
                           THEN [ts EXCEPT ![p].res = ent.val[e], ![p].pc = "G9"]
                           ELSE [ts EXCEPT ![p].rest = @ \ {o}, ![p].met = @ \/ e = RSV]
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, Thresholds>>

\* A miss rescans when the home's move stamp moved (0.1.20 "no_stamp": never).
G3(p) ==
    /\ ts[p].pc = "G3"
    /\ LET w == Word(ts[p].t, ts[p].h) IN
       ts' = IF w.stamp = ts[p].hw.stamp \/ Mutation = "no_stamp"
             THEN Go(p, "G8")
             ELSE [ts EXCEPT ![p].hw = w, ![p].rest = w.hops, ![p].rsc = TRUE, ![p].pc = "G2"]
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, err, prot, Thresholds>>

G8(p) ==
    /\ ts[p].pc = "G8"
    /\ ts' = [ts EXCEPT ![p].res = None, ![p].pc = "G9"]
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, err, prot, Thresholds>>

G9(p) ==
    /\ ts[p].pc = "G9"
    /\ Finish(p, IF SeenDuring(p, K(p), ts[p].res) THEN err ELSE Fail("lin_get"))
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, Thresholds>>

\* ---------------------------------------------------------------- conditional writes
\* remove_if (rif, the value in `acc`), replace_if (rpi, the value in `acc`, by `v`), compute
\* (cmp, the next value `fx[seen]`, None removing) and a compute whose closure unwinds (cmpx).
\* The closure runs in one step (CF), under the home guard, on the value of the entry found (or
\* None, a slot reserved for an absent key); the write (CX) is checked against it: the value the
\* closure saw is the key's value when what it decided is written (CondExact).

\* The lookup a conditional write makes before it takes the guard ("unguarded_check" only).
CP(p) ==
    /\ ts[p].pc = "CP"
    /\ ts' = [ts EXCEPT ![p].pre = ValIn(cur, K(p)),
                        ![p].pc = IF Op(p).op \in CondRP THEN "RW" ELSE "IW"]
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* remove_if and replace_if under the guard: the words of the slots the home's bits name, loaded
\* without protecting their entries (`find_held`), as RS loads them; CU uses them.
CS(p) ==
    /\ ts[p].pc = "CS"
    /\ ts' = [ts EXCEPT ![p].rd = HeldLoad(ts[p].t, ts[p].h, ts[p].hw.hops), ![p].pc = "CU"]
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* The entries CS loaded, used: the key's entry goes to the closure, or the key is absent (the
\* guard released).
CU(p) ==
    /\ ts[p].pc = "CU"
    /\ LET t == ts[p].t
           h == ts[p].h
           rd == ts[p].rd
           found == {o \in ts[p].hw.hops : rd[o] \in Ents /\ ent.key[rd[o]] = K(p)}
       IN /\ err' = HeldUse(rd)
          /\ IF found = {}
             THEN /\ tb' = [tb EXCEPT !.grd[t][h] = FALSE]
                  /\ ts' = [ts EXCEPT ![p].rd = Unloaded, ![p].pc = "CA"]
             ELSE /\ ts' = [ts EXCEPT ![p].e = rd[Min(found)], ![p].off = Min(found),
                                      ![p].rd = Unloaded, ![p].pc = "CF"]
                  /\ UNCHANGED tb
    /\ UNCHANGED <<ent, cur, latch, count, abs, hist, prot, Thresholds>>

\* A use of the entry `e` a writer found under its home guard (the closure reading its value, the
\* clone of the value answered): a use after free unless it is still live.
LiveUse(e) == IF e \in Ents /\ ent.st[e] # "live" THEN Fail("uaf") ELSE err

\* The closure, once: on the entry's value, or None for a reserved slot ("unguarded_check": on the
\* value the lookup read before the guard). It decides what the key holds next: "keep", "remove",
\* "put" (nv: a replace, or the fill of the reservation) or "unwind" (the closure panicked).
CF(p) ==
    /\ ts[p].pc = "CF"
    /\ LET o == Op(p)
           seen == IF MutCheck THEN ts[p].pre
                   ELSE IF ts[p].rsv THEN None ELSE ent.val[ts[p].e]
           next == CASE o.op = "cmp" -> o.fx[seen]
                     [] o.op = "rpi" -> o.v
                     [] OTHER -> None
           dec == CASE o.op = "cmpx" -> "unwind"
                    [] o.op = "cmp" -> IF next = None THEN (IF seen = None THEN "keep" ELSE "remove")
                                       ELSE "put"
                    [] seen \in o.acc -> IF o.op = "rif" THEN "remove" ELSE "put"
                    [] OTHER -> "keep"
       IN /\ ts' = [ts EXCEPT ![p].saw = seen, ![p].nv = next, ![p].dec = dec,
                              ![p].runs = @ + 1, ![p].pc = "CX"]
          /\ err' = IF ts[p].runs > 0 THEN Fail("closure_twice") ELSE LiveUse(ts[p].e)
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, prot, Thresholds>>

\* The write, still under the guard: the linearization point of a write (the unlink, the replace,
\* the fill of the reservation) and of a decision to keep (then the reservation is given back).
CX(p) ==
    /\ ts[p].pc = "CX"
    /\ LET t == ts[p].t
           h == ts[p].h
           o == ts[p].off
           e == ts[p].e
           op == Op(p).op
           exact == IF ts[p].dec = "unwind" \/ abs[K(p)] = ts[p].saw THEN LiveUse(e)
                    ELSE Fail("cond_exact")
       IN CASE ts[p].dec = "remove" /\ e \in Ents ->
                 \* `remove_where` and compute's removal unlink through `unlink_held` too, so
                 \* they decide on a shrink as RN does.
                 /\ tb' = [tb EXCEPT !.slot[t][h + o] = 0]
                 /\ abs' = [abs EXCEPT ![K(p)] = None]
                 /\ hist' = Append(hist, <<K(p), None>>)
                 /\ count' = count - 1
                 /\ ts' = [AskShrink(p, count - 1, t) EXCEPT ![p].hw.hops = @ \ {o},
                                     ![p].res = IF op = "rif" THEN ts[p].saw ELSE None,
                                     ![p].pc = "CR"]
                 /\ err' = ShrinkCheck(exact, count - 1, t)
                 /\ UNCHANGED ent
            [] ts[p].dec = "put" /\ FreeEnts = {} ->
                 /\ err' = Fail("pool")
                 /\ ts' = Go(p, "done")
                 /\ UNCHANGED <<ent, tb, count, abs, hist>>
            [] ts[p].dec = "put" ->
                 LET n == Min(FreeEnts)
                     replace == e \in Ents
                 \* A replaced entry is unlinked here and retired once the guard is released
                 \* (CT): `e` stays its id until then.
                 IN /\ ent' = Alloc(ent, n, K(p), ts[p].nv)
                    /\ tb' = [tb EXCEPT !.slot[t][h + o] = n]
                    /\ abs' = [abs EXCEPT ![K(p)] = ts[p].nv]
                    /\ hist' = Append(hist, <<K(p), ts[p].nv>>)
                    /\ count' = IF replace THEN count ELSE count + 1
                    /\ ts' = [ts EXCEPT ![p].rsv = FALSE,
                                        ![p].res = IF op = "rpi" THEN ts[p].saw ELSE ts[p].nv,
                                        ![p].pc = "CR"]
                    /\ err' = exact
            [] ts[p].rsv ->
                 /\ tb' = [tb EXCEPT !.slot[t][h + o] = 0]
                 /\ ts' = [ts EXCEPT ![p].hw.hops = @ \ {o}, ![p].rsv = FALSE, ![p].res = None,
                                     ![p].pc = "CR"]
                 /\ err' = exact
                 /\ UNCHANGED <<ent, count, abs, hist>>
            [] OTHER ->
                 /\ ts' = [ts EXCEPT ![p].e = 0,
                                     ![p].res = IF op = "rpi" THEN ts[p].saw ELSE None,
                                     ![p].pc = "CR"]
                 /\ err' = exact
                 /\ UNCHANGED <<ent, tb, count, abs, hist>>
    \* A compute that fills its reservation counts an entry in: one more insert for the work
    \* history (a replace or a removal counts none in).
    /\ work' = IF count' = count + 1 THEN CountedIn(work) ELSE work
    /\ UNCHANGED <<cur, latch, prot, recorded>>

\* Release the home guard, publishing the word as the writer staged it.
CR(p) ==
    /\ ts[p].pc = "CR"
    /\ LET t == ts[p].t
           h == ts[p].h
       IN tb' = [tb EXCEPT !.grd[t][h] = FALSE, !.hops[t][h] = ts[p].hw.hops,
                           !.stamp[t][h] = ts[p].hw.stamp]
    /\ ts' = Go(p, "CT")
    /\ UNCHANGED <<ent, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* Retire the entry a remove unlinked or a replace took out of its slot (a kept entry's id was
\* set to 0 at the write, and a filled reservation had none).
CT(p) ==
    /\ ts[p].pc = "CT"
    /\ LET e == ts[p].e
           gone == ts[p].dec \in {"remove", "put"} /\ e \in Ents
       IN /\ ent' = IF gone THEN [ent EXCEPT !.st[e] = "retired"] ELSE ent
          /\ err' = IF gone /\ ent.st[e] = "retired" THEN Fail("double_retire") ELSE err
    /\ ts' = Go(p, IF ts[p].shr THEN "RQ" ELSE "CA")
    /\ UNCHANGED <<tb, cur, latch, count, abs, hist, prot, Thresholds>>

\* The answer. One that found the key absent (no closure ran) is linearizable: the key was absent
\* at some moment of the call.
CA(p) ==
    /\ ts[p].pc = "CA"
    /\ Finish(p, IF ts[p].dec # "none" \/ SeenDuring(p, K(p), None) THEN err ELSE Fail("lin_cond"))
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, Thresholds>>

\* ---------------------------------------------------------------- iter

T0(p) ==
    /\ ts[p].pc = "T0"
    /\ ts' = [ts EXCEPT ![p].t = cur, ![p].idx = 0, ![p].recent = [o \in Offs |-> 0], ![p].pc = "T1"]
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, err, prot, Thresholds>>

\* The walk met the key of e in a lower slot of e's neighborhood.
MetBefore(p, home, i, e) ==
    \E j \in Max2(home, i - NH + 1)..(i - 1) :
        LET s == ts[p].recent[j % NH] IN s \in Ents /\ ent.key[s] = ent.key[e]

T1(p) ==
    /\ ts[p].pc = "T1"
    /\ LET t == IF Mutation = "iter_index" THEN cur ELSE ts[p].t
           i == ts[p].idx
       IN IF i >= Span(t, tb)
          THEN /\ ts' = Go(p, "T9")
               /\ UNCHANGED <<err, prot>>
          ELSE LET e == tb.slot[t][i]
                   P2 == Protect(prot[p], e)
                   skip == e \in Ents /\ Mutation \notin {"iter_index", "iter_no_recent"}
                           /\ MetBefore(p, Home(ent.key[e], tb.cap[t]), i, e)
                   y == e \in Ents /\ ~skip
               IN /\ prot' = [prot EXCEPT ![p] = P2]
                  /\ err' = IF e \notin Ents \/ e \in P2 THEN err ELSE Fail("uaf")
                  /\ ts' = [ts EXCEPT ![p].idx = i + 1, ![p].recent[i % NH] = e,
                                      ![p].skp = @ \/ skip, ![p].met = @ \/ e = RSV,
                                      ![p].ycnt = IF y THEN [@ EXCEPT ![ent.key[e]] = @ + 1] ELSE @,
                                      ![p].yv = IF y THEN @ \cup {<<ent.key[e], ent.val[e]>>} ELSE @]
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, Thresholds>>

\* Every key present for the whole walk once; nothing never present; none twice.
T9(p) ==
    /\ ts[p].pc = "T9"
    /\ LET once == \A k \in Keys : PresentThroughout(p, k) => ts[p].ycnt[k] = 1
           real == \A kv \in ts[p].yv : SeenDuring(p, kv[1], kv[2])
           norep == \A k \in Keys : ts[p].ycnt[k] <= 1
       IN Finish(p, IF once /\ real /\ norep THEN err ELSE Fail("iter"))
    /\ UNCHANGED <<ent, tb, cur, latch, count, abs, hist, Thresholds>>

\* ---------------------------------------------------------------- resizer

Rz(p) == RzProg[ts[p].j]

\* The resizer goes on with its program; a writer that resized writes again (ret "IW"), and a
\* remove whose shrink is over gives its answer (ret R9 or CA).
Done(p) == IF p = RZ THEN [ts EXCEPT ![p].j = @ + 1, ![p].idx = 0, ![p].pc = "next"]
           ELSE [ts EXCEPT ![p].idx = 0, ![p].pc = ts[p].ret, ![p].ret = "IW"]

Z0(p) ==
    /\ ts[p].pc = "next"
    /\ IF ts[p].j > Len(RzProg)
       THEN /\ ts' = Go(p, "done")
            /\ UNCHANGED latch
       ELSE /\ ~latch
            /\ latch' = TRUE
            \* The resizer's program stands for a request made of the table as it is.
            /\ ts' = [ts EXCEPT ![p].old = cur, ![p].gc = 0, ![p].rk = Rz(p).kind,
                                ![p].rc = Rz(p).cap, ![p].rf = tb.cap[cur], ![p].pc = "Z1"]
    /\ UNCHANGED <<ent, tb, cur, count, abs, hist, err, prot, Thresholds>>

\* Mutation "late_resize" (the code before the fix): a request worked out from a table that has
\* been replaced since is carried out on the current one, so a writer that found no room in a
\* table of c buckets and asks late for 2c replaces a table that has grown past that by a
\* smaller one (NoResizeBackward catches it).
LateResize == Mutation = "late_resize"

\* Under the latch: a request for the capacity the table has, or for a table replaced since, is
\* given up. Then take every home guard of the old table, waiting out each holder (0.1.20:
\* none).
Z1(p) ==
    /\ ts[p].pc = "Z1"
    /\ LET old == ts[p].old
           h == ts[p].gc
       IN CASE ts[p].rk = "resize"
               /\ (ts[p].rc = tb.cap[old] \/ (ts[p].rf # tb.cap[old] /\ ~LateResize)) ->
                 /\ latch' = FALSE
                 /\ ts' = Done(p)
                 /\ UNCHANGED tb
            [] h >= tb.cap[old] \/ (Mutation = "resize_retry" /\ ts[p].rk = "resize") ->
                 /\ ts' = Go(p, IF ts[p].rk = "clear" THEN "ZX" ELSE "ZC")
                 /\ UNCHANGED <<tb, latch>>
            [] tb.grd[old][h] ->
                 /\ UNCHANGED <<tb, ts, latch>>
            [] OTHER ->
                 /\ tb' = [tb EXCEPT !.grd[old][h] = TRUE]
                 /\ ts' = [ts EXCEPT ![p].gc = h + 1]
                 /\ UNCHANGED latch
    /\ UNCHANGED <<ent, cur, count, abs, hist, err, prot, Thresholds>>

Unused == {t \in TIds : tb.st[t] = "unused"}

\* A new, empty table of `cap` buckets.
\* Its shrink word starts at `shrink_at(cap)` (`Table::new`): no failed shrink yet.
Fresh(t, cap) == [tb EXCEPT !.st[t] = "building", !.cap[t] = cap,
                            !.slot[t] = [i \in Idx |-> 0], !.hops[t] = [h \in Homes |-> {}],
                            !.grd[t] = [h \in Homes |-> FALSE], !.stamp[t] = [h \in Homes |-> 0],
                            !.shk[t] = ShrinkAt(cap)]

ZC(p) ==
    /\ ts[p].pc = "ZC"
    /\ IF Unused = {}
       THEN /\ err' = Fail("tables")
            /\ ts' = Go(p, "done")
            /\ UNCHANGED tb
       ELSE /\ tb' = Fresh(Min(Unused), ts[p].rc)
            /\ ts' = [ts EXCEPT ![p].nt = Min(Unused), ![p].idx = 0, ![p].pc = "ZK"]
            /\ UNCHANGED err
    /\ UNCHANGED <<ent, cur, latch, count, abs, hist, prot, Thresholds>>

\* Copy slot idx of the old table into the new one: the first free slot from the entry's home,
\* no displacement; a neighborhood found full doubles the new table and copies again.
ZK(p) ==
    /\ ts[p].pc = "ZK"
    /\ LET old == ts[p].old
           nt == ts[p].nt
           i == ts[p].idx
           e == tb.slot[old][i]
       IN IF i >= Span(old, tb)
          THEN /\ ts' = Go(p, "ZP")
               /\ UNCHANGED <<ent, tb, err, prot, Thresholds>>
          ELSE IF e \notin Ents
          THEN /\ ts' = [ts EXCEPT ![p].idx = i + 1]
               /\ UNCHANGED <<ent, tb, err, prot, Thresholds>>
          ELSE LET h2 == Home(ent.key[e], tb.cap[nt])
                   frees == {x \in h2..(Span(nt, tb) - 1) : tb.slot[nt][x] = 0}
                   x == IF frees = {} THEN -1 ELSE Min(frees)
                   copies == InSlots(nt)
                   fits == x >= 0 /\ x - h2 < NH
               IN /\ prot' = [prot EXCEPT ![p] = Protect(@, e)]
                  /\ IF fits /\ FreeEnts # {}
                     THEN LET c == Min(FreeEnts) IN
                          /\ ent' = Alloc(ent, c, ent.key[e], ent.val[e])
                          /\ tb' = [tb EXCEPT !.slot[nt][x] = c, !.hops[nt][h2] = @ \cup {x - h2}]
                          /\ ts' = [ts EXCEPT ![p].idx = i + 1]
                          /\ UNCHANGED <<err, Thresholds>>
                     ELSE IF ~fits /\ tb.cap[nt] < tb.cap[old]
                     \* A shrink whose copy does not fit is given up (`try_resize`, the `None`
                     \* arm): the copies are freed with the unpublished table, the old table's
                     \* guards are given back (`release_writers`), and its shrink word is lowered
                     \* to half the count, at least 1, and at most its quarter (written while the
                     \* guards are still held, as in the code), the history to half the count.
                     THEN /\ ent' = [ent EXCEPT !.st = [c \in Ents |-> IF c \in copies THEN "free" ELSE @[c]]]
                          /\ tb' = [tb EXCEPT !.st[nt] = "unused", !.grd[old] = [h \in Homes |-> FALSE],
                                              !.shk[old] = Min2(ShrinkAt(tb.cap[old]), Max2(count \div 2, 1))]
                          /\ recorded' = Max2(count \div 2, 1)
                          \* A shrink a worker's remove asked for (ret is its answer, not "IW"):
                          \* its failed copy of `count` entries goes into that worker's work
                          \* history, and `stale` notes a copy at or above what the previous
                          \* failed copy recorded (an ask made before that failure).
                          /\ work' = IF p \in Workers /\ ts[p].ret # "IW"
                                     THEN [work EXCEPT !.first[p] = IF @ = 0 THEN count ELSE @,
                                                       !.sum[p] = @ + count]
                                     ELSE work
                          /\ ts' = [ts EXCEPT ![p].pc = "Z4",
                                              ![p].stale = @ \/ (p \in Workers /\ ts[p].ret # "IW"
                                                                /\ recorded # ShrinkAny
                                                                /\ count >= recorded)]
                          /\ UNCHANGED err
                     ELSE IF FreeEnts = {} \/ 2 * tb.cap[nt] > MaxCap
                     THEN /\ err' = Fail("copy_bound")
                          /\ ts' = Go(p, "done")
                          /\ UNCHANGED <<ent, tb, Thresholds>>
                     ELSE /\ ent' = [ent EXCEPT !.st = [c \in Ents |-> IF c \in copies THEN "free" ELSE @[c]]]
                          /\ tb' = Fresh(nt, 2 * tb.cap[nt])
                          /\ ts' = [ts EXCEPT ![p].idx = 0]
                          /\ UNCHANGED <<err, Thresholds>>
    /\ UNCHANGED <<cur, latch, count, abs, hist>>

\* Publish; the replaced table keeps its guards held. The new table's shrink word is the one it
\* was made with (Fresh): the failed shrinks of the table it replaces are forgotten with it, and so
\* is the history.
\* A request for more buckets than its table had publishes no smaller table than the one it
\* replaces, and a request for fewer no larger one ("backward" otherwise).
ZP(p) ==
    /\ ts[p].pc = "ZP"
    /\ LET was == tb.cap[ts[p].old]
           now == tb.cap[ts[p].nt]
           backward == \/ ts[p].rc > ts[p].rf /\ now < was
                       \/ ts[p].rc < ts[p].rf /\ now > was
       IN err' = IF backward THEN Fail("backward") ELSE err
    /\ tb' = [tb EXCEPT !.st[ts[p].old] = "old", !.st[ts[p].nt] = "current"]
    /\ cur' = ts[p].nt
    /\ recorded' = ShrinkAny
    /\ work' = NoWork      \* the histories start again after a publication
    /\ ts' = Go(p, "Z4")
    /\ UNCHANGED <<ent, latch, count, abs, hist, prot>>

\* Clear: every slot emptied (each key removed as its slot is), bits cleared, count reset, the
\* guards given back.
ZX(p) ==
    /\ ts[p].pc = "ZX"
    /\ LET old == ts[p].old
           i == ts[p].idx
       IN IF i >= Span(old, tb)
          \* The entries a failed shrink lowered the word for are gone: the word is set back to
          \* the table's quarter (before the guards are given back, as in the code), and the
          \* history is erased. "clear_keeps_bound" (the threshold without this reset): the
          \* clear leaves the word as it was.
          THEN /\ tb' = [tb EXCEPT !.hops[old] = [h \in Homes |-> {}],
                                   !.grd[old] = [h \in Homes |-> FALSE],
                                   !.shk[old] = IF Mutation = "clear_keeps_bound" THEN tb.shk[old]
                                                ELSE ShrinkAt(tb.cap[old])]
               /\ count' = 0
               /\ recorded' = ShrinkAny
               /\ work' = NoWork      \* and after a clear
               /\ ts' = Go(p, "Z4")
               /\ UNCHANGED <<ent, abs, hist>>
          ELSE LET e == tb.slot[old][i]
                   k == ent.key[e]
               IN IF e \notin Ents
                  THEN /\ ts' = [ts EXCEPT ![p].idx = i + 1]
                       /\ UNCHANGED <<ent, tb, count, abs, hist, Thresholds>>
                  ELSE /\ tb' = [tb EXCEPT !.slot[old][i] = 0]
                       /\ ent' = [ent EXCEPT !.st[e] = "retired"]
                       /\ abs' = [abs EXCEPT ![k] = None]
                       /\ hist' = Append(hist, <<k, None>>)
                       /\ ts' = [ts EXCEPT ![p].idx = i + 1]
                       /\ UNCHANGED <<count, Thresholds>>
    /\ UNCHANGED <<cur, latch, err, prot>>

Z4(p) ==
    /\ ts[p].pc = "Z4"
    /\ latch' = FALSE
    /\ prot' = [prot EXCEPT ![p] = {}]
    /\ ts' = Done(p)
    /\ UNCHANGED <<ent, tb, cur, count, abs, hist, err, Thresholds>>

\* ---------------------------------------------------------------- spec

Worker(p) ==
    \/ Dispatch(p)
    \/ IW(p) \/ IC(p) \/ IS(p) \/ IU(p) \/ IFr(p) \/ D0(p) \/ D1(p) \/ D2(p)
    \/ M1(p) \/ M2(p) \/ M3(p) \/ M4(p) \/ O1(p) \/ O2(p) \/ O3(p) \/ O4(p)
    \/ IL(p) \/ DL(p) \/ ICnt(p) \/ IR(p) \/ IA(p) \/ NR(p)
    \/ RW(p) \/ RC(p) \/ RS(p) \/ RU(p) \/ RX(p) \/ RB(p) \/ RN(p) \/ RR(p) \/ RT(p) \/ RQ(p)
    \/ R9(p)
    \/ G0(p) \/ G2(p) \/ G3(p) \/ G8(p) \/ G9(p)
    \/ CP(p) \/ CS(p) \/ CU(p) \/ CF(p) \/ CX(p) \/ CR(p) \/ CT(p) \/ CA(p)
    \/ T0(p) \/ T1(p) \/ T9(p)
    \/ Z1(p) \/ ZC(p) \/ ZK(p) \/ ZP(p) \/ ZX(p) \/ Z4(p)

Resizer(p) == Z0(p) \/ Z1(p) \/ ZC(p) \/ ZK(p) \/ ZP(p) \/ ZX(p) \/ Z4(p)

AllDone == \A p \in Procs : ts[p].pc = "done"

Next ==
    \/ \E p \in Workers : Worker(p)
    \/ Resizer(RZ)
    \/ (AllDone /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

FairSpec == Spec /\ (\A p \in Workers : WF_vars(Worker(p))) /\ WF_vars(Resizer(RZ))

\* ---------------------------------------------------------------- properties

NoError == err = "none"

\* The named parts of NoError. Exactness: a conditional insert answers None exactly when it
\* inserted, and a present value it answers is one the key held during the call.
Exactness == err # "insert_exact"
\* Every answer of a lookup and a remove is linearizable.
Linearizable == err \notin {"lin_get", "lin_remove"}
\* No thread reads a node or entry its guard does not protect.
NoUseAfterFree == err # "uaf"
\* A conditional write's closure runs once, on the value the key holds when what it decided is
\* written, and an answer of absence is linearizable.
CondExact == err \notin {"cond_exact", "closure_twice", "lin_cond"}
\* A walk yields every key present throughout once, nothing never present, and no key more
\* often than its lives during the walk.
WalkExact == err # "iter"

\* The abstract map is what a lookup of the current table finds: no entry lost or resurrected.
AbsIsContent == \A k \in Keys : abs[k] = ValIn(cur, k)

\* A key has at most one entry a lookup can find (a moving entry is one entry in two slots).
NoDuplicate == \A k \in Keys : Cardinality(Visible(cur, k)) <= 1

\* No entry in a slot of a table in use is retired.
RetiredUnreachable ==
    \A e \in Ents : ent.st[e] = "retired" =>
        \A t \in TIds : tb.st[t] \in {"current", "old", "building"} => e \notin InSlots(t)

\* A replaced table admits no writer: its home guards stay held.
OldHeld == \A t \in TIds : tb.st[t] = "old" => \A h \in 0..(tb.cap[t] - 1) : tb.grd[t][h]

Quiet == ~latch /\ \A p \in Workers : ts[p].pc \in {"next", "done"}
CountExact == Quiet => count = Cardinality({k \in Keys : ValIn(cur, k) # None})

\* When everything is done, every live entry is in a slot of a table in use, visible there.
NoLeak ==
    AllDone => /\ \A e \in Ents : ent.st[e] = "live" =>
                      \E t \in TIds : tb.st[t] \in {"current", "old"} /\ e \in InSlots(t)
               /\ \A e \in InSlots(cur) : e \in Visible(cur, ent.key[e])

Termination == <>AllDone

\* The shrink threshold (the tables' shrink words, `shrink_at`).
\* NoShrinkRetry: no remove asks for a shrink while the count it leaves is at or above what the
\* last failed shrink since the last publication or clear recorded, so a failed shrink is not
\* asked for again at the population it failed at.
NoShrinkRetry == err # "shrink_retry"
\* ShrinkReset: the current table's shrink word is exactly what the history says, its quarter
\* lowered by the last failed shrink since the last publication or clear, if any: so a
\* publication and a clear erase what a failed shrink wrote, and nothing else lowers it.
ShrinkReset ==
    tb.shk[cur] = IF recorded = ShrinkAny THEN ShrinkAt(tb.cap[cur])
                  ELSE Min2(ShrinkAt(tb.cap[cur]), recorded)
\* ShrinkUnblocked: with no failed shrink since the last publication or clear (after a clear,
\* say), a remove that leaves the map underfull asks for a shrink.
ShrinkUnblocked == err # "shrink_blocked"
\* ShrinkWorkBound: since the last publication or clear, the failed copies of the shrinks each
\* worker's removes asked for add up to less than twice that worker's first failed copy plus
\* twice the entries counted in after it (the bound proved in
\* proofs/lean/Kovan/HopscotchShrinkThreads.lean, `thread_failed_copies_lt_after`).
ShrinkWorkBound ==
    \A q \in Workers : work.sum[q] = 0 \/ work.sum[q] < 2 * work.first[q] + 2 * work.ins[q]

\* No resize publishes a table against the direction it was asked for: a request to grow never
\* makes the table smaller, a request to shrink never larger (a request is given up when the
\* table it was worked out from has been replaced).
NoResizeBackward == err # "backward"

\* ---------------------------------------------------------------- witnesses
NoMove == \A p \in Workers : ts[p].pc # "M3"
NoStampRescan == \A p \in Workers : ~ts[p].rsc
NoResizeWaitsForWriter ==
    ~(ts[RZ].pc = "Z1" /\ ts[RZ].gc < tb.cap[ts[RZ].old] /\ tb.grd[ts[RZ].old][ts[RZ].gc])
NoHeldHomeSkip == \A p \in Workers : ~(ts[p].pc = "D2" /\ ts[p].con)
NoWalkSkip == \A p \in Workers : ~ts[p].skp
NoReservedMeet == \A p \in Workers : ~ts[p].met
\* No worker's failed copy is at or above what the previous failed copy recorded: none ran on
\* an ask made before that failure.
NoStaleShrink == \A q \in Workers : ~ts[q].stale
\* No shrink has been given up since the last publication or clear.
NoShrinkGivenUp == recorded = ShrinkAny
\* No shrink a remove asked for reaches its publication.
NoRemoveShrinkPublished == \A p \in Workers : ~(ts[p].pc = "ZP" /\ ts[p].ret # "IW")
\* No shrink a remove asked for finds more entries, once it holds every guard, than the remove
\* left: an insert that lands between the ask and the copy breaks it.
NoGrowthBeforeShrink ==
    \A p \in Workers : ts[p].pc = "ZC" /\ ts[p].ret # "IW" => count <= ts[p].left
NoResizeWaitsForClosure ==
    ~(ts[RZ].pc = "Z1" /\ ts[RZ].gc < tb.cap[ts[RZ].old] /\ tb.grd[ts[RZ].old][ts[RZ].gc]
      /\ \E p \in Workers : ts[p].pc = "CX" /\ ts[p].t = ts[RZ].old /\ ts[p].h = ts[RZ].gc)
\* No displacement step stands at a slot a compute reserved.
NoReservedPassed ==
    \A p \in Workers : ~(ts[p].pc = "D2" /\ ts[p].from < ts[p].free
                          /\ tb.slot[ts[p].t][ts[p].from] = RSV)
\* No resize request reaches the latch after the table it was worked out from was replaced.
NoLateRequest ==
    \A p \in Procs : ~(ts[p].pc = "Z1" /\ ts[p].rk = "resize" /\ ts[p].rf # tb.cap[ts[p].old])
=============================================================================
