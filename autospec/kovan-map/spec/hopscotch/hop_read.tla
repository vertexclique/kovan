---- MODULE hop_read ----
(***************************************************************************)
(* The reads of the hopscotch map: the lookup of get, contains_key and the *)
(* first look of a claim (hopscotch.rs:212-226, hopscotch/table.rs:565-606)*)
(* and the walk of iter, keys, values (hopscotch/iter.rs). Neither takes a *)
(* guard bit or waits.                                                     *)
(***************************************************************************)
EXTENDS hop_state

\* ---------------------------------------------------------------------------
\* lookup
\* ---------------------------------------------------------------------------

\* The key is in no slot: absent (hopscotch.rs:225). A claim goes on to its write
\* (hopscotch.rs:407-411, 427-431), or starts it again when the look was the one beside a held
\* guard (hopscotch.rs:344-349).
LookMiss(p, l, g) ==
    IF l.op.o = "get" THEN Answer(p, mem, l, g, NONE, NONE) ELSE Again(p, mem, l, g)

\* hopscotch.rs:220: the current table.
LookTable(p) ==
    /\ At(p, "g_table")
    /\ To(p, mem, [L(p) EXCEPT !.t = mem.cur, !.h = Home(mem, mem.cur, L(p).op.k)], "g_ctl",
          TabLoaded(p))

\* The scan of the slots a control word names, lowest offset first (table.rs:585-588, 604).
LookScan(p, l, c, g) ==
    IF c.hop = {} THEN LookMiss(p, l, g)
    ELSE To(p, mem, [l EXCEPT !.cw = c, !.rest = c.hop], "g_slot", g)

\* table.rs:583.
LookCtl(p) ==
    /\ At(p, "g_ctl")
    /\ LookScan(p, L(p), mem.ctl[L(p).t][L(p).h], gh)

\* table.rs:591, 704-715: one slot of the scan.
LookSlot(p) ==
    /\ At(p, "g_slot")
    /\ LET l == L(p)
           o == Lowest(l.rest)
           w == mem.slt[l.t][l.h + o]
           g == Loaded(p, w)
           v == mem.nd[w].v
           rest == l.rest \ {o}
       IN IF w > 0 /\ mem.nd[w].k = l.op.k
          THEN To(p, mem, [l EXCEPT !.e = w, !.rest = {}, !.cw = NoCtl], "g_hit", g)
          ELSE IF rest /= {} THEN To(p, mem, [l EXCEPT !.rest = rest], "g_slot", g)
          ELSE IF "no_second_look" \in Seeded THEN LookMiss(p, l, g)
          ELSE To(p, mem, [l EXCEPT !.rest = {}], "g_again", g)

\* hopscotch.rs:225, 346: the value of the entry found is cloned under the guard.
LookHit(p) ==
    /\ At(p, "g_hit")
    /\ LET v == mem.nd[L(p).e].v IN Answer(p, mem, L(p), gh, v, v)

\* table.rs:600-604: after a miss the control word again: the same stamp: absent; else another
\* scan, by this word.
LookAgain(p) ==
    /\ At(p, "g_again")
    /\ LET l == L(p)
           c == mem.ctl[l.t][l.h]
       IN IF c.s = l.cw.s THEN LookMiss(p, l, gh) ELSE LookScan(p, [l EXCEPT !.cw = NoCtl], c, gh)

\* ---------------------------------------------------------------------------
\* iter, iter.rs:37-52, 112-182
\* ---------------------------------------------------------------------------
Bump(out, k) == [out EXCEPT ![k] = IF @ >= 2 THEN 2 ELSE @ + 1]

\* An entry present from the walk's start to its end is yielded once, and no key twice
\* (iter.rs:27-36).
WalkErr(g, p, out) ==
    IF \A k \in Keys : out[k] <= 1 /\ (NONE \notin g.saw[p][k] => out[k] = 1)
    THEN g ELSE [g EXCEPT !.err = @ \cup {"walk"}]

\* What is yielded is a value the key held during the walk.
YieldErr(g, p, k, v) ==
    IF v \in g.saw[p][k] THEN g ELSE [g EXCEPT !.err = @ \cup {"yield"}]

\* iter.rs:38-51: the walk keeps the table that is current here, and its guard, to its end.
IterTable(p) ==
    /\ At(p, "i_table")
    /\ To(p, mem, [L(p) EXCEPT !.t = mem.cur, !.i = 0, !.out = [k \in Keys |-> 0]], "i_slot",
          TabLoaded(p))

\* iter.rs:160-181: the slots in order, each loaded once; a key met before is passed over. (What
\* the code remembers of the last N entries is, for this test, the keys met: an entry of a key
\* sits in its home's neighborhood only.)
IterSlot(p) ==
    /\ At(p, "i_slot")
    /\ LET l == L(p)
           w == mem.slt[l.t][l.i]
           g == Loaded(p, w)
           k == mem.nd[w].k
           new == w > 0 /\ (k \notin l.met \/ "no_met" \in Seeded)
           l2 == IF new THEN [l EXCEPT !.met = @ \cup {k}, !.out = Bump(@, k)] ELSE l
           g2 == IF new THEN YieldErr(g, p, k, mem.nd[w].v) ELSE g
       IN IF l.i + 1 < mem.cap[l.t] + N THEN To(p, mem, [l2 EXCEPT !.i = @ + 1], "i_slot", g2)
          ELSE Finish(p, mem, l2, WalkErr(g2, p, l2.out), NONE)

ReadStep(p) ==
    \/ LookTable(p) \/ LookCtl(p) \/ LookSlot(p) \/ LookHit(p) \/ LookAgain(p)
    \/ IterTable(p) \/ IterSlot(p)

====
