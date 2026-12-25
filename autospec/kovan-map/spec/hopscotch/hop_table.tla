---- MODULE hop_table ----
(***************************************************************************)
(* Replacing and clearing the hopscotch map's table: try_resize and its    *)
(* undo (hopscotch/resize.rs) and clear (hopscotch.rs:479-529).            *)
(***************************************************************************)
EXTENDS hop_move

IsClear(l) == l.op.o = "clear"

\* try_resize returned: a write that landed returns its answer; one that found no room starts
\* again, with the entry it made (hopscotch.rs:383-388).
Returned(p, m, l, g) == IF l.back THEN Again(p, m, l, g) ELSE Finish(p, m, l, g, l.ans)

\* resize.rs:98-104: a resize that finds the latch taken is not done.
ResizeLatch(p) ==
    /\ At(p, "z_latch")
    /\ IF mem.latch THEN Returned(p, mem, L(p), gh)
       ELSE To(p, [mem EXCEPT !.latch = TRUE], L(p), "z_table", gh)

\* hopscotch.rs:481-487: a clear waits for the latch.
ClearLatch(p) ==
    /\ At(p, "c_latch") /\ ~mem.latch
    /\ To(p, [mem EXCEPT !.latch = TRUE], L(p), "z_table", gh)

\* resize.rs:106-114, hopscotch.rs:490: the current table. A resize that finds the capacity asked
\* for already there does nothing, whatever table the request was computed from ("same_table", the
\* suggested fix of D-9: nor does one whose request was computed from another capacity).
ResizeTable(p) ==
    /\ At(p, "z_table")
    /\ LET l == [L(p) EXCEPT !.t = mem.cur, !.i = 0,
                             !.want = IF IsClear(L(p)) THEN 0 ELSE Max2(@, MinCap)]
       IN IF ~IsClear(l) /\ (\/ mem.cap[mem.cur] = l.want \/ PickTab(mem) = 0
                             \/ "same_table" \in Fixed /\ mem.cap[mem.cur] /= l.fcap)
          THEN To(p, mem, l, "z_unlatch", TabLoaded(p))
          ELSE To(p, mem, l, IF "copy_unheld" \in Seeded THEN "z_copy" ELSE "z_hold", TabLoaded(p))

\* resize.rs:32-43, hold_writers: each home's guard in turn, waited for.
HoldHome(p) ==
    /\ At(p, "z_hold")
    /\ LET l == L(p)
           c == mem.ctl[l.t][l.i]
       IN /\ ~c.g
          /\ LET m == PutCtl(mem, l.t, l.i, [c EXCEPT !.g = TRUE]) IN
             IF l.i + 1 < mem.cap[l.t] THEN To(p, m, [l EXCEPT !.i = @ + 1], "z_hold", gh)
             ELSE To(p, m, [l EXCEPT !.i = 0], IF IsClear(l) THEN "c_slot" ELSE "z_copy", gh)

\* resize.rs:57-95, 186-203: the entries of the old table in slot order, each in the first free slot
\* of its neighborhood in the new table: the new table's control words and slots, or a failure.
\* The entries to copy, in slot order (0 and RSV are no entry).
RECURSIVE CopyFrom(_, _, _, _)
CopyFrom(m, old, nt, i) ==
    IF i >= m.cap[old] + N THEN [ok |-> TRUE, m |-> m]
    ELSE LET w == m.slt[old][i] IN
         IF w \in {0, RSV} THEN CopyFrom(m, old, nt, i + 1)
         ELSE LET k == m.nd[w].k
                  h == HashOf(k) % m.cap[nt]
                  os == {o \in Offsets : m.slt[nt][h + o] = 0}
                  n == PickNode(m)
              IN IF os = {} THEN [ok |-> FALSE, m |-> m]
                 ELSE IF n = 0 THEN [ok |-> FALSE, m |-> [m EXCEPT !.cap[nt] = -1]]
                 ELSE LET o == Lowest(os) IN
                      CopyFrom([PutSlot(MakeNode(m, n, k, m.nd[w].v, nt), nt, h + o, n) EXCEPT
                                  !.st[n] = "link", !.ctl[nt][h].hop = @ \cup {o}],
                               old, nt, i + 1)

\* resize.rs:140-155: one attempt to copy into a new table of `want` homes. One step: every home of
\* the old table is held, so no other thread changes a slot of it (GuardExclusive), and the new
\* table is private. An attempt that does not fit drops its table: a shrink is given up, a grow
\* doubles again. A clone that panics undoes the resize (resize.rs:215-230) and ends the call.
Copy(p) ==
    /\ At(p, "z_copy")
    /\ LET l == L(p)
           nt == PickTab(mem)
           m0 == [mem EXCEPT !.cap[nt] = l.want, !.tst[nt] = "priv", !.shk[nt] = ShrinkAt(l.want),
                             !.ctl[nt] = [h \in 0..(l.want - 1) |-> NoCtl],
                             !.slt[nt] = [i \in 0..(l.want + N - 1) |-> 0]]
           r == CopyFrom(m0, l.t, nt, 0)
       IN \/ IF r.ok THEN To(p, r.m, [l EXCEPT !.nt = nt], "z_publish", gh)
             ELSE IF r.m.cap[nt] = -1 THEN OutOfNodes(p, mem, l, gh)
             ELSE IF l.want < mem.cap[l.t] THEN To(p, mem, l, "z_shk", gh)
             ELSE To(p, mem, [l EXCEPT !.want = 2 * @], "z_copy", gh)
          \/ /\ ClonePanics /\ Entries(mem, l.t) /= {}
             /\ IF "no_undo" \in Seeded THEN Finish(p, mem, l, gh, NONE)
                ELSE To(p, mem, [l EXCEPT !.i = 0, !.back = FALSE, !.ans = NONE], "z_give", gh)

\* resize.rs:160-161: the new table is the current one.
Publish(p) ==
    /\ At(p, "z_publish")
    /\ LET l == L(p) IN
       To(p, [mem EXCEPT !.cur = l.nt, !.tst[l.nt] = "live", !.tst[l.t] = "old"], l, "z_retire", gh)

\* resize.rs:165: the old table is retired; its guards stay held.
TableRetire(p) ==
    /\ At(p, "z_retire")
    /\ To(p, [mem EXCEPT !.tst[L(p).t] = "ret"], L(p),
          IF "give_old_back" \in Seeded THEN "z_give" ELSE "z_unlatch", gh)

\* resize.rs:171-176: a shrink that did not fit: the threshold for the next one.
FailedShrink(p) ==
    /\ At(p, "z_shk")
    /\ LET l == L(p) IN
       To(p, [mem EXCEPT !.shk[l.t] = Min2(ShrinkAt(mem.cap[l.t]), Max2(mem.cnt \div 2, 1))],
          [l EXCEPT !.i = 0], "z_give", gh)

\* resize.rs:47-55, 221-227: the homes given back one by one.
GiveHome(p) ==
    /\ At(p, "z_give")
    /\ LET l == L(p)
           m == PutCtl(mem, l.t, l.i, [mem.ctl[l.t][l.i] EXCEPT !.g = FALSE])
       IN IF l.i + 1 < mem.cap[l.t] THEN To(p, m, [l EXCEPT !.i = @ + 1], "z_give", gh)
          ELSE To(p, m, l, "z_unlatch", gh)

\* resize.rs:181, hopscotch.rs:528; the resizer's guard is dropped after it.
Unlatch(p) ==
    /\ At(p, "z_unlatch")
    /\ Returned(p, [mem EXCEPT !.latch = FALSE], L(p), gh)

\* ---------------------------------------------------------------------------
\* clear, hopscotch.rs:498-526, with every home held
\* ---------------------------------------------------------------------------
KeysOfHome(t, h) == {k \in Keys : Home(mem, t, k) = h}

\* The home whose hop bits go after slot l.i: that slot's own (hopscotch.rs:514). "late_bits", the
\* suggested fix of D-13: the home whose neighborhood ends there.
BitsOf(l) == IF "late_bits" \in Fixed THEN l.i + 1 - N ELSE l.i
HasBits(l) == BitsOf(l) \in 0..(mem.cap[l.t] - 1)

\* The next slot, or the end of the loop.
ClearNext(p, m, l, g) ==
    IF l.i + 1 < mem.cap[l.t] + N THEN To(p, m, [l EXCEPT !.i = @ + 1, !.e = 0], "c_slot", g)
    ELSE To(p, m, [l EXCEPT !.e = 0], "c_count", g)

\* hopscotch.rs:499-509: a slot's entry is unlinked (the load and the CAS are one step, see Copy).
ClearSlot(p) ==
    /\ At(p, "c_slot")
    /\ LET l == L(p)
           w == Slot(mem, l.t, l.i)
       IN IF w = 0
          THEN IF HasBits(l) THEN To(p, mem, l, "c_bits", gh) ELSE ClearNext(p, mem, l, gh)
          ELSE To(p, PutSlot(UnlinkMem(mem, w), l.t, l.i, 0), [l EXCEPT !.e = w],
                  "c_retire", DropKeys(Loaded(p, w), {mem.nd[w].k}))

\* hopscotch.rs:511.
ClearRetire(p) ==
    /\ At(p, "c_retire")
    /\ \E moved \in Moves :
          LET l == L(p)
              m == RetireMem(mem, l.e)
              g == RetireGhost(gh, p, mem, l.e, moved)
          IN IF HasBits(l) THEN To(p, m, [l EXCEPT !.e = 0], "c_bits", g)
             ELSE ClearNext(p, m, l, g)

\* hopscotch.rs:514-518: the hop bits of home i. From here a lookup of any key of this home answers
\* that it is absent, although the entries in its further slots are still to be unlinked.
ClearBits(p) ==
    /\ At(p, "c_bits")
    /\ LET l == L(p)
           h == BitsOf(l)
       IN ClearNext(p, PutCtl(mem, l.t, h, [mem.ctl[l.t][h] EXCEPT !.hop = {}]), l,
                    DropKeys(gh, KeysOfHome(l.t, h)))

\* hopscotch.rs:521-526: the count, and the shrink threshold (which only a home guard's holder
\* reads, so one step carries both).
ClearCount(p) ==
    /\ At(p, "c_count")
    /\ LET l == L(p) IN
       To(p, [mem EXCEPT !.cnt = 0, !.shk[l.t] = ShrinkAt(mem.cap[l.t])], [l EXCEPT !.i = 0],
          "z_give", gh)

TableStep(p) ==
    \/ ResizeLatch(p) \/ ClearLatch(p) \/ ResizeTable(p) \/ HoldHome(p) \/ Copy(p) \/ Publish(p)
    \/ TableRetire(p) \/ FailedShrink(p) \/ GiveHome(p) \/ Unlatch(p)
    \/ ClearSlot(p) \/ ClearRetire(p) \/ ClearBits(p) \/ ClearCount(p)

====
