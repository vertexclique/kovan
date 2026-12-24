---- MODULE chained_table ----
(***************************************************************************)
(* Replacing the chained map's table: try_resize, clear, and the undo of a *)
(* migration a clone panicked in (hashmap/resize.rs).                      *)
(***************************************************************************)
EXTENDS chained_state

\* resize.rs:45-51: a resize that finds the latch taken is not done; the call returns.
ResizeLatch(p) ==
    /\ At(p, "z_latch")
    /\ IF mem.latch THEN Finish(p, mem, L(p), gh, L(p).ans)
       ELSE To(p, [mem EXCEPT !.latch = TRUE], L(p), "z_table", gh)

\* resize.rs:84-90: a clear waits for the latch.
ClearLatch(p) ==
    /\ At(p, "c_latch") /\ ~mem.latch
    /\ To(p, [mem EXCEPT !.latch = TRUE], L(p), "z_table", gh)

IsClear(l) == l.op.o = "clear"

\* resize.rs:52-59, 91-94: the current table, and a new one of the capacity asked for (a clear: of
\* the same capacity). A resize that finds that capacity already there does nothing, whatever
\* table the request was computed from ("same_table", the suggested fix of D-9: nor does one whose
\* request was computed from another capacity). The new table is private until it is published.
ResizeTable(p) ==
    /\ At(p, "z_table")
    /\ LET l == L(p)
           t == mem.cur
           want == IF IsClear(l) THEN mem.cap[t] ELSE Max2(l.want, MinCap)
           nt == PickTab(mem)
           g == TabLoaded(p)
       IN IF ~IsClear(l) /\ (\/ mem.cap[t] = want \/ nt = 0
                             \/ "same_table" \in Fixed /\ mem.cap[t] /= l.from)
          THEN To(p, mem, l, "z_unlatch", Unpinned(g, p))
          ELSE IF nt = 0 THEN OutOfNodes(p, mem, l, g)
          ELSE To(p, [mem EXCEPT !.cap[nt] = want, !.tst[nt] = "priv", !.cnt[nt] = 0,
                                 !.bkt[nt] = [b \in 0..(want - 1) |-> NullW]],
                  [l EXCEPT !.t = t, !.nt = nt, !.b = 0, !.prev = <<t, 0>>], "z_load", g)

\* resize.rs:135-159: the migration goes on after the link it froze (or found frozen) with word w:
\* to the node w names, else to the next bucket, else to the publication.
Onward(p, m, l, w, g) ==
    LET l2 == [l EXCEPT !.w = NullW] IN
    IF w[1] /= 0 THEN To(p, m, [l2 EXCEPT !.cur = w[1], !.prev = NextOf(w[1])], "z_load", g)
    ELSE IF l.b + 1 < mem.cap[l.t]
    THEN To(p, m, [l2 EXCEPT !.cur = 0, !.b = @ + 1, !.prev = <<l.t, l.b + 1>>], "z_load", g)
    ELSE To(p, m, [l2 EXCEPT !.cur = 0, !.prev = NoLink],
            IF "retire_table_early" \in Seeded THEN "z_retire" ELSE "z_publish", g)

\* resize.rs:138-157: the link l.prev is frozen with word w. When it is the next of a node
\* (l.cur) that is not deleted, the node is copied to the front of its new bucket, which no other
\* thread can see. A clone that panics there unwinds into the undo.
Copied(p, m, l, w, g) ==
    IF l.cur = 0 \/ IsMarked(w) \/ IsClear(l) THEN Onward(p, m, l, w, g)
    ELSE LET n == PickNode(m)
             k == m.nd[l.cur].k
             dst == BucketLink(m, l.nt, k)
         IN \/ IF n = 0 THEN OutOfNodes(p, m, l, g)
               ELSE Onward(p, [Put(MakeNode(m, n, k, m.nd[l.cur].v, l.nt, Get(m, dst)[1]),
                                   dst, W(n, 0)) EXCEPT !.st[n] = "link"],
                           [l EXCEPT !.n = @ + 1], w, g)
            \/ /\ ClonePanics
               /\ IF "no_undo" \in Seeded THEN Finish(p, m, l, g, NONE)
                  ELSE To(p, m, [l EXCEPT !.w = NullW, !.cur = 0, !.b = 0, !.prev = <<l.t, 0>>],
                          "z_undo", g)

\* resize.rs:103-113, freeze: the link's word; a held link is waited for.
FreezeLoad(p) ==
    /\ At(p, "z_load")
    /\ LET l == L(p)
           w == Get(mem, l.prev)
           g == Loaded(p, w[1])
       IN IF \/ IsFrozen(w) \/ "copy_unfrozen" \in Seeded
             \/ "no_tail_freeze" \in Seeded /\ w = NullW
          THEN Copied(p, mem, l, w, g)
          ELSE /\ ~IsHeld(w) \/ "freeze_held" \in Seeded
               /\ To(p, mem, [l EXCEPT !.w = w], "z_cas", g)

\* resize.rs:114-128: the CAS that freezes it; a failure loads again.
FreezeCas(p) ==
    /\ At(p, "z_cas")
    /\ LET l == L(p) IN
       IF Get(mem, l.prev) = l.w
       THEN Copied(p, Put(mem, l.prev, W(l.w[1], l.w[2] + FROZEN)), l, l.w, gh)
       ELSE To(p, mem, [l EXCEPT !.w = NullW], "z_load", gh)

\* resize.rs:72, 164-168: the count of what was copied, and the new table is the current one.
Publish(p) ==
    /\ At(p, "z_publish")
    /\ LET l == L(p)
           n == IF "count_stale" \in Seeded THEN mem.cnt[l.t] ELSE l.n
       IN To(p, [mem EXCEPT !.cur = l.nt, !.cnt[l.nt] = n, !.tst[l.nt] = "live",
                            !.tst[l.t] = IF @ = "ret" THEN @ ELSE "old"],
             l, IF "retire_table_early" \in Seeded THEN "z_unlatch" ELSE "z_retire",
             IF IsClear(l) THEN ClearAbs(gh, p) ELSE gh)

\* resize.rs:172, 75: the old table is retired and the resizer's guard dropped.
TableRetire(p) ==
    /\ At(p, "z_retire")
    /\ LET l == L(p)
           m == [mem EXCEPT !.tst[l.t] = "ret"]
       IN IF "retire_table_early" \in Seeded THEN To(p, m, l, "z_publish", gh)
          ELSE To(p, m, [Blank EXCEPT !.op = l.op, !.ans = l.ans], "z_unlatch", Unpinned(gh, p))

\* resize.rs:76, 96.
Unlatch(p) ==
    /\ At(p, "z_unlatch")
    /\ Finish(p, [mem EXCEPT !.latch = FALSE], L(p), gh, L(p).ans)

\* resize.rs:186-225, Undo: the links frozen so far, a prefix of each chain, are thawed one by one;
\* then the new table and its copies are freed and the latch let go. The load and the CAS of one
\* link are one step: nobody else changes a frozen link while the latch is held.
UndoStep(p) ==
    /\ At(p, "z_undo")
    /\ LET l == L(p)
           w == Get(mem, l.prev)
           thaw == IsFrozen(w)
           m == IF thaw THEN Put(mem, l.prev, W(w[1], w[2] - FROZEN)) ELSE mem
       IN IF thaw /\ w[1] /= 0
          THEN To(p, m, [l EXCEPT !.prev = NextOf(w[1])], "z_undo", Loaded(p, w[1]))
          ELSE IF l.b + 1 < mem.cap[l.t]
          THEN To(p, m, [l EXCEPT !.b = @ + 1, !.prev = <<l.t, l.b + 1>>], "z_undo", gh)
          ELSE LET mine == {n \in NodeIds : m.st[n] = "link" /\ m.nd[n].t = l.nt}
               IN To(p, [m EXCEPT !.st = [n \in NodeIds |-> IF n \in mine THEN "free" ELSE @[n]],
                                  !.nd = [n \in NodeIds |-> IF n \in mine THEN NoNode ELSE @[n]],
                                  !.nxt = [n \in NodeIds |-> IF n \in mine THEN NullW ELSE @[n]],
                                  !.tst[l.nt] = "none", !.cap[l.nt] = 0, !.bkt[l.nt] = <<>>],
                     [Blank EXCEPT !.op = l.op, !.ans = l.ans], "z_unlatch", Unpinned(gh, p))

TableStep(p) ==
    \/ ResizeLatch(p) \/ ClearLatch(p) \/ ResizeTable(p) \/ FreezeLoad(p) \/ FreezeCas(p)
    \/ Publish(p) \/ TableRetire(p) \/ Unlatch(p) \/ UndoStep(p)

====
