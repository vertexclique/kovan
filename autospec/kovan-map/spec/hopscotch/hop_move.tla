---- MODULE hop_move ----
(***************************************************************************)
(* Displacement: an insert that finds its neighborhood full moves entries  *)
(* of other homes towards a free slot further on (hopscotch/displace.rs:   *)
(* 128-233). The inserting thread holds its own home guard all the while.  *)
(***************************************************************************)
EXTENDS hop_write

\* The attempt ends: no step can free a slot (the table grows, displace.rs:90,
\* hopscotch.rs:383-388), or a step lost a race (displace.rs:89, hopscotch.rs:389-392).
Full(p, m, l, g) ==
    To(p, m, [l EXCEPT !.want = 2 * m.cap[l.t], !.fcap = m.cap[l.t], !.back = TRUE,
                       !.then = "done", !.mw = 0], "h_rel", g)
Contended(p, m, l, g) == To(p, m, [l EXCEPT !.then = "again", !.mw = 0], "h_rel", g)

\* displace.rs:128-141: slot s is free. In the neighborhood it is claimed; else the search for an
\* entry to move there starts N - 1 slots before it (displace.rs:147-152).
Nearer(p, m, l, s, g) ==
    IF s < l.h + N THEN To(p, m, [l EXCEPT !.free = s, !.i = s - l.h, !.mw = 0], "pl_bit", g)
    ELSE To(p, m, [l EXCEPT !.free = s, !.from = s + 1 - N, !.cont = FALSE, !.mw = 0], "m_load", g)

\* displace.rs:129-133: the first slot past the neighborhood that looks free, within reach.
Probe(p) ==
    /\ At(p, "d_probe")
    /\ LET l == L(p)
           at == l.h + l.i
           w == Slot(mem, l.t, at)
           g == Glanced(p)
       IN IF at >= Min2(mem.cap[l.t] + N, l.h + MaxProbe) THEN Full(p, mem, l, gh)
          ELSE IF w = 0 THEN Nearer(p, mem, l, at, g)
          ELSE To(p, mem, [l EXCEPT !.i = @ + 1], "d_probe", g)

\* The next slot before the free one, or the end of the search (displace.rs:151, 176-180).
Next1(p, m, l, g) ==
    IF l.from + 1 < l.free THEN To(p, m, [l EXCEPT !.from = @ + 1, !.mw = 0], "m_load", g)
    ELSE IF l.cont THEN Contended(p, m, l, g) ELSE Full(p, m, l, g)

OwnerOf(m, l) == Home(m, l.t, m.nd[l.mw].k)

\* displace.rs:153-165: the slot's word. No entry (free, or reserved by a compute): it is taken
\* for free ("skip_reserved", the suggested fix of D-10: a reserved slot is passed over, as an entry
\* whose home is held is). An entry that would leave its neighborhood is passed over.
MoveLoad(p) ==
    /\ At(p, "m_load")
    /\ LET l == L(p)
           w == Slot(mem, l.t, l.from)
           g == Loaded(p, w)
           l2 == [l EXCEPT !.mw = w]
       IN IF w = RSV /\ "skip_reserved" \in Fixed THEN Next1(p, mem, [l EXCEPT !.cont = TRUE], g)
          ELSE IF w \in {0, RSV} THEN Nearer(p, mem, l, l.from, g)
          ELSE IF l.free >= OwnerOf(mem, l2) + N /\ "leave_hood" \notin Seeded THEN Next1(p, mem, l, g)
          ELSE To(p, mem, l2, IF "move_unguarded" \in Seeded THEN "m_same" ELSE "m_ctl", g)

\* displace.rs:167-170: the guard of the entry's home, never waited for.
OwnerTest(p, l, c) ==
    IF c.g THEN Next1(p, mem, [l EXCEPT !.cont = TRUE, !.cw = NoCtl], gh)
    ELSE To(p, mem, [l EXCEPT !.cw = c], "m_gcas", gh)
MoveCtl(p) ==
    /\ At(p, "m_ctl")
    /\ OwnerTest(p, L(p), mem.ctl[L(p).t][OwnerOf(mem, L(p))])
MoveGuard(p) ==
    /\ At(p, "m_gcas")
    /\ LET l == L(p)
           o == OwnerOf(mem, l)
           c == mem.ctl[l.t][o]
       IN IF c = l.cw
          THEN To(p, PutCtl(mem, l.t, o, [c EXCEPT !.g = TRUE]),
                  [l EXCEPT !.ow = [c EXCEPT !.g = TRUE], !.cw = NoCtl], "m_same", gh)
          ELSE OwnerTest(p, l, c)

\* displace.rs:204-206: the entry may have left before the guard was taken.
MoveSame(p) ==
    /\ At(p, "m_same")
    /\ LET l == L(p) IN
       IF Slot(mem, l.t, l.from) = l.mw
       THEN To(p, mem, IF "move_unguarded" \in Seeded
                       THEN [l EXCEPT !.ow = mem.ctl[l.t][OwnerOf(mem, l)]] ELSE l, "m_link", gh)
       ELSE To(p, mem, [l EXCEPT !.then = "left"], "m_rel", gh)

\* displace.rs:210-219: the entry linked in the free slot as well.
MoveLink(p) ==
    /\ At(p, "m_link")
    /\ LET l == L(p) IN
       IF Slot(mem, l.t, l.free) = 0
       THEN To(p, PutSlot(mem, l.t, l.free, l.mw), l,
               IF "unlink_before_stamp" \in Seeded THEN "m_free" ELSE "m_stamp", gh)
       ELSE To(p, mem, [l EXCEPT !.then = "lost"], "m_rel", gh)

\* displace.rs:221, publish_moved_in: the new slot's bit and the advanced stamp, in one store.
MoveStamp(p) ==
    /\ At(p, "m_stamp")
    /\ LET l == L(p)
           o == OwnerOf(mem, l)
           c == [l.ow EXCEPT !.hop = @ \cup {l.free - o}, !.s = IF "no_stamp" \in Seeded THEN @ ELSE @ + 1]
       IN To(p, PutCtl(mem, l.t, o, c), [l EXCEPT !.ow = c, !.then = "moved"],
             IF "unlink_before_stamp" \in Seeded THEN "m_rel" ELSE "m_free", gh)

\* displace.rs:227-231: the old slot freed, its bit staged.
MoveFree(p) ==
    /\ At(p, "m_free")
    /\ LET l == L(p) IN
       To(p, PutSlot(mem, l.t, l.from, 0), [l EXCEPT !.ow.hop = @ \ {l.from - OwnerOf(mem, l)}],
          IF "unlink_before_stamp" \in Seeded THEN "m_stamp" ELSE "m_rel", gh)

\* The owner's guard released (table.rs:283-287), and what the step came to (displace.rs:171-174).
MoveRelease(p) ==
    /\ At(p, "m_rel")
    /\ LET l == L(p)
           m == PutCtl(mem, l.t, OwnerOf(mem, l), [l.ow EXCEPT !.g = FALSE])
           l2 == [l EXCEPT !.ow = NoCtl, !.then = ""]
       IN CASE l.then = "moved" -> Nearer(p, m, l2, l.from, gh)
            [] l.then = "left" -> Next1(p, m, [l2 EXCEPT !.cont = TRUE], gh)
            [] OTHER -> Contended(p, m, l2, gh)

MoveStep(p) ==
    \/ Probe(p) \/ MoveLoad(p) \/ MoveCtl(p) \/ MoveGuard(p) \/ MoveSame(p) \/ MoveLink(p)
    \/ MoveStamp(p) \/ MoveFree(p) \/ MoveRelease(p)

====
