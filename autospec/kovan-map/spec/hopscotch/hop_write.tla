---- MODULE hop_write ----
(***************************************************************************)
(* The writes of the hopscotch map under a home guard: insert,             *)
(* insert_if_absent, get_or_insert (hopscotch.rs), the conditional writes  *)
(* (hopscotch/conditional.rs), the claim of a slot (hopscotch/displace.rs: *)
(* 28-123) and the home guard itself (hopscotch/table.rs:232-288, 516-563).*)
(* Displacement is hop_move.tla.                                           *)
(***************************************************************************)
EXTENDS hop_state

Claims == {"claim", "goi"}                       \* insert_if_absent, get_or_insert
Vacants == {"remove", "remove_if", "replace_if"} \* the calls an empty home answers (`vacant_answers`)

Slot(m, t, i) == m.slt[t][i]
PutSlot(m, t, i, w) == [m EXCEPT !.slt[t][i] = w]
PutCtl(m, t, h, c) == [m EXCEPT !.ctl[t][h] = c]
Entries(m, t) == {m.slt[t][i] : i \in Slots(m, t)} \ {0, RSV}

\* ---------------------------------------------------------------------------
\* The home guard: home_of, hopscotch.rs:253-272; home_guard_unless, table.rs:529-563
\* ---------------------------------------------------------------------------

\* hopscotch.rs:197-201: no guard held; the latch is loaded until it is free.
WriteWait(p) ==
    /\ At(p, "w_wait") /\ ~mem.latch
    /\ To(p, mem, L(p), "h_table", gh)

\* hopscotch.rs:259.
HomeTable(p) ==
    /\ At(p, "h_table")
    /\ To(p, mem, [L(p) EXCEPT !.t = mem.cur, !.h = Home(mem, mem.cur, L(p).op.k)], "h_latch",
          TabLoaded(p))

\* hopscotch.rs:262: a resize or a clear in flight sends the call back to wait. (The table
\* is loaded first: a table replaced before that load is never the one whose guard is taken, and
\* one replaced after it keeps its guards.)
HomeLatch(p) ==
    /\ At(p, "h_latch")
    /\ IF mem.latch THEN Again(p, mem, L(p), gh)
       ELSE To(p, mem, L(p), "h_ctl", gh)

\* table.rs:540-542 and hopscotch.rs:265-271: the word c refuses the call (an empty home answers a
\* remove or a replace; a held guard: a claim looks the key up without it, any other call starts
\* again), or the call tries to take the guard.
HomeTest(p, l, c) ==
    IF l.op.o \in Vacants /\ c.hop = {} THEN Answer(p, mem, l, gh, NONE, NONE)
    ELSE IF c.g
    THEN IF l.op.o \in Claims THEN To(p, mem, l, "g_ctl", gh) ELSE Again(p, mem, l, gh)
    ELSE To(p, mem, [l EXCEPT !.cw = c], "h_cas", gh)

\* table.rs:538.
HomeCtl(p) ==
    /\ At(p, "h_ctl")
    /\ HomeTest(p, L(p), mem.ctl[L(p).t][L(p).h])

\* table.rs:547-560: the compare-exchange that sets the guard bit; a failure tests the word it
\* returned. (A weak compare-exchange may also fail for no reason: it tries again.)
HomeCas(p) ==
    /\ At(p, "h_cas")
    /\ LET l == L(p)
           c == mem.ctl[l.t][l.h]
       IN IF c = l.cw
          THEN To(p, PutCtl(mem, l.t, l.h, [c EXCEPT !.g = TRUE]),
                  [l EXCEPT !.hw = [c EXCEPT !.g = TRUE], !.cw = NoCtl], "h_scan", gh)
          ELSE HomeTest(p, l, c)

\* HomeGuard::drop, table.rs:283-287: the word as the holder has it, without the guard bit.
Release(m, l) == PutCtl(m, l.t, l.h, [l.hw EXCEPT !.g = FALSE])
Unheld(l) == [l EXCEPT !.hw = NoCtl]

\* ---------------------------------------------------------------------------
\* The scan under the guard: find_held, table.rs:634-658
\* ---------------------------------------------------------------------------
KeySlots(m, l) == {o \in l.hw.hop : LET w == Slot(m, l.t, l.h + o) IN w > 0 /\ m.nd[w].k = l.op.k}

\* The slots the held home's bits name are loaded one after the other, unprotected. They are one
\* step here: no other thread writes them while the guard is held (GuardExclusive checks that).
\* insert, claim: displace.rs:39-50. remove, remove_if: conditional.rs:330-331. replace_if: 134.
\* compute: 223-225.
HomeScan(p) ==
    /\ At(p, "h_scan")
    /\ LET l == L(p)
           os == KeySlots(mem, l)
           o == Lowest(os)
           e == Slot(mem, l.t, l.h + o)
           v == mem.nd[e].v
           l2 == [l EXCEPT !.e = e, !.i = o]
           fresh == LET n == IF l.new /= 0 THEN l.new ELSE PickNode(mem) IN
                    IF n = 0 THEN OutOfNodes(p, mem, l, gh)      \* displace.rs:58, into_entry
                    ELSE To(p, MakeNode(mem, n, l.op.k, l.op.v, l.t),
                            [l EXCEPT !.new = n, !.i = 0,
                                      !.gap = IF l.new = 0 THEN gh.ahead[p] ELSE @],
                            "pl_look", gh)
       IN IF os = {}
          THEN CASE l.op.o \in {"insert"} \cup Claims -> fresh
                 [] l.op.o = "compute" -> To(p, mem, [l EXCEPT !.i = 0], "pl_look", gh)
                 [] OTHER -> To(p, mem, [l EXCEPT !.then = "done"], "h_rel",
                                Lin(gh, gh.abs[l.op.k] = NONE))
          ELSE IF l.op.o \in Claims                                \* InsertResult::Exists
          THEN To(p, mem, [l EXCEPT !.ans = v, !.then = "done"], "h_rel",
                  Lin(gh, gh.abs[l.op.k] = v))
          ELSE To(p, mem, l2, "held", gh)

\* The release, and where the call goes on.
HomeRelease(p) ==
    /\ At(p, "h_rel")
    /\ LET l == Unheld(L(p))
           m == Release(mem, L(p))
       IN CASE l.then = "done" -> WriteDone(p, m, l, gh)
            [] l.then = "again" -> Again(p, m, l, gh)
            [] OTHER -> To(p, m, l, l.then, gh)

\* ---------------------------------------------------------------------------
\* The key is present, under the guard
\* ---------------------------------------------------------------------------
Seen(l) == mem.nd[l.e].v

\* conditional.rs:140-142, 332-334: the predicate refuses: the guard's release is the only write.
HeldRefuse(p) ==
    /\ At(p, "held")
    /\ LET l == L(p) IN
       /\ l.op.o \in {"remove_if", "replace_if"}
       /\ Finish(p, Release(mem, l), l, Lin(gh, gh.abs[l.op.k] = Seen(l)),
                 IF l.op.o = "replace_if" THEN Seen(l) ELSE NONE)

\* replace_held, table.rs:680: an insert, an accepted replace_if, a compute that answered a value.
\* One store puts the new entry in the slot.
HeldReplace(p) ==
    /\ At(p, "held")
    /\ LET l == L(p)
           n == IF l.new /= 0 THEN l.new ELSE PickNode(mem)
       IN /\ l.op.o \in {"insert", "replace_if", "compute"}
          /\ IF n = 0 THEN OutOfNodes(p, mem, l, gh)
             ELSE To(p, [PutSlot(MakeNode(UnlinkMem(mem, l.e), n, l.op.k, l.op.v, l.t),
                                 l.t, l.h + l.i, n) EXCEPT !.st[n] = "link"],
                     [l EXCEPT !.new = 0, !.ans = IF l.op.o = "compute" THEN l.op.v ELSE Seen(l)],
                     "p_retire", SetAbs(gh, p, l.op.k, Seen(l), l.op.v))

\* table.rs:684: the old entry is retired under the home guard.
ReplaceRetire(p) ==
    /\ At(p, "p_retire")
    /\ \E moved \in Moves :
          To(p, RetireMem(mem, L(p).e), [L(p) EXCEPT !.e = 0, !.then = "done"], "h_rel",
             RetireGhost(gh, p, mem, L(p).e, moved))

\* unlink_held, hopscotch.rs:298-301: a remove, an accepted remove_if, a compute that answered None.
HeldUnlink(p) ==
    /\ At(p, "held")
    /\ LET l == L(p)
           staged == [l EXCEPT !.hw.hop = @ \ {l.i}]
       IN /\ l.op.o \in {"remove", "remove_if", "compute"}
          /\ To(p, PutSlot(UnlinkMem(mem, l.e), l.t, l.h + l.i, 0),
                [staged EXCEPT !.ans = IF l.op.o = "compute" THEN NONE ELSE Seen(l)],
                "u_count",
                SetAbs(gh, p, l.op.k, Seen(l), NONE))

\* Seeded "retire_in_slot": the entry is retired while it is still in its slot.
RetireEarly(p) ==
    /\ At(p, "held") /\ "retire_in_slot" \in Seeded /\ mem.st[L(p).e] = "link"
    /\ To(p, RetireMem(mem, L(p).e), L(p), "held", RetireGhost(gh, p, mem, L(p).e, FALSE))

\* hopscotch.rs:308-313: counted out before the release; under `shrink_at`, half the capacity is
\* asked for.
CountOut(p) ==
    /\ At(p, "u_count")
    /\ LET l == L(p)
           c == mem.cnt - 1
           cap == mem.cap[l.t]
       IN To(p, [mem EXCEPT !.cnt = c],
             [l EXCEPT !.want = IF c < mem.shk[l.t] THEN cap \div 2 ELSE 0,
                       !.fcap = IF c < mem.shk[l.t] THEN cap ELSE 0,
                       !.then = "u_retire"],
             "h_rel", gh)

\* conditional.rs:249, 342: the entry is retired after the release.
UnlinkRetire(p) ==
    /\ At(p, "u_retire")
    /\ \E moved \in Moves :
          WriteDone(p, RetireMem(mem, L(p).e), L(p), RetireGhost(gh, p, mem, L(p).e, moved))

\* ---------------------------------------------------------------------------
\* The key is absent: a slot for it. place, displace.rs:71-92; link_in, 102-123
\* ---------------------------------------------------------------------------
IsCompute(l) == l.op.o = "compute"

\* displace.rs:79-84: the first slot of the neighborhood that looks free; none: displacement.
PlaceLook(p) ==
    /\ At(p, "pl_look")
    /\ LET l == L(p)
           w == Slot(mem, l.t, l.h + l.i)
           g == Glanced(p)
       IN IF w = 0 THEN To(p, mem, l, "pl_bit", g)
          ELSE IF l.i + 1 < N THEN To(p, mem, [l EXCEPT !.i = @ + 1], "pl_look", g)
          ELSE To(p, mem, [l EXCEPT !.i = N], "d_probe", g)

\* displace.rs:109, publish_linked: the slot's hop bit is stored before the link.
PlaceBit(p) ==
    /\ At(p, "pl_bit")
    /\ LET l == L(p)
           c == [l.hw EXCEPT !.hop = @ \cup {l.i}]
       IN IF "bit_after_link" \in Seeded THEN To(p, mem, [l EXCEPT !.hw = c], "pl_cas", gh)
          ELSE To(p, PutCtl(mem, l.t, l.h, c), [l EXCEPT !.hw = c], "pl_cas", gh)

\* displace.rs:112-118: the CAS from free to the entry, the write of an insert; a compute reserves
\* the slot with it and its closure is still to run.
PlaceCas(p) ==
    /\ At(p, "pl_cas")
    /\ LET l == L(p)
           at == l.h + l.i
       IN IF Slot(mem, l.t, at) /= 0 THEN To(p, mem, l, "pl_back", gh)
          ELSE IF IsCompute(l) THEN To(p, PutSlot(mem, l.t, at, RSV), l, "reserved", gh)
          ELSE To(p, [PutSlot(mem, l.t, at, l.new) EXCEPT !.st[l.new] = "link"],
                  [l EXCEPT !.e = l.new, !.new = 0, !.ans = IF l.op.o = "goi" THEN l.op.v ELSE NONE,
                            !.then = IF "count_late" \in Seeded THEN "count_late" ELSE ""],
                  IF "count_late" \in Seeded THEN "h_rel" ELSE "count_in",
                  SetAbs(gh, p, l.op.k, NONE, l.op.v))

\* displace.rs:119-121, retract_linked: the slot was taken: the bit is taken back. In the loop of
\* `place` the next slot is looked at; after a displacement the attempt has failed.
PlaceBack(p) ==
    /\ At(p, "pl_back")
    /\ LET l == L(p)
           c == [l.hw EXCEPT !.hop = @ \ {l.i}]
           m == PutCtl(mem, l.t, l.h, c)
           l2 == [l EXCEPT !.hw = c]
       IN IF l.free /= 0 THEN To(p, m, [l2 EXCEPT !.then = "again"], "h_rel", gh)
          ELSE IF l.i + 1 < N THEN To(p, m, [l2 EXCEPT !.i = @ + 1], "pl_look", gh)
          ELSE To(p, m, [l2 EXCEPT !.i = N], "d_probe", gh)

\* hopscotch.rs:279-282, 356: counted in before the release; an overfull table asks for twice its
\* capacity.
CountIn(p) ==
    /\ At(p, "count_in")
    /\ LET l == L(p)
           c == mem.cnt + 1
           cap == mem.cap[l.t]
           grow == Overfull(c, cap)
       IN To(p, [mem EXCEPT !.cnt = c],
             [l EXCEPT !.want = IF grow THEN 2 * cap ELSE 0, !.fcap = IF grow THEN cap ELSE 0,
                       !.then = IF l.op.o = "goi" THEN "readown" ELSE "done"], "h_rel", gh)

\* Seeded "count_late": an insert is counted after it released its home guard.
CountLate(p) ==
    /\ At(p, "count_late")
    /\ Finish(p, [mem EXCEPT !.cnt = @ + 1], L(p), gh, L(p).ans)

\* hopscotch.rs:374, get_or_insert only: V::clone reads the entry just linked, after the release. A
\* clone that panics ends the call; the entry is counted.
ReadOwn(p) ==
    /\ At(p, "readown")
    /\ \/ WriteDone(p, mem, L(p), gh)
       \/ ClonePanics /\ Finish(p, mem, L(p), gh, NONE)

\* ---------------------------------------------------------------------------
\* A compute of an absent key, its slot reserved: conditional.rs:284-289, 356-385
\* ---------------------------------------------------------------------------

\* The closure answered a value: a store fills the slot.
ReservedFill(p) ==
    /\ At(p, "reserved")
    /\ LET l == L(p)
           n == PickNode(mem)
       IN IF n = 0 THEN OutOfNodes(p, mem, l, gh)
          ELSE To(p, [PutSlot(MakeNode(mem, n, l.op.k, l.op.v, l.t), l.t, l.h + l.i, n)
                        EXCEPT !.st[n] = "link"],
                  [l EXCEPT !.e = n, !.ans = l.op.v], "count_in",
                  SetAbs(gh, p, l.op.k, NONE, l.op.v))

\* The closure answered None (or unwound): the slot is freed, its bit goes with the release.
ReservedDrop(p) ==
    /\ At(p, "reserved")
    /\ LET l == L(p) IN
       To(p, PutSlot(mem, l.t, l.h + l.i, 0), [l EXCEPT !.hw.hop = @ \ {l.i}, !.then = "done"],
          "h_rel", Lin(gh, gh.abs[l.op.k] = NONE))

WriteStep(p) ==
    \/ WriteWait(p) \/ HomeTable(p) \/ HomeLatch(p) \/ HomeCtl(p) \/ HomeCas(p) \/ HomeScan(p)
    \/ HomeRelease(p) \/ HeldRefuse(p) \/ HeldReplace(p) \/ ReplaceRetire(p) \/ HeldUnlink(p)
    \/ RetireEarly(p) \/ CountOut(p) \/ UnlinkRetire(p) \/ PlaceLook(p) \/ PlaceBit(p) \/ PlaceCas(p)
    \/ PlaceBack(p) \/ CountIn(p) \/ CountLate(p) \/ ReadOwn(p) \/ ReservedFill(p) \/ ReservedDrop(p)

====
