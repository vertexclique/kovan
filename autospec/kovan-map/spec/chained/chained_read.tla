---- MODULE chained_read ----
(***************************************************************************)
(* The reads of the chained map: get and contains_key (hashmap/walk.rs:    *)
(* 147-208) and the walk of iter, keys, values (hashmap/iter.rs:127-184).  *)
(* Neither writes anything, waits, or minds a frozen or a held link.       *)
(***************************************************************************)
EXTENDS chained_state

\* ---------------------------------------------------------------------------
\* lookup, walk.rs:147-189
\* ---------------------------------------------------------------------------

\* walk.rs:164-167: at the chain's end the key is absent.
LookAt(p, l, g) ==
    IF l.cur = 0 THEN Answer(p, mem, l, g, NONE, NONE) ELSE To(p, mem, l, "g_next", g)

\* walk.rs:158-159.
LookTable(p) ==
    /\ At(p, "g_table")
    /\ To(p, mem, [L(p) EXCEPT !.t = mem.cur, !.prev = BucketLink(mem, mem.cur, L(p).op.k),
                               !.cur = 0, !.nxt = 0, !.run = 0],
          "g_head", TabLoaded(p))

\* walk.rs:160.
LookHead(p) ==
    /\ At(p, "g_head")
    /\ LET w == Get(mem, L(p).prev) IN
       LookAt(p, [L(p) EXCEPT !.cur = w[1]], Loaded(p, w[1]))

\* walk.rs:169-182: the node's next. Not deleted: the key's node is the answer, any other is
\* stepped over. Deleted: the first node of the run is remembered and the link before it checked.
LookNext(p) ==
    /\ At(p, "g_next")
    /\ LET l == L(p)
           w == mem.nxt[l.cur]
           g == Loaded(p, w[1])
           v == mem.nd[l.cur].v
       IN IF ~IsMarked(w)
          THEN IF mem.nd[l.cur].k = l.op.k THEN Answer(p, mem, l, g, v, v)
               ELSE LookAt(p, [l EXCEPT !.prev = NextOf(l.cur), !.run = 0, !.cur = w[1]], g)
          ELSE IF "no_check" \in Seeded THEN LookAt(p, [l EXCEPT !.cur = w[1]], g)
          ELSE To(p, mem, [l EXCEPT !.run = IF l.run = 0 THEN l.cur ELSE @, !.nxt = w[1]],
                  "g_check", g)

\* walk.rs:183-186, 200-208, still_links: the link before the run still names its first node,
\* unmarked; else the walk starts over under the same guard.
LookCheck(p) ==
    /\ At(p, "g_check")
    /\ LET l == L(p)
           w == Get(mem, l.prev)
           g == Loaded(p, w[1])
       IN IF w[1] = l.run /\ ~IsMarked(w)
          THEN LookAt(p, [l EXCEPT !.cur = l.nxt, !.nxt = 0], g)
          ELSE To(p, mem, [l EXCEPT !.cur = 0, !.nxt = 0, !.run = 0], "g_table", g)

\* ---------------------------------------------------------------------------
\* iter, iter.rs:39-50, 127-184
\* ---------------------------------------------------------------------------
Bump(out, k) == [out EXCEPT ![k] = IF @ >= 2 THEN 2 ELSE @ + 1]
RECURSIVE Yield(_, _)
Yield(out, got) == IF got = <<>> THEN out ELSE Yield(Bump(out, Head(got)[1]), Tail(got))

\* An entry present from the walk's start to its end is yielded once; what is yielded is a value
\* the key held during the walk (iter.rs:33-38).
WalkErr(g, p, out) ==
    IF \A k \in Keys : NONE \notin g.saw[p][k] => out[k] = 1
    THEN g ELSE [g EXCEPT !.err = @ \cup {"walk"}]
YieldErr(g, p, got) ==
    IF \A i \in DOMAIN got : got[i][2] \in g.saw[p][got[i][1]]
    THEN g ELSE [g EXCEPT !.err = @ \cup {"walk"}]

\* iter.rs:156-158, 170-182: the pass over a bucket is complete, its entries are yielded; then the
\* next bucket of the same table, or the end.
PassDone(p, l, g) ==
    LET out == Yield(l.out, l.got)
        g2  == YieldErr(g, p, l.got)
    IN IF l.b + 1 < mem.cap[l.t]
       THEN To(p, mem, [l EXCEPT !.b = @ + 1, !.prev = <<l.t, l.b + 1>>, !.cur = 0, !.nxt = 0,
                                 !.run = 0, !.got = <<>>, !.out = out], "i_head", g2)
       ELSE Finish(p, mem, l, WalkErr(g2, p, out), NONE)

IterAt(p, l, g) == IF l.cur = 0 THEN PassDone(p, l, g) ELSE To(p, mem, l, "i_next", g)

\* iter.rs:40-49: the walk keeps the table that is current here, and its guard, to its end.
IterTable(p) ==
    /\ At(p, "i_table")
    /\ To(p, mem, [L(p) EXCEPT !.t = mem.cur, !.b = 0, !.prev = <<mem.cur, 0>>,
                               !.out = [k \in Keys |-> 0]],
          "i_head", TabLoaded(p))

\* iter.rs:132-136.
IterHead(p) ==
    /\ At(p, "i_head")
    /\ LET w == Get(mem, L(p).prev) IN
       IterAt(p, [L(p) EXCEPT !.cur = w[1]], Loaded(p, w[1]))

\* iter.rs:138-149.
IterNext(p) ==
    /\ At(p, "i_next")
    /\ LET l == L(p)
           w == mem.nxt[l.cur]
           g == Loaded(p, w[1])
           e == <<mem.nd[l.cur].k, mem.nd[l.cur].v>>
           l2 == [l EXCEPT !.prev = NextOf(l.cur), !.run = 0, !.cur = w[1]]
       IN IF ~IsMarked(w)
          THEN IF "yield_in_pass" \in Seeded
               THEN IterAt(p, [l2 EXCEPT !.out = Bump(@, e[1])], g)
               ELSE IterAt(p, [l2 EXCEPT !.got = Append(@, e)], g)
          ELSE To(p, mem, [l EXCEPT !.run = IF l.run = 0 THEN l.cur ELSE @, !.nxt = w[1]],
                  "i_check", g)

\* iter.rs:150-154: a check that fails starts this bucket over, with nothing yielded from it.
IterCheck(p) ==
    /\ At(p, "i_check")
    /\ LET l == L(p)
           w == Get(mem, l.prev)
           g == Loaded(p, w[1])
       IN IF w[1] = l.run /\ ~IsMarked(w)
          THEN IterAt(p, [l EXCEPT !.cur = l.nxt, !.nxt = 0], g)
          ELSE To(p, mem, [l EXCEPT !.prev = <<l.t, l.b>>, !.cur = 0, !.nxt = 0, !.run = 0,
                                    !.got = <<>>], "i_head", g)

ReadStep(p) ==
    \/ LookTable(p) \/ LookHead(p) \/ LookNext(p) \/ LookCheck(p)
    \/ IterTable(p) \/ IterHead(p) \/ IterNext(p) \/ IterCheck(p)

====
