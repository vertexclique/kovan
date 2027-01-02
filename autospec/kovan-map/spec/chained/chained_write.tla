---- MODULE chained_write ----
(***************************************************************************)
(* The writes of the chained map: the writers' walk (hashmap/walk.rs:60-142)*)
(* and insert, insert_if_absent, get_or_insert, remove (hashmap.rs), and   *)
(* the conditional writes (hashmap/conditional.rs).                        *)
(***************************************************************************)
EXTENDS chained_state

\* ---------------------------------------------------------------------------
\* Where a call goes on
\* ---------------------------------------------------------------------------

\* A resize is asked for with the guard dropped (hashmap.rs:468-469, conditional.rs:321-322).
AskResize(p, m, l, g) ==
    To(p, m, [Blank EXCEPT !.op = l.op, !.want = l.want, !.from = l.from, !.ans = l.ans],
       "z_latch", Unpinned(g, p))

\* The end of a write: the resize it asks for, or the return.
WriteDone(p, m, l, g) ==
    IF l.want /= 0 THEN AskResize(p, m, l, g) ELSE Finish(p, m, l, g, l.ans)

\* Found::Frozen: the cleanup walk ends there (walk.rs:130-134); a write drops its guard and waits
\* for the resizer (hashmap.rs:287-290, 379-382; conditional.rs:121-125, 208-211, 278-282).
MeetFrozen(p, l, g) ==
    IF l.clean THEN WriteDone(p, mem, l, g) ELSE Retry(p, mem, l, "wait", g)

\* Pending::into_node (hashmap.rs:142-150): the node of this call, made by the first attempt that
\* needs it, its next set to `next`.
Build(p, m, l, next, lab, g) ==
    LET n == IF l.new /= 0 THEN l.new ELSE PickNode(m) IN
    IF n = 0 THEN OutOfNodes(p, m, l, g)
    ELSE To(p, MakeNode(m, n, l.op.k, l.op.v, l.t, next),
            [l EXCEPT !.new = n, !.gap = IF l.new = 0 THEN g.ahead[p] ELSE @], lab, g)

\* Found::Miss: l.prev is the chain's last link (walk.rs:86-88).
Miss(p, m, l, g) ==
    IF l.clean THEN WriteDone(p, m, l, g)
    ELSE CASE l.op.o = "goi" /\ "clone_first" \in Fixed -> Build(p, m, l, 0, "clone", g)
           [] l.op.o \in {"insert", "claim", "goi"} -> Build(p, m, l, 0, "link", g)
           [] l.op.o = "compute" -> To(p, m, l, "hold", g)
           [] OTHER -> Answer(p, m, l, g, NONE, NONE)     \* conditional.rs:126, 283

\* Found::Hit: l.cur is the key's node, l.nxt its successor (walk.rs:121-123).
Hit(p, l, g) ==
    IF l.clean THEN WriteDone(p, mem, l, g)
    ELSE CASE l.op.o = "insert" -> Build(p, mem, l, l.nxt, "mark_rep", g)       \* hashmap.rs:317-318
           [] l.op.o \in {"claim", "goi"} ->                                    \* hashmap.rs:384
                 Answer(p, mem, l, g, mem.nd[l.cur].v, mem.nd[l.cur].v)
           [] l.op.o = "remove" -> To(p, mem, l, "mark_rem", g)
           [] OTHER -> To(p, mem, l, "hold", g)

\* The walk steps to l.cur (walk.rs:85-88).
Arrive(p, m, l, g) == IF l.cur = 0 THEN Miss(p, m, l, g) ELSE To(p, m, l, "f_next", g)

\* ---------------------------------------------------------------------------
\* The writers' walk: find, walk.rs:60-128
\* ---------------------------------------------------------------------------

\* resize.rs:36-40: the latch is loaded until it is free, with no guard held.
WaitForResize(p) ==
    /\ At(p, "wait") /\ ~mem.latch
    /\ To(p, mem, L(p), "f_table", gh)

\* walk.rs:72-73: the current table, the key's bucket.
FindTable(p) ==
    /\ At(p, "f_table")
    /\ To(p, mem, [L(p) EXCEPT !.t = mem.cur, !.prev = BucketLink(mem, mem.cur, L(p).op.k),
                               !.cur = 0, !.nxt = 0],
          "f_head", TabLoaded(p))

\* walk.rs:75-84: the head's word; a held link is walked through.
FindHead(p) ==
    /\ At(p, "f_head")
    /\ LET l == L(p)
           w == Get(mem, l.prev)
           g == Loaded(p, w[1])
       IN IF IsFrozen(w) THEN MeetFrozen(p, l, g)
          ELSE Arrive(p, mem, [l EXCEPT !.cur = w[1]], g)

\* walk.rs:90-95, 119-125: the node's next; deleted: snip it; the key's: stop; else step.
FindNext(p) ==
    /\ At(p, "f_next")
    /\ LET l == L(p)
           w == mem.nxt[l.cur]
           g == Loaded(p, w[1])
       IN IF IsFrozen(w) THEN MeetFrozen(p, l, g)
          ELSE IF IsMarked(w) THEN To(p, mem, [l EXCEPT !.nxt = w[1]], "f_snip", g)
          ELSE IF mem.nd[l.cur].k = l.op.k THEN Hit(p, [l EXCEPT !.nxt = w[1]], g)
          ELSE Arrive(p, mem, [l EXCEPT !.prev = NextOf(l.cur), !.cur = w[1]], g)

\* walk.rs:99-111: the snip; a failure starts the walk over under the same guard.
FindSnip(p) ==
    /\ At(p, "f_snip")
    /\ LET l == L(p) IN
       IF Get(mem, l.prev) = W(l.cur, 0)
       THEN To(p, [Put(mem, l.prev, W(l.nxt, 0)) EXCEPT !.st[l.cur] = Unlinked(@)], l, "f_retire", gh)
       ELSE To(p, mem, [l EXCEPT !.cur = 0, !.nxt = 0], "f_table", gh)

\* walk.rs:115-117: the thread that unlinked the node retires it, and steps to the successor the
\* marked word named, with no load.
FindRetire(p) ==
    /\ At(p, "f_retire")
    /\ \E moved \in Moves :
          LET l == L(p) IN
          Arrive(p, RetireMem(mem, l.cur), [l EXCEPT !.cur = l.nxt, !.nxt = 0],
                 RetireGhost(gh, p, mem, l.cur, moved))

\* ---------------------------------------------------------------------------
\* A new key: insert (hashmap.rs:291-310), claim (hashmap.rs:385-407)
\* ---------------------------------------------------------------------------

\* The CAS of the chain's last link from null to the node: the write.
Link(p) ==
    /\ At(p, "link")
    /\ LET l == L(p)
           w == Get(mem, l.prev)
           free == CASE "link_over_held" \in Seeded -> w[1] = 0 /\ w[2] \in {0, HELD}
                     [] "link_over_frozen" \in Seeded -> w[1] = 0 /\ w[2] \in {0, FROZEN}
                     [] OTHER -> w = NullW
       IN IF free
          THEN LET m == [Put(mem, l.prev, W(l.new, 0)) EXCEPT !.st[l.new] = "link"]
                   g == SetAbs(gh, p, l.op.k, NONE, l.op.v)
               IN IF l.op.o = "goi" /\ "clone_first" \notin Fixed
                  THEN To(p, m, [l EXCEPT !.ans = l.op.v], "readown", g)
                  ELSE To(p, m, [l EXCEPT !.new = 0],
                          IF "revalidate" \in Seeded THEN "reval" ELSE "count_in", g)
          ELSE Retry(p, mem, l, "f_table", gh)

\* Seeded "revalidate" (0.1.20's protocol): an insert that landed looks whether its table was
\* replaced since, and then starts over.
Revalidate(p) ==
    /\ At(p, "reval")
    /\ IF mem.cur = L(p).t THEN To(p, mem, L(p), "count_in", TabLoaded(p))
       ELSE Retry(p, mem, L(p), "f_table", gh)

\* hashmap.rs:396-398, get_or_insert only: V::clone reads the value of the node just linked. A
\* clone that panics ends the call here, before the entry is counted.
ReadOwn(p) ==
    /\ At(p, "readown")
    /\ \/ To(p, mem, [L(p) EXCEPT !.new = 0, !.gap = FALSE], "count_in", gh)
       \/ /\ ClonePanics
          /\ Finish(p, mem, [L(p) EXCEPT !.new = 0], gh, NONE)

\* The suggested fix of D-1 and D-2: get_or_insert clones its answer from its own value before the
\* link (here once an attempt). A clone that panics ends the call with nothing linked.
CloneFirst(p) ==
    /\ At(p, "clone")
    /\ \/ To(p, mem, [L(p) EXCEPT !.ans = L(p).op.v], "link", gh)
       \/ /\ ClonePanics
          /\ Finish(p, mem, L(p), gh, NONE)

\* hashmap.rs:463-471, landed: counted in the table it landed in; an overfull table asks for a
\* resize to twice that table's capacity.
CountIn(p) ==
    /\ At(p, "count_in")
    /\ LET l == L(p)
           c == mem.cnt[l.t] + 1
           cap == mem.cap[l.t]
       IN WriteDone(p, [mem EXCEPT !.cnt[l.t] = c],
                    IF Overfull(c, cap) THEN [l EXCEPT !.want = 2 * cap, !.from = cap] ELSE l, gh)

\* ---------------------------------------------------------------------------
\* A present key: insert's replace (hashmap.rs:311-337), remove (conditional.rs:298-325)
\* ---------------------------------------------------------------------------

\* hashmap.rs:321-331: one CAS deletes the old node and names the new one.
MarkReplace(p) ==
    /\ At(p, "mark_rep")
    /\ LET l == L(p)
           old == mem.nd[l.cur].v
       IN IF mem.nxt[l.cur] = W(l.nxt, 0)
          THEN To(p, [mem EXCEPT !.nxt[l.cur] = W(l.new, MARK), !.st[l.new] = "link"],
                  [l EXCEPT !.nxt = l.new, !.new = 0, !.kn = l.cur, !.ans = old],
                  "unlink", SetAbs(gh, p, l.op.k, old, l.op.v))
          ELSE Retry(p, mem, l, "f_table", gh)

\* conditional.rs:300-316: the CAS that marks the node, keeping its successor.
MarkRemove(p) ==
    /\ At(p, "mark_rem")
    /\ LET l == L(p)
           old == mem.nd[l.cur].v
           w == mem.nxt[l.cur]
           ok == IF "mark_over_held" \in Seeded THEN w[1] = l.nxt /\ w[2] \in {0, HELD}
                 ELSE w = W(l.nxt, 0)
       IN IF ok
          THEN To(p, [mem EXCEPT !.nxt[l.cur] = W(l.nxt, MARK)], [l EXCEPT !.ans = old],
                  IF "retire_early" \in Seeded THEN "u_early" ELSE "count_out",
                  SetAbs(gh, p, l.op.k, old, NONE))
          ELSE Retry(p, mem, l, "f_table", gh)

\* conditional.rs:332-338, count_out: an underfull table asks for half its capacity.
CountOut(p) ==
    /\ At(p, "count_out")
    /\ LET l == L(p)
           c == mem.cnt[l.t] - 1
           cap == mem.cap[l.t]
       IN To(p, [mem EXCEPT !.cnt[l.t] = c],
             IF Underfull(c, cap) THEN [l EXCEPT !.want = cap \div 2, !.from = cap] ELSE l,
             "unlink", gh)

\* hashmap.rs:490-508, unlink: the CAS of the link that named the node; when it fails, one more
\* walk unlinks the node (or meets a frozen link).
Unlink(p) ==
    /\ At(p, "unlink")
    /\ LET l == L(p) IN
       IF Get(mem, l.prev) = W(l.cur, 0)
       THEN To(p, [Put(mem, l.prev, W(l.nxt, 0)) EXCEPT !.st[l.cur] = Unlinked(@)], l, "u_retire", gh)
       ELSE IF "no_cleanup" \in Seeded THEN WriteDone(p, mem, l, gh)
       ELSE IF "retire_both" \in Seeded THEN To(p, mem, l, "u_retire", gh)
       ELSE To(p, mem, [l EXCEPT !.clean = TRUE], "f_table", gh)

\* hashmap.rs:505.
UnlinkRetire(p) ==
    /\ At(p, "u_retire")
    /\ \E moved \in Moves :
          WriteDone(p, RetireMem(mem, L(p).cur), L(p), RetireGhost(gh, p, mem, L(p).cur, moved))

\* Seeded "retire_early": the node retired between its mark and its unlink.
RetireEarly(p) ==
    /\ At(p, "u_early")
    /\ To(p, RetireMem(mem, L(p).cur), L(p), "count_out", RetireGhost(gh, p, mem, L(p).cur, FALSE))

\* ---------------------------------------------------------------------------
\* The conditional writes: remove_if, replace_if, compute (conditional.rs)
\* ---------------------------------------------------------------------------
HoldLink(l) == IF l.cur = 0 THEN l.prev ELSE NextOf(l.cur)

\* conditional.rs:354-373, Hold::take: the link's word, unmarked, unfrozen and not held, gets the
\* flag. The link is the node's next, or the chain's last link for a compute of an absent key.
HoldTake(p) ==
    /\ At(p, "hold")
    /\ LET l == L(p)
           link == HoldLink(l)
       IN IF Get(mem, link) = W(l.nxt, 0)
          THEN To(p, Put(mem, link, W(l.nxt, HELD)), l, "held", gh)
          ELSE Retry(p, mem, l, "f_table", gh)

\* The closure runs once while the link is held, reads the value that is there, and one store ends
\* the hold. The closure is the caller's code: its decision is a free choice of the step that
\* carries it out (the value it reads cannot change before: HeldByOne).
Seen(l) == IF l.cur = 0 THEN NONE ELSE mem.nd[l.cur].v

\* The predicate refused, or a compute of an absent key answered None: the word goes back
\* (conditional.rs:133-137, 245, 291-293, 385-390).
HeldRefuse(p) ==
    /\ At(p, "held")
    /\ LET l == L(p) IN
       /\ l.op.o /= "compute" \/ l.cur = 0
       /\ Answer(p, Put(mem, HoldLink(l), W(l.nxt, 0)), l, Lin(gh, gh.abs[l.op.k] = Seen(l)),
                 Seen(l), IF l.op.o = "replace_if" THEN Seen(l) ELSE NONE)

\* The predicate held (remove_if), or the compute answered None (conditional.rs:222-223, 296).
HeldRemove(p) ==
    /\ At(p, "held")
    /\ LET l == L(p) IN
       /\ l.op.o \in {"remove_if", "compute"} /\ l.cur /= 0
       /\ To(p, Put(mem, HoldLink(l), W(l.nxt, MARK)),
             [l EXCEPT !.ans = IF l.op.o = "compute" THEN NONE ELSE Seen(l)], "count_out",
             SetAbs(gh, p, l.op.k, Seen(l), NONE))

\* The predicate held (replace_if), or the compute answered a value (conditional.rs:138-145, 231-236).
HeldReplace(p) ==
    /\ At(p, "held")
    /\ LET l == L(p)
           n == PickNode(mem)
       IN /\ l.op.o \in {"replace_if", "compute"} /\ l.cur /= 0
          /\ IF n = 0 THEN OutOfNodes(p, mem, l, gh)
             ELSE To(p, [Put(MakeNode(mem, n, l.op.k, l.op.v, l.t, l.nxt), HoldLink(l), W(n, MARK))
                           EXCEPT !.st[n] = "link"],
                     [l EXCEPT !.nxt = n, !.kn = l.cur,
                               !.ans = IF l.op.o = "compute" THEN l.op.v ELSE Seen(l)],
                     "unlink", SetAbs(gh, p, l.op.k, Seen(l), l.op.v))

\* A compute of an absent key answered a value: the held last link names the new node
\* (conditional.rs:245-252).
HeldLink(p) ==
    /\ At(p, "held")
    /\ LET l == L(p)
           n == PickNode(mem)
       IN /\ l.op.o = "compute" /\ l.cur = 0
          /\ IF n = 0 THEN OutOfNodes(p, mem, l, gh)
             ELSE To(p, [Put(MakeNode(mem, n, l.op.k, l.op.v, l.t, 0), HoldLink(l), W(n, 0))
                           EXCEPT !.st[n] = "link"],
                     [l EXCEPT !.ans = l.op.v], "count_in", SetAbs(gh, p, l.op.k, NONE, l.op.v))

WriteStep(p) ==
    \/ WaitForResize(p) \/ FindTable(p) \/ FindHead(p) \/ FindNext(p) \/ FindSnip(p)
    \/ FindRetire(p) \/ Link(p) \/ Revalidate(p) \/ ReadOwn(p) \/ CloneFirst(p) \/ CountIn(p)
    \/ MarkReplace(p) \/ MarkRemove(p) \/ CountOut(p) \/ Unlink(p) \/ UnlinkRetire(p) \/ RetireEarly(p)
    \/ HoldTake(p) \/ HeldRefuse(p) \/ HeldRemove(p) \/ HeldReplace(p) \/ HeldLink(p)

====
