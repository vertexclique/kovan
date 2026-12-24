---- MODULE seg_queue ----
(***************************************************************************)
(* SegQueue (kovan-queue/src/seg_queue.rs): one action for each atomic     *)
(* step of push, pop, try_pop, is_empty and len, of the walks between      *)
(* segments and of the helps that move the ends. Built from the code.      *)
(*                                                                         *)
(* A segment is a node: an address that is allocated again once it was     *)
(* freed. Segment ids are kept as the number of segments linked before     *)
(* (ghost); the code sees them modulo IdMod (2^44 there), through Id.      *)
(*                                                                         *)
(* kovan's reclamation is its documented contract and no more: a guard     *)
(* keeps a segment allocated if it loaded it (Atomic::load) while it was   *)
(* reachable, that is linked and not yet retired. Every other retired      *)
(* segment may be freed at any moment (Free). A guard is taken to protect  *)
(* a segment only for as long as its thread still has the pointer, which   *)
(* frees memory no later than the code can.                                *)
(*                                                                         *)
(* A value is named by the cell it landed in. That is all that is needed:  *)
(* a push lands once (PushLand, PushLink), a pop takes what is in the cell *)
(* it claimed, and the order of the queue is the order of the cells.       *)
(*                                                                         *)
(* Every shared access of the code is SeqCst, so its runs are the          *)
(* interleavings of these actions.                                         *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    Threads,
    K,          \* cells in a segment (SEGMENT_SIZE, 32: line 139)
    IdMod,      \* segment ids are counted modulo IdMod (2^44: 158)
    StartId,    \* the id of the first segment (0 in the code; close to IdMod to cross the wrap)
    StartIdx,   \* how many cells of the first segment were pushed to and popped before the run
                \* begins (0: a new queue; close to K: the first operations meet its end)
    MaxNodes,   \* segments allocated at one time at most
    Seeded,     \* defects planted in the model, to check that the invariants see them
    NULL

VARIABLES
    hw, tw,     \* the claim words (406): [a |-> segment, i |-> index]
    hp, tp,     \* the segment pointers (407)
    nst,        \* per node: "free", "priv" (allocated, not linked), "linked", "retired"
    nid, nnext, \* per node: its id (293) and its successor (291)
    ncell,      \* per node and cell: "E", "F" or "T" (163-168)
    nval,       \* per node and cell: TRUE while a value is in it (213)
    pc, loc,    \* per thread: its next step and its local variables
    prot,       \* per thread: the nodes its guard protects
    maxdone,    \* ghost: the last cell a completed push landed in
    bal,        \* ghost: values landed and not taken
    saw,        \* ghost: per thread, what was the case at some state of its call
    bad         \* ghost: the wrong answers, values and accesses met so far

ends   == <<hw, tw, hp, tp>>
nodes  == <<nst, nid, nnext, ncell, nval>>
ghosts == <<maxdone, bal>>
vars   == <<ends, nodes, pc, loc, prot, ghosts, saw, bad>>

Nodes == 1 .. MaxNodes
Cells == 0 .. K - 1
Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b

ASSUME K >= 1 /\ IdMod >= 4 /\ IdMod % 2 = 0 /\ StartIdx \in 0 .. K

----
(* Words and ids (170-207) *)
Id(a)           == a % IdMod                                       \* id_of, next_id
SameWord(v, w)  == Id(v.a) = Id(w.a) /\ v.i = w.i
BehindId(a, b)  == LET d == (Id(b) - Id(a)) % IdMod IN d /= 0 /\ d < IdMod \div 2    \* 196-199
Pos(a, i)       == (a * K) + i                                     \* ghost: a cell's place in the queue
HeadPos         == Pos(hw.a, hw.i)
PosMod          == IdMod * K
Position(w)     == ((Id(w.a) * K) + Min(w.i, K)) % PosMod          \* 205-207

Classify(h, w) ==                                                  \* 355-379
    IF Id(w.a) = Id(h.a)
    THEN IF h.i < Min(w.i, K) THEN "claimed"
         ELSE IF w.i <= K \/ "empty_early" \in Seeded THEN "empty" ELSE "drained"
    ELSE IF Id(w.a + 1) = Id(h.a)
    THEN IF h.i = 0 THEN "claimed" ELSE "empty"
    ELSE IF h.i < K THEN "claimed" ELSE "drained"

NoWord == [a |-> -1, i |-> 0]
NoLoc == [op |-> "none",        \* push, pop, try, is_empty, len
          tail |-> NULL,        \* the tail pointer a push loaded (469)
          s |-> -1, i |-> 0,    \* the segment and index it claimed, or the head word a pop read
          seg |-> NULL,         \* the segment it is at
          nxt |-> NULL,         \* a successor it loaded
          h |-> NULL,           \* the end pointer a help loaded (594, 701)
          w |-> NoWord,         \* a word a help compares with (577, 680)
          to |-> "",            \* what a walk or a help is for
          at |-> -1,            \* the cell a push that linked its segment landed in
          spare |-> NULL,       \* a segment allocated and not linked (467)
          floor |-> -1]         \* ghost: the last cell of a push completed before this one began

EmptyCells == [i \in Cells |-> "E"]
NoValues   == [i \in Cells |-> FALSE]

Init ==
    /\ hw = [a |-> StartId, i |-> StartIdx] /\ tw = hw
    /\ hp = 1 /\ tp = 1
    /\ nst = [n \in Nodes |-> IF n = 1 THEN "linked" ELSE "free"]
    /\ nid = [n \in Nodes |-> IF n = 1 THEN StartId ELSE -1]
    /\ nnext = [n \in Nodes |-> NULL]
    /\ ncell = [n \in Nodes |-> IF n = 1 THEN [i \in Cells |-> IF i < StartIdx THEN "T" ELSE "E"]
                                ELSE EmptyCells]
    /\ nval = [n \in Nodes |-> NoValues]
    /\ pc = [t \in Threads |-> "idle"]
    /\ loc = [t \in Threads |-> NoLoc]
    /\ prot = [t \in Threads |-> {}]
    /\ maxdone = Pos(StartId, StartIdx) - 1 /\ bal = 0
    /\ saw = [t \in Threads |-> {}]
    /\ bad = {}

----
(* How a step is written: the next label, the locals that are still needed, and the nodes   *)
(* the load of this step brought under the guard.                                           *)

Ptrs(l) == {l.tail, l.seg, l.nxt, l.h} \ {NULL}
\* A pointer loaded with Atomic::load is protected if its node is reachable at the load.
Gain(n) == IF n /= NULL /\ nst[n] = "linked" THEN {n} ELSE {}

Set(t, l, new, gained) ==
    /\ pc' = [pc EXCEPT ![t] = l]
    /\ loc' = [loc EXCEPT ![t] = new]
    /\ prot' = [prot EXCEPT ![t] = (@ \cup gained) \cap Ptrs(new)]

\* The locals that last for a whole push or pop; every other one is cleared.
B(t) == [NoLoc EXCEPT !.op = loc[t].op, !.spare = loc[t].spare, !.floor = loc[t].floor]
Return(t) == Set(t, "idle", NoLoc, {})

\* Names of what went wrong. Dereferencing a node the guard does not protect is an access to
\* memory that may be freed.
Wrong(ok, name) == IF ok THEN {} ELSE {name}
Deref(t, n, gained) == Wrong(n \in prot[t] \cup gained, "deref")
Bad(s) == bad' = bad \cup s

----
(* Ghost facts about the queue *)

\* No cell from the head word on holds a value.
EmptyNow == \A n \in Nodes : nst[n] \in {"linked", "retired"} =>
                \A i \in Cells : ncell[n][i] = "F" => Pos(nid[n], i) < HeadPos
\* A push has claimed the cell the head word names, or its value is there.
ClaimedNow == HeadPos < Pos(tw.a, Min(tw.i, K)) \/ ~EmptyNow
\* The cell the head word names is claimed by a push and not written.
BusyNow == /\ hw.i < K /\ HeadPos < Pos(tw.a, Min(tw.i, K))
           /\ \E n \in Nodes : nst[n] = "linked" /\ nid[n] = hw.a /\ ncell[n][hw.i] = "E"

Facts(t) ==
    CASE loc[t].op = "pop" -> IF EmptyNow THEN {"empty"} ELSE {}
      [] loc[t].op = "try" -> (IF EmptyNow THEN {"empty"} ELSE {}) \cup (IF BusyNow THEN {"busy"} ELSE {})
      [] loc[t].op = "is_empty" ->
            (IF EmptyNow THEN {"empty"} ELSE {}) \cup (IF ClaimedNow THEN {"claimed"} ELSE {})
      [] loc[t].op = "len" -> IF \E u \in Threads \ {t} : pc[u] /= "idle" THEN {"others"} ELSE {}
      [] OTHER -> {}

\* What each running call has seen, over every state it was running in, the new one included.
Watch == saw' = [t \in Threads |->
                    IF pc'[t] = "idle" THEN {}
                    ELSE (IF pc[t] = "idle" THEN {} ELSE saw[t]) \cup Facts(t)']

----
(* locate (623-652): the walk from a segment to the one with id l.s. l.to says who asked. *)

DrainedFalse(t) == IF loc[t].op = "is_empty" THEN Set(t, "ie_v1", B(t), {}) ELSE Set(t, "pp_hseg", B(t), {})

Found(t, l, seg, gained) ==
    CASE l.to = "cell" ->                                          \* 479-483
            IF seg /= l.tail
            THEN Set(t, "ct_tseg", [B(t) EXCEPT !.seg = seg, !.i = l.i, !.to = "cell"], gained)
            ELSE Set(t, "pu_write", [B(t) EXCEPT !.seg = seg, !.i = l.i], gained)
      [] l.to = "full" ->                                          \* 503
            Set(t, "pu_next", [B(t) EXCEPT !.tail = l.tail, !.s = l.s, !.seg = seg], gained)
      [] l.to = "claim" ->                                         \* 770-772, 844-846
            Set(t, IF l.op = "try" THEN "tp_state" ELSE "pp_claim",
                [B(t) EXCEPT !.seg = seg, !.s = l.s, !.i = l.i], gained)
      [] l.to = "take" ->                                          \* "claim_first" only
            Set(t, "pp_take", [B(t) EXCEPT !.seg = seg, !.i = l.i], gained)
      [] OTHER ->                                                  \* 671
            Set(t, "dr_next", [B(t) EXCEPT !.seg = seg, !.s = l.s], gained)

NotFound(t, l) ==
    CASE l.to = "cell" -> Set(t, "pu_tseg", B(t), {})              \* 473-478
      [] l.to = "full" -> Set(t, "aw_load", [B(t) EXCEPT !.s = l.s, !.to = "again"], {})  \* 503-507
      [] l.to \in {"claim", "take"} -> Set(t, "pp_hseg", B(t), {}) \* 773-776, 847-850
      [] OTHER -> DrainedFalse(t)                                  \* 671-673

\* One turn of the loop up to the next load: seg is dereferenced (633-639).
Walk(t, l, seg, gained) ==
    IF Id(nid[seg]) = Id(l.s) THEN Found(t, l, seg, gained)
    ELSE IF ~BehindId(nid[seg], l.s) THEN NotFound(t, l)
    ELSE Set(t, "lo_next", [l EXCEPT !.seg = seg], gained)

LocateNext(t) ==                                                   \* 640-643
    /\ pc[t] = "lo_next"
    /\ LET l == loc[t]  nx == nnext[l.seg] IN
       /\ IF nx = NULL THEN NotFound(t, l) ELSE Set(t, "lo_head", [l EXCEPT !.nxt = nx], Gain(nx))
       /\ Bad(Deref(t, l.seg, {}))
    /\ UNCHANGED <<ends, nodes, ghosts>>

LocateHead(t) ==                                                   \* 644-650
    /\ pc[t] = "lo_head"
    /\ LET l == loc[t]
           passed == "walk_unchecked" \notin Seeded /\ BehindId(nid[l.seg] + 1, nid[hp])
           seg == IF passed THEN hp ELSE l.nxt
           gained == IF passed THEN Gain(hp) ELSE {} IN
       /\ Walk(t, [l EXCEPT !.seg = NULL, !.nxt = NULL], seg, gained)
       /\ Bad(Deref(t, l.seg, {}) \cup Wrong(Gain(hp) /= {}, "deref") \cup Deref(t, seg, gained))
    /\ UNCHANGED <<ends, nodes, ghosts>>

----
(* push (462-549) *)

PushStart(t) ==
    /\ pc[t] = "idle"
    /\ Set(t, "pu_tseg", [NoLoc EXCEPT !.op = "push", !.floor = maxdone], {})
    /\ UNCHANGED <<ends, nodes, ghosts, bad>>

\* The push returns: its value landed in the cell at. A spare segment is freed (545-548).
Finish(t, at, st) ==
    /\ nst' = IF loc[t].spare = NULL THEN st ELSE [st EXCEPT ![loc[t].spare] = "free"]
    /\ nid' = IF loc[t].spare = NULL THEN nid ELSE [nid EXCEPT ![loc[t].spare] = -1]
    /\ maxdone' = Max(maxdone, at)
    /\ Return(t)

PushLoadTail(t) ==                                                 \* 469
    /\ pc[t] = "pu_tseg"
    /\ Set(t, "pu_claim", [B(t) EXCEPT !.tail = tp], Gain(tp))
    /\ UNCHANGED <<ends, nodes, ghosts, bad>>

PushClaim(t) ==                                                    \* 470-472, and into locate
    /\ pc[t] = "pu_claim"
    /\ LET l == loc[t] IN
       /\ tw' = [tw EXCEPT !.i = @ + 1]
       /\ Walk(t, [B(t) EXCEPT !.tail = l.tail, !.s = tw.a, !.i = tw.i,
                                !.to = IF tw.i < K THEN "cell" ELSE "full"], l.tail, {})
       /\ Bad(Deref(t, l.tail, {}))
    /\ UNCHANGED <<hw, hp, tp, nodes, ghosts>>

PushWrite(t) ==                                                    \* 488
    /\ pc[t] = "pu_write"
    /\ LET l == loc[t] IN
       /\ nval' = [nval EXCEPT ![l.seg][l.i] = TRUE]
       /\ Set(t, "pu_land", l, {})
       \* A cell that holds another push's value is overwritten: that value is lost.
       /\ Bad(Deref(t, l.seg, {}) \cup Wrong(ncell[l.seg][l.i] /= "F", "overwrite"))
    /\ UNCHANGED <<ends, nst, nid, nnext, ncell, ghosts>>

PushLand(t) ==                                                     \* 489-500
    /\ pc[t] = "pu_land"
    /\ LET l == loc[t]  at == Pos(nid[l.seg], l.i) IN
       IF ncell[l.seg][l.i] = "E"
       THEN /\ ncell' = [ncell EXCEPT ![l.seg][l.i] = "F"]
            /\ bal' = bal + 1
            /\ Finish(t, at, nst)
            /\ Bad(Deref(t, l.seg, {}) \cup Wrong(at > l.floor, "order"))
            /\ UNCHANGED nval
       ELSE /\ nval' = [nval EXCEPT ![l.seg][l.i] = FALSE]         \* 499: the value is taken back
            /\ Set(t, "pu_tseg", B(t), {})
            /\ Bad(Deref(t, l.seg, {}))
            /\ UNCHANGED <<ncell, nst, nid, ghosts>>
    /\ UNCHANGED <<ends, nnext>>

FreeNodes == {n \in Nodes : nst[n] = "free"}

\* 509-522: the successor, or else a segment that holds the value in its first cell, made or
\* taken again (private to this push, so in the same step).
PushLoadNext(t) ==
    /\ pc[t] = "pu_next"
    /\ LET l == loc[t]  nx == nnext[l.seg] IN
       /\ Bad(Deref(t, l.seg, {}))
       /\ IF nx /= NULL
          THEN /\ Set(t, "aw_load", [B(t) EXCEPT !.tail = l.tail, !.s = l.s, !.nxt = nx, !.to = "again"], Gain(nx))
               /\ UNCHANGED nodes
          ELSE LET n == IF l.spare /= NULL THEN l.spare
                        ELSE CHOOSE m \in FreeNodes : \A o \in FreeNodes : m <= o IN
               /\ l.spare /= NULL \/ FreeNodes /= {}
               /\ nst' = [nst EXCEPT ![n] = "priv"]
               /\ nid' = [nid EXCEPT ![n] = l.s + 1]
               /\ ncell' = [ncell EXCEPT ![n] = [EmptyCells EXCEPT ![0] = "F"]]
               /\ nval' = [nval EXCEPT ![n] = [NoValues EXCEPT ![0] = TRUE]]
               /\ Set(t, "pu_link", [l EXCEPT !.spare = n], {})
               /\ UNCHANGED nnext
    \* "word_first": the word moves to the new segment before the segment is linked.
    /\ tw' = IF nnext[loc[t].seg] = NULL /\ "word_first" \in Seeded THEN [a |-> loc[t].s + 1, i |-> 1] ELSE tw
    /\ UNCHANGED <<hw, hp, tp, ghosts>>

PushLink(t) ==                                                     \* 526-541
    /\ pc[t] = "pu_link"
    /\ LET l == loc[t]  found == nnext[l.seg] IN
       /\ Bad(Deref(t, l.seg, {}))
       /\ IF found = NULL \/ "link_store" \in Seeded
          THEN /\ nnext' = [nnext EXCEPT ![l.seg] = l.spare]
               /\ nst' = [nst EXCEPT ![l.spare] = "linked"]
               /\ bal' = bal + 1
               /\ Set(t, "aw_load", [B(t) EXCEPT !.tail = l.tail, !.s = l.s, !.nxt = l.spare, !.to = "fin",
                                                 !.at = Pos(l.s + 1, 0), !.spare = NULL], {l.spare})
               /\ UNCHANGED <<nid, ncell, nval>>
          \* The pointer that the failed compare-and-swap found is not protected.
          ELSE /\ ncell' = [ncell EXCEPT ![l.spare] = EmptyCells]
               /\ nval' = [nval EXCEPT ![l.spare] = NoValues]
               /\ IF "claim_again" \in Seeded THEN Set(t, "pu_tseg", B(t), {})
                  ELSE Set(t, "aw_load", [B(t) EXCEPT !.tail = l.tail, !.s = l.s, !.nxt = found, !.to = "again"], {})
               /\ UNCHANGED <<nnext, nst, nid, bal>>
    /\ UNCHANGED <<ends, maxdone>>

----
(* advance_tail (554-571), advance_tail_word (576-588), catch_up_tail (592-609) *)

\* Back in push after a help: "fin", the push linked its segment and returns (528-529);
\* "again", it claims once more (507, 543); "cell", it goes on to its cell (481). b: what the
\* step itself did wrong.
Helped(t, l, b) ==
    CASE l.to = "fin"  -> Finish(t, l.at, nst) /\ Bad(b \cup Wrong(l.at > l.floor, "order"))
      [] l.to = "cell" -> /\ Set(t, "pu_write", [B(t) EXCEPT !.seg = l.seg, !.i = l.i], {})
                          /\ Bad(b) /\ UNCHANGED <<nst, nid, maxdone>>
      [] OTHER         -> Set(t, "pu_tseg", B(t), {}) /\ Bad(b) /\ UNCHANGED <<nst, nid, maxdone>>

\* After the word: the pointer (563-570). With no tail pointer at hand (506) it is left alone.
WordMoved(t, l) ==
    IF l.tail = NULL THEN Set(t, "pu_tseg", B(t), {}) /\ UNCHANGED bad
    ELSE /\ Bad(Deref(t, l.tail, {}))
         /\ IF Id(nid[l.tail]) = Id(l.s)
            THEN Set(t, "at_cas", [B(t) EXCEPT !.tail = l.tail, !.nxt = l.nxt, !.to = l.to, !.at = l.at], {})
            ELSE Set(t, "ct_tseg", [B(t) EXCEPT !.to = l.to, !.at = l.at], {})

AdvanceWordLoad(t) ==                                              \* 577-578
    /\ pc[t] = "aw_load"
    /\ LET l == loc[t] IN
       IF "tail_store" \in Seeded \/ Id(tw.a) = Id(l.s)
       THEN Set(t, "aw_cas", [l EXCEPT !.w = tw], {}) /\ UNCHANGED bad
       ELSE WordMoved(t, l)
    /\ UNCHANGED <<ends, nodes, ghosts>>

AdvanceWordCas(t) ==                                               \* 579-586
    /\ pc[t] = "aw_cas"
    /\ LET l == loc[t] IN
       IF SameWord(tw, l.w) \/ "tail_store" \in Seeded
       THEN /\ tw' = [a |-> l.s + 1, i |-> IF "word_zero" \in Seeded THEN 0 ELSE 1]
            /\ WordMoved(t, l)
       ELSE /\ UNCHANGED tw
            /\ IF Id(tw.a) = Id(l.s) THEN Set(t, "aw_cas", [l EXCEPT !.w = tw], {}) /\ UNCHANGED bad
               ELSE WordMoved(t, l)
    /\ UNCHANGED <<hw, hp, tp, nodes, ghosts>>

AdvancePointer(t) ==                                               \* 564-567
    /\ pc[t] = "at_cas"
    /\ LET l == loc[t] IN
       /\ tp' = IF tp = l.tail THEN l.nxt ELSE tp
       /\ Helped(t, l, {})
    /\ UNCHANGED <<hw, tw, hp, nnext, ncell, nval, bal>>

CatchTailLoad(t) ==                                                \* 594
    /\ pc[t] = "ct_tseg"
    /\ Set(t, "ct_word", [loc[t] EXCEPT !.h = tp], Gain(tp))
    /\ UNCHANGED <<ends, nodes, ghosts, bad>>

CatchTailWord(t) ==                                                \* 596-599
    /\ pc[t] = "ct_word"
    /\ LET l == loc[t] IN
       IF BehindId(nid[l.h], tw.a)
       THEN Set(t, "ct_next", l, {}) /\ Bad(Deref(t, l.h, {})) /\ UNCHANGED <<nst, nid, maxdone>>
       ELSE Helped(t, l, Deref(t, l.h, {}))
    /\ UNCHANGED <<ends, nnext, ncell, nval, bal>>

CatchTailNext(t) ==                                                \* 600-603
    /\ pc[t] = "ct_next"
    /\ LET l == loc[t]  nx == nnext[l.h] IN
       IF nx = NULL THEN Helped(t, l, Deref(t, l.h, {}))
       ELSE /\ Set(t, "ct_cas", [l EXCEPT !.nxt = nx], Gain(nx))
            /\ Bad(Deref(t, l.h, {}))
            /\ UNCHANGED <<nst, nid, maxdone>>
    /\ UNCHANGED <<ends, nnext, ncell, nval, bal>>

CatchTailCas(t) ==                                                 \* 604-607
    /\ pc[t] = "ct_cas"
    /\ LET l == loc[t] IN
       /\ tp' = IF tp = l.h THEN l.nxt ELSE tp
       /\ Set(t, "ct_tseg", [l EXCEPT !.h = NULL, !.nxt = NULL], {})
    /\ UNCHANGED <<hw, tw, hp, nodes, ghosts, bad>>

----
(* pop (740-797), try_pop (818-872), is_empty (904-930) *)

\* "Empty": pop and try_pop return (742, 759, 762, 820, 837, 840), is_empty answers true
\* (906, 921, 925).
AnswerEmpty(t) ==
    /\ Return(t)
    /\ Bad(Wrong("empty" \in saw[t], IF loc[t].op = "is_empty" THEN "is_empty" ELSE "pop_empty"))

PopStart(t, op) ==
    /\ pc[t] = "idle"
    /\ Set(t, "po_v1", [NoLoc EXCEPT !.op = op], {})
    /\ UNCHANGED <<ends, nodes, ghosts, bad>>

ViewHead(t) ==                                                     \* 658, from 741, 757, 819, 835, 905, 924
    /\ pc[t] \in {"po_v1", "pp_v1", "ie_v1"}
    /\ Set(t, IF pc[t] = "po_v1" THEN "po_v2" ELSE IF pc[t] = "pp_v1" THEN "pp_v2" ELSE "ie_v2",
           [loc[t] EXCEPT !.s = hw.a, !.i = hw.i], {})
    /\ UNCHANGED <<ends, nodes, ghosts, bad>>

View(t) == Classify([a |-> loc[t].s, i |-> loc[t].i], tw)          \* 659-660

PopViewFree(t) ==                                                  \* 741-744, 819-822: no guard yet
    /\ pc[t] = "po_v2"
    /\ IF View(t) = "empty" THEN AnswerEmpty(t) ELSE Set(t, "pp_hseg", B(t), {}) /\ UNCHANGED bad
    /\ UNCHANGED <<ends, nodes, ghosts>>

PopLoadHead(t) ==                                                  \* 756, 834
    /\ pc[t] = "pp_hseg"
    /\ Set(t, "pp_v1", [B(t) EXCEPT !.seg = hp], Gain(hp))
    /\ UNCHANGED <<ends, nodes, ghosts, bad>>

PopView(t) ==                                                      \* 758-771, 836-845
    /\ pc[t] = "pp_v2"
    /\ LET l == loc[t]  v == View(t)  from == [B(t) EXCEPT !.s = l.s, !.i = l.i] IN
       IF v = "empty" THEN AnswerEmpty(t) /\ UNCHANGED hw
       ELSE /\ Bad(Deref(t, l.seg, {}))
            /\ IF v = "drained" THEN Walk(t, [from EXCEPT !.i = 0, !.to = "drain"], l.seg, {}) /\ UNCHANGED hw
               ELSE IF "claim_first" \in Seeded /\ l.op = "pop"    \* a fetch-add before the walk
               THEN /\ hw' = [hw EXCEPT !.i = @ + 1]
                    /\ IF hw.i < K THEN Walk(t, [from EXCEPT !.s = hw.a, !.i = hw.i, !.to = "take"], l.seg, {})
                       ELSE Set(t, "pp_hseg", B(t), {})
               ELSE Walk(t, [from EXCEPT !.to = "claim"], l.seg, {}) /\ UNCHANGED hw
    /\ UNCHANGED <<tw, hp, tp, nodes, ghosts>>

\* The pop's patience loop (777-782) reads the cell's state only to choose how long it waits
\* before this step; the interleaving leaves that open.
PopClaim(t) ==                                                     \* 785-789, 856-860
    /\ pc[t] = "pp_claim"
    /\ LET l == loc[t] IN
       IF SameWord(hw, [a |-> l.s, i |-> l.i])
       THEN hw' = [hw EXCEPT !.i = @ + 1] /\ Set(t, "pp_take", [B(t) EXCEPT !.seg = l.seg, !.i = l.i], {})
       ELSE UNCHANGED hw /\ Set(t, "pp_hseg", B(t), {})
    /\ UNCHANGED <<tw, hp, tp, nodes, ghosts, bad>>

PopTake(t) ==                                                      \* 324-333, 790-792, 862-864
    /\ pc[t] = "pp_take"
    /\ LET l == loc[t]  c == ncell[l.seg][l.i] IN
       /\ c = "E" => "pop_waits" \notin Seeded                    \* a pop that waits for the push
       /\ ncell' = IF c = "E" /\ "no_swap" \in Seeded THEN ncell ELSE [ncell EXCEPT ![l.seg][l.i] = "T"]
       /\ IF c = "F"
          THEN nval' = [nval EXCEPT ![l.seg][l.i] = FALSE] /\ bal' = bal - 1 /\ Return(t)
          ELSE Set(t, "pp_hseg", B(t), {}) /\ UNCHANGED <<nval, bal>>
       /\ Bad(Deref(t, l.seg, {}) \cup Wrong(c /= "T", "cell") \cup Wrong(c = "F" => nval[l.seg][l.i], "value"))
    /\ UNCHANGED <<ends, nst, nid, nnext, maxdone>>

TryPopState(t) ==                                                  \* 851-868
    /\ pc[t] = "tp_state"
    /\ LET l == loc[t]  c == ncell[l.seg][l.i] IN
       IF c = "E" \/ "busy_blind" \in Seeded
       THEN Return(t) /\ Bad(Deref(t, l.seg, {}) \cup Wrong("busy" \in saw[t], "busy"))
       ELSE /\ Set(t, IF c = "F" THEN "pp_claim" ELSE "pp_hseg", IF c = "F" THEN l ELSE B(t), {})
            /\ Bad(Deref(t, l.seg, {}))
    /\ UNCHANGED <<ends, nodes, ghosts>>

IsEmptyStart(t) ==
    /\ pc[t] = "idle"
    /\ Set(t, "ie_v1", [NoLoc EXCEPT !.op = "is_empty"], {})
    /\ UNCHANGED <<ends, nodes, ghosts, bad>>

IsEmptyView(t) ==                                                  \* 905-909, 924-928
    /\ pc[t] = "ie_v2"
    /\ LET v == View(t) IN
       IF v = "empty" THEN AnswerEmpty(t)
       ELSE IF v = "claimed" THEN Return(t) /\ Bad(Wrong("claimed" \in saw[t], "is_empty"))
       ELSE Set(t, "ie_hseg", [B(t) EXCEPT !.s = loc[t].s], {}) /\ UNCHANGED bad
    /\ UNCHANGED <<ends, nodes, ghosts>>

IsEmptyLoadHead(t) ==                                              \* 918-920, and into locate
    /\ pc[t] = "ie_hseg"
    /\ Walk(t, [B(t) EXCEPT !.s = loc[t].s, !.to = "drain"], hp, Gain(hp))
    /\ Bad(Deref(t, hp, Gain(hp)))
    /\ UNCHANGED <<ends, nodes, ghosts>>

----
(* drained (669-693) and catch_up_head (699-732) *)

DrainLoadNext(t) ==                                                \* 674-679
    /\ pc[t] = "dr_next"
    /\ LET l == loc[t]  nx == nnext[l.seg] IN
       IF nx = NULL
       THEN /\ Return(t)
            /\ Bad(Deref(t, l.seg, {}) \cup
                   Wrong("empty" \in saw[t], IF l.op = "is_empty" THEN "is_empty" ELSE "pop_empty"))
       ELSE Set(t, "dw_load", [B(t) EXCEPT !.s = l.s], {}) /\ Bad(Deref(t, l.seg, {}))
    /\ UNCHANGED <<ends, nodes, ghosts>>

DrainWordLoad(t) ==                                                \* 680-681
    /\ pc[t] = "dw_load"
    /\ IF Id(hw.a) = Id(loc[t].s) THEN Set(t, "dw_cas", [loc[t] EXCEPT !.w = hw], {})
       ELSE Set(t, "ch_hseg", B(t), {})
    /\ UNCHANGED <<ends, nodes, ghosts, bad>>

DrainWordCas(t) ==                                                 \* 682-690
    /\ pc[t] = "dw_cas"
    /\ LET l == loc[t] IN
       IF SameWord(hw, l.w)
       THEN /\ hw' = [a |-> l.s + 1, i |-> 0] /\ Set(t, "ch_hseg", B(t), {})
            \* "retire_early": the segment is retired when the word leaves it.
            /\ nst' = IF "retire_early" \in Seeded
                      THEN [n \in Nodes |-> IF nst[n] = "linked" /\ nid[n] = l.s THEN "retired" ELSE nst[n]] ELSE nst
       ELSE /\ UNCHANGED <<hw, nst>>
            /\ IF Id(hw.a) = Id(l.s) THEN Set(t, "dw_cas", [l EXCEPT !.w = hw], {}) ELSE Set(t, "ch_hseg", B(t), {})
    /\ UNCHANGED <<tw, hp, tp, nid, nnext, ncell, nval, ghosts, bad>>

CatchHeadLoad(t) ==                                                \* 701
    /\ pc[t] = "ch_hseg"
    /\ Set(t, "ch_word", [B(t) EXCEPT !.h = hp], Gain(hp))
    /\ UNCHANGED <<ends, nodes, ghosts, bad>>

CatchHeadWord(t) ==                                                \* 703-706
    /\ pc[t] = "ch_word"
    /\ LET l == loc[t] IN
       /\ IF Id(nid[l.h]) = Id(hw.a) THEN DrainedFalse(t) ELSE Set(t, "ch_next", l, {})
       /\ Bad(Deref(t, l.h, {}))
    /\ UNCHANGED <<ends, nodes, ghosts>>

CatchHeadNext(t) ==                                                \* 709-712
    /\ pc[t] = "ch_next"
    /\ LET l == loc[t]  nx == nnext[l.h] IN
       /\ IF nx = NULL THEN DrainedFalse(t)
          ELSE Set(t, IF "head_first" \in Seeded THEN "ch_hcas" ELSE "ch_tseg", [l EXCEPT !.nxt = nx], Gain(nx))
       /\ Bad(Deref(t, l.h, {}))
    /\ UNCHANGED <<ends, nodes, ghosts>>

CatchHeadTail(t) ==                                                \* 713
    /\ pc[t] = "ch_tseg"
    /\ Set(t, IF tp = loc[t].h THEN "ch_tcas" ELSE "ch_hcas", loc[t], {})
    /\ UNCHANGED <<ends, nodes, ghosts, bad>>

CatchHeadTailCas(t) ==                                             \* 714-717
    /\ pc[t] = "ch_tcas"
    /\ tp' = IF tp = loc[t].h THEN loc[t].nxt ELSE tp
    /\ Set(t, "ch_hcas", loc[t], {})
    /\ UNCHANGED <<hw, tw, hp, nodes, ghosts, bad>>

\* 719-730: the winner retires the segment. "retire_all": the losers do too.
CatchHeadCas(t) ==
    /\ pc[t] = "ch_hcas"
    /\ LET l == loc[t]  won == hp = l.h IN
       /\ hp' = IF won THEN l.nxt ELSE hp
       /\ IF won \/ "retire_all" \in Seeded
          THEN /\ nst' = [nst EXCEPT ![l.h] = "retired"]
               /\ Bad(Deref(t, l.h, {}) \cup Wrong(nst[l.h] = "linked", "retire"))
          ELSE UNCHANGED <<nst, bad>>
       /\ Set(t, "ch_hseg", B(t), {})
    /\ UNCHANGED <<hw, tw, tp, nid, nnext, ncell, nval, ghosts>>

----
(* len (882-893) *)

LenStart(t) ==
    /\ pc[t] = "idle"
    /\ Set(t, "ln_1", [NoLoc EXCEPT !.op = "len"], {})
    /\ UNCHANGED <<ends, nodes, ghosts, bad>>

LenFront(t) ==                                                     \* 883
    /\ pc[t] = "ln_1"
    /\ Set(t, "ln_2", [loc[t] EXCEPT !.s = hw.a, !.i = hw.i], {})
    /\ UNCHANGED <<ends, nodes, ghosts, bad>>

LenAnswer(t) ==
    LET n == IF "len_index" \in Seeded THEN (tw.i - loc[t].i) % PosMod
             ELSE (Position(tw) - Position([a |-> loc[t].s, i |-> loc[t].i])) % PosMod IN
    IF n > PosMod \div 2 THEN 0 ELSE n

LenBack(t) ==                                                      \* 884-892
    /\ pc[t] = "ln_2"
    /\ Bad(Wrong("others" \in saw[t] \/ LenAnswer(t) = bal, "len"))
    /\ Return(t)
    /\ UNCHANGED <<ends, nodes, ghosts>>

----
\* kovan frees a retired segment that no guard protects (free_segment, 279-285: no value is
\* dropped, so none may be left in it).
Free(n) ==
    /\ nst[n] = "retired"
    /\ \A t \in Threads : n \notin prot[t]
    /\ nst' = [nst EXCEPT ![n] = "free"]
    /\ nid' = [nid EXCEPT ![n] = -1]
    /\ nnext' = [nnext EXCEPT ![n] = NULL]
    /\ ncell' = [ncell EXCEPT ![n] = EmptyCells]
    /\ nval' = [nval EXCEPT ![n] = NoValues]
    /\ Bad(Wrong(\A i \in Cells : ncell[n][i] = "T" /\ ~nval[n][i], "freed_full"))
    /\ UNCHANGED <<ends, pc, loc, prot, ghosts>>

\* The segments from node n on.
RECURSIVE From(_)
From(n) == IF n = NULL THEN {} ELSE {n} \cup From(nnext[n])
FullIn(S) == {c \in S \X Cells : ncell[c[1]][c[2]] = "F"}

\* The drop of the queue (943-968): no other thread can reach it, so one step. The value of
\* every full cell from the head pointer on is dropped and every segment there freed. There
\* is no queue afterwards: both pointers are NULL.
DropQueue ==
    LET S == From(IF "drop_from_tail" \in Seeded THEN tp ELSE hp) IN
    /\ \A t \in Threads : pc[t] = "idle"
    /\ Bad(Wrong(Cardinality(FullIn(S)) = bal, "drop") \cup
           Wrong(\A n \in Nodes \ S : nst[n] \in {"free", "retired"}, "leak"))
    /\ bal' = 0 /\ hp' = NULL /\ tp' = NULL
    /\ nst' = [n \in Nodes |-> IF n \in S THEN "free" ELSE nst[n]]
    /\ nid' = [n \in Nodes |-> IF n \in S THEN -1 ELSE nid[n]]
    /\ nnext' = [n \in Nodes |-> IF n \in S THEN NULL ELSE nnext[n]]
    /\ ncell' = [n \in Nodes |-> IF n \in S THEN EmptyCells ELSE ncell[n]]
    /\ nval' = [n \in Nodes |-> IF n \in S THEN NoValues ELSE nval[n]]
    /\ UNCHANGED <<hw, tw, pc, loc, prot, maxdone>>

Step(t) ==
    \/ LocateNext(t) \/ LocateHead(t)
    \/ PushLoadTail(t) \/ PushClaim(t) \/ PushWrite(t) \/ PushLand(t) \/ PushLoadNext(t) \/ PushLink(t)
    \/ AdvanceWordLoad(t) \/ AdvanceWordCas(t) \/ AdvancePointer(t)
    \/ CatchTailLoad(t) \/ CatchTailWord(t) \/ CatchTailNext(t) \/ CatchTailCas(t)
    \/ ViewHead(t) \/ PopViewFree(t) \/ PopLoadHead(t) \/ PopView(t) \/ PopClaim(t) \/ PopTake(t)
    \/ TryPopState(t) \/ IsEmptyView(t) \/ IsEmptyLoadHead(t)
    \/ DrainLoadNext(t) \/ DrainWordLoad(t) \/ DrainWordCas(t)
    \/ CatchHeadLoad(t) \/ CatchHeadWord(t) \/ CatchHeadNext(t) \/ CatchHeadTail(t)
    \/ CatchHeadTailCas(t) \/ CatchHeadCas(t)
    \/ LenFront(t) \/ LenBack(t)

----
(* Invariants *)

Alive == hp /= NULL     \* the queue was not dropped yet

TypeOK ==
    /\ hp \in Nodes \cup {NULL} /\ tp \in Nodes \cup {NULL}
    /\ nst \in [Nodes -> {"free", "priv", "linked", "retired"}]
    /\ ncell \in [Nodes -> [Cells -> {"E", "F", "T"}]]
    /\ bal \in Nat
    /\ \A t \in Threads : prot[t] \subseteq Ptrs(loc[t])

\* Every segment a thread dereferences is protected by its guard at that moment, and no
\* segment it protects is freed: no access to freed memory.
NoFreedAccess ==
    /\ "deref" \notin bad
    /\ \A t \in Threads : \A n \in prot[t] : nst[n] \in {"linked", "retired"}

\* Both ends always point at a segment that is linked and not retired.
EndsLinked == Alive => nst[hp] = "linked" /\ nst[tp] = "linked"

\* A thread behind a word finds a successor at every segment it walks over: the code's answers
\* to a missing one (641, 601, 710) are never needed.
SuccessorThere ==
    \A t \in Threads :
        /\ pc[t] = "lo_next" => nnext[loc[t].seg] /= NULL
        /\ pc[t] \in {"ct_next", "ch_next"} => nnext[loc[t].h] /= NULL

\* A segment is retired once, when neither end points at it and nothing reachable leads to it.
RetiredOnce == "retire" \notin bad
RetiredUnreachable == \A n \in From(hp) : nst[n] /= "retired"

\* A segment that kovan frees holds no value, and every cell of it was passed by a pop.
FreedHoldsNothing == "freed_full" \notin bad

\* A push that starts after another one returned lands in a later cell.
PushOrder == "order" \notin bad

\* A cell is written by the one push that claimed it, claimed by one pop, and a pop that finds
\* it full finds a value in it.
CellOnce == {"overwrite", "cell", "value"} \cap bad = {}

\* With no operation running, the values landed and not taken are the full cells from the head
\* word on, in the segments from the head pointer on.
NothingLost ==
    (\A t \in Threads : pc[t] = "idle") =>
        /\ Cardinality(FullIn(From(hp))) = bal
        /\ \A c \in FullIn(From(hp)) : Pos(nid[c[1]], c[2]) >= HeadPos

EmptyTruthful   == "pop_empty" \notin bad
BusyTruthful    == "busy" \notin bad
IsEmptyTruthful == "is_empty" \notin bad
\* With no other operation running, len is the number of values.
LenExact        == "len" \notin bad

\* The tail word's index stays below the segment's size plus the number of threads (149-153).
TailIndexBound == tw.i <= K + Cardinality(Threads)

\* The tail pointer is never behind the head pointer (695-698).
TailNotBehindHead == Alive => ~BehindId(nid[tp], nid[hp])

\* The drop drops every value left once and leaves no segment behind.
DropTakesAll == {"drop", "leak"} \cap bad = {}

====
