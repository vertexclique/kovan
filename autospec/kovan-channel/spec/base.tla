---- MODULE base ----
(***************************************************************************)
(* kovan-channel: the queue of a channel, its wait lists, the blocking and  *)
(* async operations of both flavors, the rendezvous channel, the drop of     *)
(* the handles, and select!.                                                 *)
(*                                                                          *)
(* Built from the code at db65b61 (see ../modeling-brief.md), one action     *)
(* per atomic operation on shared memory. Every line reference is to         *)
(* kovan-channel/src/ at that revision (unbounded.rs, bounded.rs and          *)
(* clock.rs are in flavors/). The model is sequentially consistent, so the    *)
(* fence of the wakeup protocol (waitlist.rs:120-122) is no step of it.       *)
(*                                                                          *)
(* The parts: chan_state (state), chan_wait (wait lists and signals),        *)
(* chan_queue (the queue), chan_block (blocking operations, drops),          *)
(* chan_async (futures), chan_select (select!), and this module (what a       *)
(* party can start, Next, the invariants). The clock behind after and tick   *)
(* is clock.tla.                                                             *)
(*                                                                          *)
(* Not modeled (../modeling-brief.md, 3.2): memory orderings, reclamation     *)
(* (kovan's contract is assumed), panics, the expansion of the select!        *)
(* macro, clones of handles (the handles are there from the start), the drop  *)
(* of a channel with its last handle (one thread, nobody else inside), and    *)
(* a park that returns with no token.                                         *)
(***************************************************************************)
EXTENDS chan_select

\* ---------------------------------------------------------------------------
\* What a party starts. An operation `o` is a record: `op`, and `c` (its channel), `v` (the
\* value of a send) or `arms` (the channels of a select!).
\* ---------------------------------------------------------------------------

Sends  == {"send", "send_async"}
Asyncs == {"send_async", "recv_async"}

OpStart(t, o) ==
    /\ At(t, "idle")
    /\ LET fresh == FreshSig(t)
           r == [LocInit EXCEPT !.op = o.op,
                     !.c = IF o.op = "select" THEN NULL ELSE o.c,
                     !.arms = IF o.op = "select" THEN o.arms ELSE <<>>,
                     !.v = IF o.op \in Sends THEN o.v ELSE NULL,
                     !.dl = (o.op = "recv_deadline"),
                     !.sg = IF o.op \in Asyncs THEN fresh ELSE NULL]
       IN /\ loc' = [loc EXCEPT ![t] = r]
          \* AsyncWait::new (waitlist.rs:432-438): a signal from the start
          /\ IF o.op \in Asyncs THEN SetFresh(t, fresh, TRUE) ELSE UNCHANGED sigV
          /\ CASE o.op = "send"    -> Jump(t, IF Bounded(o.c) THEN "bs_gone" ELSE "us_gone")
               [] o.op = "try_recv" -> Call(t, "tr_head", "op_end")
               [] o.op \in {"recv", "recv_deadline"} -> Call(t, "tr_head", "rv_first")
               [] o.op \in Asyncs  -> Jump(t, "po_begin")
               [] o.op = "select"  -> Jump(t, "sl_start")
               [] o.op = "drop_tx" -> Jump(t, "dt_count")
               [] o.op = "drop_rx" -> Jump(t, "dr_count")
    /\ wok' = IF o.op \in Asyncs THEN [wok EXCEPT ![t] = FALSE] ELSE wok
    /\ vst' = IF o.op \in Sends THEN (o.v :> "new") @@ vst ELSE vst
    /\ UNCHANGED <<queueV, roomV, handV, listV, tok, wkr, lateV, ret, err>>

\* The operation returns to its caller; its future and signal are gone with it.
OpReturn(t) ==
    /\ At(t, "op_end")
    /\ Jump(t, "idle")
    /\ loc' = [loc EXCEPT ![t] = LocInit]
    /\ UNCHANGED sharedV

\* ---------------------------------------------------------------------------
\* Next
\* ---------------------------------------------------------------------------

\* The steps inside an operation.
Internal(t) == QueueStep(t) \/ WaitStep(t) \/ BlockStep(t) \/ AsyncStep(t) \/ SelectStep(t)

\* The steps that neither read nor write what another party can touch: a step of one party's
\* control flow, or its own new signal. Such a step commutes with every step of the others.
LocalLabels ==
    {"tr_acked", "na_after", "us_sent", "us_unsent", "bs_sent", "rv_first", "rv_look", "rv_got",
     "rv_last", "rv_woke", "rv_over", "rv_got2", "dr_acks", "dr_more", "dr_drain", "ar_start",
     "ar_list", "ra_got", "ra_again", "sa_sent", "sa_done", "pt_begin", "sl_start", "sl_got",
     "sl_last", "sl_next", "sl_empty", "sl_unreg", "sl_wakeall", "sl_pass", "sl_passed"}

IsLocal(t) == pc[t] \in LocalLabels \/ (pc[t] = "po_begin" /\ ~loc[t].queued)

\* ---------------------------------------------------------------------------
\* Waiting
\* ---------------------------------------------------------------------------

\* A party that takes no step of its own: a parked thread with no token (one with a deadline
\* goes on by itself), or a task whose executor has no reason to poll it again.
Waiting(t) ==
    \/ pc[t] = "wt_park" /\ ~tok[t] /\ ~loc[t].dl
    \/ pc[t] = "pending" /\ ~wok[t]

\* The condition its operation waits for holds.
ConditionHolds(t) ==
    LET r == loc[t]
        c == r.c
    IN CASE r.op \in {"recv", "recv_async"} -> InQueue(c) /= {} \/ disc[c]
         [] r.op = "select" ->
              \/ \E k \in DOMAIN r.arms : InQueue(r.arms[k]) /= {}
              \/ \A k \in DOMAIN r.arms : disc[r.arms[k]]
         [] r.op \in Sends /\ r.tkt = NULL -> len[c] < Cap[c] \/ gone[c]
         [] r.op \in Sends /\ r.tkt /= NULL -> taken[c] > r.tkt \/ gone[c]
         [] OTHER -> FALSE

\* ---------------------------------------------------------------------------
\* Invariants
\* ---------------------------------------------------------------------------

Ended(t, ops) == pc[t] = "op_end" /\ loc[t].op \in ops

Linked(c) == DOMAIN nxt[c] \ {0}

\* A value is moved out once, and only after it was linked.
TakenOnce == "twice" \notin err

\* Of two values of one sender in one channel, the later is not taken before the earlier.
FifoPerSender ==
    \A c \in Chans : \A v, w \in Linked(c) :
        (SenderOf(v) = SenderOf(w) /\ v < w /\ vst[w] /= "in") => vst[v] /= "in"

\* No value disappears: those linked and not taken are the ones a receiver can reach from the
\* head, and a send that returns has linked its value or, every receiver gone, dropped it.
NoLoss ==
    /\ \A c \in Chans : {v \in Linked(c) : vst[v] = "in"} = InQueue(c)
    /\ \A t \in Threads : Ended(t, Sends) => vst[loc[t].v] /= "new"

\* The tail never falls behind the head, so the case that try_recv calls inconsistent
\* (unbounded.rs:289-292) does not arise.
TailAhead ==
    /\ \A c \in Chans : \E i \in DOMAIN From(c, head[c]) : From(c, head[c])[i] = tail[c]
    /\ "behind" \notin err

\* A node is retired once, and when nothing links to it any more.
RetiredOnce ==
    /\ "retired twice" \notin err
    /\ \A x \in ret : x[2] /= tail[x[1]] /\ x[2] /= head[x[1]] /\ x[2] \notin InQueue(x[1])

\* A bounded channel: the slots counted are the values in the queue, the sends that reserved
\* one and have not linked yet, and the receives that have not given theirs back yet; never
\* more than there are.
Reserving(t) == pc[t] \in {"bs_ticket", "sa_ticket", "qs_tail", "qs_next", "qs_link", "qs_help"}
Giving(t) == pc[t] = "tr_len" \/ (pc[t] = "tr_taken" /\ "ack_swap" \in Fix)
Capacity ==
    \A c \in Chans : Bounded(c) =>
        /\ len[c] <= Cap[c]
        /\ len[c] = Cardinality(InQueue(c))
                    + Cardinality({t \in Threads : loc[t].c = c /\ Reserving(t)})
                    + Cardinality({t \in Threads : loc[t].c = c /\ Giving(t)})

\* "Empty" is answered only while the queue is empty, and a receive answers that the channel
\* ended only once every sender is gone and no value is left.
NoneIsSound ==
    /\ "none" \notin err
    /\ \A t \in Threads :
          (Ended(t, {"recv", "recv_deadline", "recv_async"}) /\ loc[t].res = "end" /\ loc[t].msg = NULL)
              => (disc[loc[t].c] /\ InQueue(loc[t].c) = {})
    /\ \A t \in Threads :
          (Ended(t, {"select"}) /\ loc[t].msg = NULL) =>
              \A k \in DOMAIN loc[t].arms : disc[loc[t].arms[k]] /\ InQueue(loc[t].arms[k]) = {}

\* The count of a list is its entries, those counted and not in a slot yet, and those out of
\* their slot and still counted: never fewer than the entries (waitlist.rs:167-170).
Entries(l) == {i \in DOMAIN slot[l] : slot[l][i] /= NULL}
CountCovers ==
    \A l \in Lists :
        count[l] = Cardinality(Entries(l))
                   + Cardinality({t \in Threads : loc[t].l = l /\ pc[t] \in
                        {"rg_ticket", "rg_slot", "rg_state", "rg_take", "rg_chunk", "rg_link",
                         "rg_uncount", "no_uncount", "na_uncount", "ab_uncount", "un_uncount"}})

\* An entry is in a slot only while its owner is in the wait it was made for
\* (waitlist.rs:10-12), once for each registration of it.
OneEntry ==
    \A l \in Lists : \A i \in Entries(l) :
        LET s == slot[l][i].sg
            r == loc[s[1]]
        IN /\ r.sg = s
           /\ Cardinality({j \in Entries(l) : slot[l][j].sg = s})
                <= (IF r.op = "select" THEN Cardinality({k \in DOMAIN r.arms : r.arms[k] = l[1]}) ELSE 1)

\* The cell of a waker is one party's at a time: the registration's from its first exchange
\* to its last, a wake's from the bit it set first to the bit it clears (signal.rs:342-430).
CellHolders(s) ==
    {t \in Threads : (pc[t] \in {"aw_back", "aw_deliver"} /\ loc[t].sg = s)
                     \/ (pc[t] = "wk_and" /\ loc[t].ws = s)}
CellExclusive ==
    /\ \A s \in {loc[t].ws : t \in Threads} \ {NULL} : Cardinality(CellHolders(s)) <= 1
    /\ "two registrations" \notin err

\* A rendezvous send returns only once its value was taken, or every receiver is gone.
AckedOnlyIfTaken ==
    \A t \in Threads :
        (Ended(t, Sends) /\ Rendezvous(loc[t].c) /\ loc[t].res /= "cancelled") =>
            (vst[loc[t].v] \in {"out", "dropped"} \/ gone[loc[t].c])

\* A select! takes one message, of one arm, or none when it ends without one.
SelectTakesOne ==
    \A t \in Threads : loc[t].op = "select" =>
        /\ Cardinality(loc[t].got) <= 1
        /\ pc[t] = "op_end" => (loc[t].got = {loc[t].msg} \/ (loc[t].msg = NULL /\ loc[t].got = {}))

\* With OneChunk: the slots given are enough for every list.
OneChunkEnough == OneChunk => \A l \in Lists : Len(slot[l]) = Slots

TypeOK ==
    /\ \A c \in Chans : len[c] \in Nat /\ taken[c] <= sent[c] /\ sc[c] \in Nat /\ rc[c] \in Nat
    /\ \A l \in Lists : count[l] \in Nat
    /\ \A t \in Threads : pc[t] = "idle" => (stack[t] = <<>> /\ loc[t] = LocInit)
    /\ \A t \in Threads : pc[t] = "op_end" => stack[t] = <<>>
    /\ \A s \in DOMAIN sig : sig[s].st \in {"W", "N", "C"} /\ sig[s].bits \in 0..3

====
