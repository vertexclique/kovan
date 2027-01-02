---- MODULE chan_block ----
(***************************************************************************)
(* The blocking operations of both flavors and the drops of their handles   *)
(* (unbounded.rs, bounded.rs), over the queue (chan_queue) and the wait      *)
(* lists (chan_wait). A step that touches nothing another party can see is    *)
(* a label of its own where two calls follow each other.                      *)
(*                                                                          *)
(* Every operation ends at "op_end", with the value it took in loc[t].msg    *)
(* or the reason it has none in loc[t].res.                                  *)
(***************************************************************************)
EXTENDS chan_queue

\* The caller's next call is to a list of the channel it works on.
On(t, side) == <<loc[t].c, side>>

End(t, r) == Jump(t, "op_end") /\ loc' = [loc EXCEPT ![t].res = r]

\* The value of a send that found every receiver gone is dropped (unbounded.rs:196-199,
\* bounded.rs:182-184, 387-389).
DropValue(t) == vst' = [vst EXCEPT ![loc[t].v] = "dropped"]

\* A registration on the list `l` with a new signal of a thread, then `r` (unbounded.rs:345-346,
\* bounded.rs:189-190, 248-249).
Register(t, l, r) ==
    LET s == FreshSig(t) IN
    /\ SetFresh(t, s, FALSE)
    /\ loc' = [loc EXCEPT ![t].l = l, ![t].sg = s]
    /\ Call(t, "rg_count", r)

Abandon(t, l, r) == Call(t, "ab_load", r) /\ loc' = [loc EXCEPT ![t].l = l]

\* ---------------------------------------------------------------------------
\* unbounded::Sender::send, unbounded.rs:195-249
\* ---------------------------------------------------------------------------

\* 196: receivers_gone.load. (Planted defect: the notify comes before the value is linked.)
SendGone(t) ==
    /\ At(t, "us_gone")
    /\ IF gone[loc[t].c]
       THEN DropValue(t) /\ End(t, "dropped")
       ELSE /\ IF "notify_first" \in Seeded
               THEN Call(t, "no_count", "us_unsent") /\ loc' = [loc EXCEPT ![t].l = On(t, "R")]
               ELSE Call(t, "qs_tail", "us_sent") /\ UNCHANGED loc
            /\ UNCHANGED vst
    /\ UNCHANGED <<queueV, roomV, handV, listV, sigV, partyV, lateV, ret, err>>

\* 231-232: one receiver is woken.
SendSent(t) ==
    /\ At(t, "us_sent")
    /\ loc' = [loc EXCEPT ![t].l = On(t, "R")]
    /\ Call(t, "no_count", "op_end")
    /\ UNCHANGED sharedV

\* ---------------------------------------------------------------------------
\* bounded::Sender::send, bounded.rs:179-232
\* ---------------------------------------------------------------------------

\* 182: receivers_gone.load, at the head of the loop
BSendGone(t) ==
    /\ At(t, "bs_gone")
    /\ IF gone[loc[t].c]
       THEN DropValue(t) /\ End(t, "dropped")
       ELSE Jump(t, "bs_len") /\ loc' = [loc EXCEPT ![t].sg = NULL, ![t].at = 0] /\ UNCHANGED vst
    /\ UNCHANGED <<queueV, roomV, handV, listV, sigV, partyV, lateV, ret, err>>

Full(c, n) == IF "cap_off" \in Seeded THEN n > Cap[c] ELSE n >= Cap[c]

\* 185-190: len.load. Full: register on the senders' list. (Planted defect: the test is off
\* by one.)
BSendLen(t) ==
    /\ At(t, "bs_len")
    /\ LET c == loc[t].c IN
       IF Full(c, len[c])
       THEN Register(t, <<c, "S">>, "bs_again")
       ELSE /\ Jump(t, "bs_reserve")
            /\ loc' = [loc EXCEPT ![t].room = len[c]]
            /\ UNCHANGED sigV
    /\ UNCHANGED <<queueV, roomV, handV, listV, partyV, ghostV>>

\* 193: len.load after the registration
BSendAgain(t) ==
    /\ At(t, "bs_again")
    /\ IF ~Full(loc[t].c, len[loc[t].c])
       THEN Abandon(t, On(t, "S"), "bs_gone")
       ELSE Jump(t, "bs_again2") /\ UNCHANGED loc
    /\ UNCHANGED sharedV

\* 194-203: receivers_gone.load after the registration; then the wait
BSendAgain2(t) ==
    /\ At(t, "bs_again2")
    /\ IF gone[loc[t].c]
       THEN Abandon(t, On(t, "S"), "bs_gone")
       ELSE Call(t, "wt_state", "bs_gone") /\ UNCHANGED loc
    /\ UNCHANGED sharedV

\* 208-230: the exchange of len that reserves a slot; lost: from the top.
BSendReserve(t) ==
    /\ At(t, "bs_reserve")
    /\ LET c == loc[t].c IN
       IF len[c] = loc[t].room
       THEN /\ len' = [len EXCEPT ![c] = @ + 1]
            /\ IF Rendezvous(c) THEN Jump(t, "bs_ticket") ELSE Call(t, "qs_tail", "bs_sent")
       ELSE UNCHANGED len /\ Jump(t, "bs_gone")
    /\ loc' = [loc EXCEPT ![t].room = 0]
    /\ UNCHANGED <<queueV, sent, taken, handV, listV, sigV, partyV, ghostV>>

\* 216 (234-239): the ticket of a rendezvous send
BSendTicket(t) ==
    /\ At(t, "bs_ticket")
    /\ LET c == loc[t].c IN
         /\ sent' = [sent EXCEPT ![c] = @ + 1]
         /\ loc' = [loc EXCEPT ![t].tkt = sent[c]]
    /\ Call(t, "qs_tail", "bs_sent")
    /\ UNCHANGED <<queueV, len, taken, handV, listV, sigV, partyV, ghostV>>

\* 221-227: one receiver is woken; a rendezvous send then waits. (Planted defect: it does
\* not.)
BSendSent(t) ==
    /\ At(t, "bs_sent")
    /\ loc' = [loc EXCEPT ![t].l = On(t, "R")]
    /\ Call(t, "no_count", IF Rendezvous(loc[t].c) /\ "ack_early" \notin Seeded
                           THEN "ws_taken" ELSE "op_end")
    /\ UNCHANGED sharedV

\* wait_taken, 244-257. 245: taken.load, then receivers_gone.load
AckTaken(t) ==
    /\ At(t, "ws_taken")
    /\ Jump(t, IF taken[loc[t].c] > loc[t].tkt THEN "op_end" ELSE "ws_gone")
    /\ loc' = [loc EXCEPT ![t].sg = NULL, ![t].at = 0]
    /\ UNCHANGED sharedV

AckGone(t) ==
    /\ At(t, "ws_gone")
    /\ IF gone[loc[t].c]
       THEN Jump(t, "op_end") /\ UNCHANGED <<sigV, loc>>
       ELSE Register(t, On(t, "A"), "ws_again")
    /\ UNCHANGED <<queueV, roomV, handV, listV, partyV, ghostV>>

\* 251: both again after the registration
AckAgain(t) ==
    /\ At(t, "ws_again")
    /\ IF taken[loc[t].c] > loc[t].tkt
       THEN Abandon(t, On(t, "A"), "op_end")
       ELSE Jump(t, "ws_again2") /\ UNCHANGED loc
    /\ UNCHANGED sharedV

AckAgain2(t) ==
    /\ At(t, "ws_again2")
    /\ IF gone[loc[t].c]
       THEN Abandon(t, On(t, "A"), "op_end")
       ELSE Call(t, "wt_state", "ws_taken") /\ UNCHANGED loc
    /\ UNCHANGED sharedV

\* ---------------------------------------------------------------------------
\* Receiver::recv (unbounded.rs:332-385, bounded.rs:546-598) and recv_deadline
\* (unbounded.rs:398-471, bounded.rs:611-696; loc[t].dl): one shape in both flavors.
\* ---------------------------------------------------------------------------

\* A last look at the queue, whose answer is the operation's: `return self.try_recv()`.
\* (Planted defect: "ended" is answered without it.)
LastLook(t) ==
    /\ loc' = [loc EXCEPT ![t].res = "end"]
    /\ IF "no_last_look" \in Seeded THEN Jump(t, "op_end") ELSE Call(t, "tr_head", "op_end")

RecvFirst(t) ==
    /\ At(t, "rv_first")
    /\ Jump(t, IF loc[t].msg /= NULL THEN "op_end" ELSE "rv_disc")
    /\ UNCHANGED <<sharedV, loc>>

\* unbounded.rs:338, 381 and bounded.rs:555, 594: disconnected.load, before the loop and at
\* the end of each round of it
RecvDisc(t) ==
    /\ At(t, "rv_disc")
    /\ IF disc[loc[t].c]
       THEN LastLook(t) /\ UNCHANGED sigV
       ELSE Register(t, On(t, "R"), "rv_look")
    /\ UNCHANGED <<queueV, roomV, handV, listV, partyV, ghostV>>

\* unbounded.rs:349, bounded.rs:566: the queue again after the registration. (Planted defect:
\* not looked at.)
RecvLook(t) ==
    /\ At(t, "rv_look")
    /\ IF "no_recheck" \in Seeded THEN Jump(t, "rv_disc2") ELSE Call(t, "tr_head", "rv_got")
    /\ UNCHANGED <<sharedV, loc>>

RecvGot(t) ==
    /\ At(t, "rv_got")
    /\ IF loc[t].msg /= NULL
       THEN Abandon(t, On(t, "R"), "op_end")
       ELSE Jump(t, "rv_disc2") /\ UNCHANGED loc
    /\ UNCHANGED sharedV

\* unbounded.rs:357, bounded.rs:573: disconnected.load after the registration, then the wait
RecvDisc2(t) ==
    /\ At(t, "rv_disc2")
    /\ IF disc[loc[t].c]
       THEN Abandon(t, On(t, "R"), "rv_last")
       ELSE Call(t, "wt_state", "rv_woke") /\ UNCHANGED loc
    /\ UNCHANGED sharedV

RecvLast(t) ==
    /\ At(t, "rv_last")
    /\ LastLook(t)
    /\ UNCHANGED sharedV

\* unbounded.rs:365, bounded.rs:580: woken: the queue again. unbounded.rs:432-436,
\* bounded.rs:657-661: the deadline passed: the entry is withdrawn first.
RecvWoke(t) ==
    /\ At(t, "rv_woke")
    /\ IF loc[t].out
       THEN Abandon(t, On(t, "R"), "rv_over")
       ELSE /\ Call(t, "tr_head", "rv_first")
            /\ loc' = [loc EXCEPT ![t].sg = NULL, ![t].at = 0]
    /\ UNCHANGED sharedV

RecvOver(t) ==
    /\ At(t, "rv_over")
    /\ Call(t, "tr_head", "rv_got2")
    /\ UNCHANGED <<sharedV, loc>>

RecvGot2(t) ==
    /\ At(t, "rv_got2")
    /\ Jump(t, IF loc[t].msg /= NULL THEN "op_end" ELSE "rv_disc3")
    /\ UNCHANGED <<sharedV, loc>>

\* unbounded.rs:440-450, bounded.rs:665-675: disconnected.load after the deadline
RecvDisc3(t) ==
    /\ At(t, "rv_disc3")
    /\ IF disc[loc[t].c] THEN LastLook(t) ELSE End(t, "timeout")
    /\ UNCHANGED sharedV

\* ---------------------------------------------------------------------------
\* The drop of a handle
\* ---------------------------------------------------------------------------

\* Sender::drop, unbounded.rs:127-133, bounded.rs:94-102
DropTx(t) ==
    /\ At(t, "dt_count")
    /\ sc' = [sc EXCEPT ![loc[t].c] = @ - 1]
    /\ Jump(t, IF sc[loc[t].c] = 1 THEN "dt_disc" ELSE "op_end")
    /\ UNCHANGED <<queueV, roomV, rc, disc, gone, listV, sigV, partyV, ghostV, loc>>

\* 130, 96: disconnected.store, then every receiver is woken. (Planted defect: one is.)
DropTxDisc(t) ==
    /\ At(t, "dt_disc")
    /\ disc' = [disc EXCEPT ![loc[t].c] = TRUE]
    /\ loc' = [loc EXCEPT ![t].l = On(t, "R")]
    /\ Call(t, IF "disc_one" \in Seeded THEN "no_count" ELSE "na_count", "op_end")
    /\ UNCHANGED <<queueV, roomV, sc, rc, gone, listV, sigV, partyV, ghostV>>

\* Receiver::drop, unbounded.rs:154-163, bounded.rs:123-134
DropRx(t) ==
    /\ At(t, "dr_count")
    /\ rc' = [rc EXCEPT ![loc[t].c] = @ - 1]
    /\ Jump(t, IF rc[loc[t].c] = 1 THEN "dr_gone" ELSE "op_end")
    /\ UNCHANGED <<queueV, roomV, sc, disc, gone, listV, sigV, partyV, ghostV, loc>>

\* unbounded.rs:160: receivers_gone.store, then what is queued is dropped. bounded.rs:125-129:
\* the store, then every sender that waits for room is woken.
DropRxGone(t) ==
    /\ At(t, "dr_gone")
    /\ gone' = [gone EXCEPT ![loc[t].c] = TRUE]
    /\ IF Bounded(loc[t].c)
       THEN Call(t, "na_count", "dr_acks") /\ loc' = [loc EXCEPT ![t].l = On(t, "S")]
       ELSE Call(t, "tr_head", "dr_drain") /\ UNCHANGED loc
    /\ UNCHANGED <<queueV, roomV, sc, rc, disc, listV, sigV, partyV, ghostV>>

\* bounded.rs:130-132: and every send of a rendezvous. (A suggested fix then drops what is
\* queued, as the unbounded flavor does.)
DropRxAcks(t) ==
    /\ At(t, "dr_acks")
    /\ LET then == IF "drain_bounded" \in Fix THEN "dr_more" ELSE "op_end" IN
       IF Rendezvous(loc[t].c)
       THEN Call(t, "na_count", then) /\ loc' = [loc EXCEPT ![t].l = On(t, "A")]
       ELSE Jump(t, then) /\ UNCHANGED loc
    /\ UNCHANGED sharedV

DropRxMore(t) ==
    /\ At(t, "dr_more")
    /\ Call(t, "tr_head", "dr_drain")
    /\ UNCHANGED <<sharedV, loc>>

\* unbounded.rs:161: until the queue answers empty
DropRxDrain(t) ==
    /\ At(t, "dr_drain")
    /\ IF loc[t].msg /= NULL THEN Call(t, "tr_head", "dr_drain") ELSE Jump(t, "op_end")
    /\ UNCHANGED <<sharedV, loc>>

BlockStep(t) ==
    \/ SendGone(t) \/ SendSent(t)
    \/ (At(t, "us_unsent") /\ Call(t, "qs_tail", "op_end") /\ UNCHANGED <<sharedV, loc>>)
    \/ BSendGone(t) \/ BSendLen(t) \/ BSendAgain(t) \/ BSendAgain2(t) \/ BSendReserve(t)
    \/ BSendTicket(t) \/ BSendSent(t)
    \/ AckTaken(t) \/ AckGone(t) \/ AckAgain(t) \/ AckAgain2(t)
    \/ RecvFirst(t) \/ RecvDisc(t) \/ RecvLook(t) \/ RecvGot(t) \/ RecvDisc2(t) \/ RecvLast(t)
    \/ RecvWoke(t) \/ RecvOver(t) \/ RecvGot2(t) \/ RecvDisc3(t)
    \/ DropTx(t) \/ DropTxDisc(t) \/ DropRx(t) \/ DropRxGone(t) \/ DropRxAcks(t)
    \/ DropRxMore(t) \/ DropRxDrain(t)

====
