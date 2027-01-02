---- MODULE chan_async ----
(***************************************************************************)
(* The futures of send_async (bounded.rs:315-434) and recv_async            *)
(* (unbounded.rs:537-602, bounded.rs:701-796), and AsyncWait                 *)
(* (waitlist.rs:424-471). A task and the executor that polls it are one      *)
(* party. A poll that answers Pending leaves it at "pending", where it may   *)
(* be polled again (OpPoll) or its future dropped (OpDrop).                  *)
(***************************************************************************)
EXTENDS chan_block

\* AsyncWait::finish, waitlist.rs:465-470: an entry that may be queued is withdrawn; then `r`.
Finish(t, l, r) ==
    IF loc[t].queued
    THEN Call(t, "ab_load", r) /\ loc' = [loc EXCEPT ![t].queued = FALSE, ![t].l = l]
    ELSE Jump(t, r) /\ UNCHANGED loc

\* The end of the operation, through `finish`.
Complete(t, l) == Finish(t, l, "op_end")

\* begin_poll, 442-446: with an entry queued, was_woken (signal.rs:467-469) says whether a
\* notifier took it out and gave this poll its wakeup. Then the operation's own first step.
BeginPoll(t) ==
    /\ At(t, "po_begin")
    /\ loc' = [loc EXCEPT ![t].queued = @ /\ State(loc[t].sg) /= "N", ![t].second = FALSE]
    /\ CASE loc[t].op = "recv_async" -> Call(t, "tr_head", "ra_got")
         [] loc[t].op = "send_async" -> Jump(t, IF loc[t].tkt = NULL THEN "sa_gone" ELSE "pt_taken")
    /\ UNCHANGED sharedV

\* AsyncWait::register, 450-461. With an entry queued the waker is stored in its signal and
\* that is all. Without one the signal is renewed if it was used (nobody else refers to it
\* then: its entry is gone; NULL is one that `finish` cancelled), the waker is stored, and an
\* entry is queued.
\* (A suggested fix looks at the signal again once the waker is in, and registers anew if a
\* notifier woke it since the poll began.)
AsyncRegister(t) ==
    /\ At(t, "ar_start")
    /\ IF loc[t].queued
       THEN /\ IF "waker_recheck" \in Fix
               THEN Call(t, "aw_take", "ar_check") /\ UNCHANGED loc
               ELSE Jump(t, "aw_take") /\ loc' = [loc EXCEPT ![t].l = NULL]
            /\ UNCHANGED sigV
       ELSE /\ Call(t, "aw_take", "ar_list")
            /\ IF loc[t].sg /= NULL /\ State(loc[t].sg) = "W"
               THEN UNCHANGED <<sigV, loc>>
               ELSE LET s == FreshSig(t) IN
                    SetFresh(t, s, TRUE) /\ loc' = [loc EXCEPT ![t].sg = s]
    /\ UNCHANGED <<queueV, roomV, handV, listV, partyV, ghostV>>

AsyncList(t) ==
    /\ At(t, "ar_list")
    /\ loc' = [loc EXCEPT ![t].queued = TRUE]
    /\ Jump(t, "rg_count")
    /\ UNCHANGED sharedV

\* The suggested fix "waker_recheck" only.
AsyncCheck(t) ==
    /\ At(t, "ar_check")
    /\ IF State(loc[t].sg) = "N"
       THEN Jump(t, "ar_start") /\ loc' = [loc EXCEPT ![t].queued = FALSE]
       ELSE Return(t) /\ loc' = [loc EXCEPT ![t].l = NULL]
    /\ UNCHANGED sharedV

\* ---------------------------------------------------------------------------
\* recv_async: unbounded.rs:552-586, bounded.rs:746-778
\* ---------------------------------------------------------------------------

\* unbounded.rs:556-559, 571-574, bounded.rs:748-751, 764-767
RecvPolled(t) ==
    /\ At(t, "ra_got")
    /\ IF loc[t].msg /= NULL
       THEN Complete(t, On(t, "R"))
       ELSE Jump(t, "ra_disc") /\ UNCHANGED loc
    /\ UNCHANGED sharedV

\* unbounded.rs:562-568, 576-585, bounded.rs:754-760, 769-778: disconnected.load; on the
\* first look the operation then registers and looks again, on the second it is Pending.
RecvPolledDisc(t) ==
    /\ At(t, "ra_disc")
    /\ IF disc[loc[t].c]
       THEN Finish(t, On(t, "R"), "rv_last")
       ELSE IF loc[t].second
       THEN Jump(t, "pending") /\ UNCHANGED loc
       ELSE /\ Call(t, "ar_start", "ra_again")
            /\ loc' = [loc EXCEPT ![t].second = TRUE, ![t].l = On(t, "R")]
    /\ UNCHANGED sharedV

RecvPollAgain(t) ==
    /\ At(t, "ra_again")
    /\ IF "no_recheck" \in Seeded THEN Jump(t, "ra_disc") ELSE Call(t, "tr_head", "ra_got")
    /\ UNCHANGED <<sharedV, loc>>

\* ---------------------------------------------------------------------------
\* send_async: bounded.rs:381-412, try_send 333-353
\* ---------------------------------------------------------------------------

\* `false` from try_send: on the first look the operation registers and looks again (397-402),
\* on the second it is Pending (411).
SendRefused(t) ==
    IF loc[t].second
    THEN Jump(t, "pending") /\ loc' = [loc EXCEPT ![t].room = 0]
    ELSE /\ Call(t, "ar_start", "sa_gone")
         /\ loc' = [loc EXCEPT ![t].second = TRUE, ![t].l = On(t, "S"), ![t].room = 0]

\* 388, 402: receivers_gone.load
PollGone(t) ==
    /\ At(t, "sa_gone")
    /\ IF gone[loc[t].c]
       THEN DropValue(t) /\ Complete(t, On(t, "S"))
       ELSE Jump(t, "sa_len") /\ UNCHANGED <<vst, loc>>
    /\ UNCHANGED <<queueV, roomV, handV, listV, sigV, partyV, lateV, ret, err>>

\* 335-336: len.load
PollLen(t) ==
    /\ At(t, "sa_len")
    /\ LET c == loc[t].c IN
       IF Full(c, len[c])
       THEN SendRefused(t)
       ELSE Jump(t, "sa_reserve") /\ loc' = [loc EXCEPT ![t].room = len[c]]
    /\ UNCHANGED sharedV

\* 337-342: the one exchange of len; lost, it answers as if the channel were full. (A
\* suggested fix loads len again.)
PollReserve(t) ==
    /\ At(t, "sa_reserve")
    /\ LET c == loc[t].c IN
       IF len[c] = loc[t].room
       THEN /\ len' = [len EXCEPT ![c] = @ + 1]
            /\ loc' = [loc EXCEPT ![t].room = 0]
            /\ IF Rendezvous(c) THEN Jump(t, "sa_ticket") ELSE Call(t, "qs_tail", "sa_sent")
       ELSE /\ UNCHANGED len
            /\ IF "send_retry" \in Fix
               THEN Jump(t, "sa_len") /\ loc' = [loc EXCEPT ![t].room = 0]
               ELSE SendRefused(t)
    /\ UNCHANGED <<queueV, sent, taken, handV, listV, sigV, partyV, ghostV>>

\* 342 (234-239)
PollTicket(t) ==
    /\ At(t, "sa_ticket")
    /\ LET c == loc[t].c IN
         /\ sent' = [sent EXCEPT ![c] = @ + 1]
         /\ loc' = [loc EXCEPT ![t].tkt = sent[c]]
    /\ Call(t, "qs_tail", "sa_sent")
    /\ UNCHANGED <<queueV, len, taken, handV, listV, sigV, partyV, ghostV>>

\* 347-349: one receiver is woken
PollSent(t) ==
    /\ At(t, "sa_sent")
    /\ loc' = [loc EXCEPT ![t].l = On(t, "R")]
    /\ Call(t, "no_count", "sa_done")
    /\ UNCHANGED sharedV

\* 389-394, 403-408: the wait for room is over; a rendezvous send waits for its value to be
\* taken (poll_taken, 359-375), whose begin_poll finds no entry queued.
PollDone(t) ==
    /\ At(t, "sa_done")
    /\ Finish(t, On(t, "S"), IF Rendezvous(loc[t].c) /\ "ack_early" \notin Seeded
                             THEN "pt_begin" ELSE "op_end")
    /\ UNCHANGED sharedV

PollTakenBegin(t) ==
    /\ At(t, "pt_begin")
    /\ loc' = [loc EXCEPT ![t].second = FALSE]
    /\ Jump(t, "pt_taken")
    /\ UNCHANGED sharedV

\* 364, 370: taken.load
PollTaken(t) ==
    /\ At(t, "pt_taken")
    /\ IF taken[loc[t].c] > loc[t].tkt
       THEN Complete(t, On(t, "A"))
       ELSE Jump(t, "pt_gone") /\ UNCHANGED loc
    /\ UNCHANGED sharedV

\* 364-374: receivers_gone.load; register and look again, or Pending
PollTakenGone(t) ==
    /\ At(t, "pt_gone")
    /\ IF gone[loc[t].c]
       THEN Complete(t, On(t, "A"))
       ELSE IF loc[t].second
       THEN Jump(t, "pending") /\ UNCHANGED loc
       ELSE /\ Call(t, "ar_start", "pt_taken")
            /\ loc' = [loc EXCEPT ![t].second = TRUE, ![t].l = On(t, "A")]
    /\ UNCHANGED sharedV

\* ---------------------------------------------------------------------------
\* The executor and the owner of the future
\* ---------------------------------------------------------------------------

\* The next poll, with waker `w`: the last poll's once that was woken, or, as Future::poll
\* allows, this one or another at any time. The flag says whether `w` is woken from now on.
OpPoll(t, w) ==
    /\ At(t, "pending")
    /\ wok' = [wok EXCEPT ![t] = FALSE]
    /\ wkr' = [wkr EXCEPT ![t] = w]
    /\ Jump(t, "po_begin")
    /\ UNCHANGED <<queueV, roomV, handV, listV, sigV, tok, ghostV, loc>>

\* The future is dropped while pending: bounded.rs:418-425, 784-788, unbounded.rs:591-595. A
\* value not sent yet goes with it.
OpDrop(t) ==
    /\ At(t, "pending")
    /\ LET r    == loc[t]
           side == IF r.op = "recv_async" THEN "R" ELSE IF r.tkt = NULL THEN "S" ELSE "A"
           to   == IF r.queued THEN [r EXCEPT !.queued = FALSE, !.l = On(t, side)] ELSE r
       IN /\ loc' = [loc EXCEPT ![t] = [to EXCEPT !.res = "cancelled"]]
          /\ IF r.queued THEN Call(t, "ab_load", "op_end") ELSE Jump(t, "op_end")
          /\ vst' = IF r.op = "send_async" /\ r.tkt = NULL
                    THEN [vst EXCEPT ![r.v] = "dropped"] ELSE vst
    /\ UNCHANGED <<queueV, roomV, handV, listV, sigV, partyV, lateV, ret, err>>

AsyncStep(t) ==
    \/ BeginPoll(t) \/ AsyncRegister(t) \/ AsyncList(t) \/ AsyncCheck(t)
    \/ RecvPolled(t) \/ RecvPolledDisc(t) \/ RecvPollAgain(t)
    \/ PollGone(t) \/ PollLen(t) \/ PollReserve(t) \/ PollTicket(t) \/ PollSent(t)
    \/ PollDone(t) \/ PollTakenBegin(t) \/ PollTaken(t) \/ PollTakenGone(t)

====
