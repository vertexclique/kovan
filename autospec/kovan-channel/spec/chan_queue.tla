---- MODULE chan_queue ----
(***************************************************************************)
(* The queue of a channel: a Michael and Scott queue on kovan's Atomic     *)
(* (unbounded.rs), and what a bounded channel adds to a receive            *)
(* (bounded.rs:505-531). The channel is loc[t].c; a send's value loc[t].v.  *)
(* Every access is one action. A node stays readable while a thread that   *)
(* may have loaded it is at work: kovan's contract (the guard of            *)
(* unbounded.rs:201, 268, 475).                                             *)
(***************************************************************************)
EXTENDS chan_wait

\* ---------------------------------------------------------------------------
\* Sender::send from the tail on, unbounded.rs:203-248. Returns with the value linked.
\* ---------------------------------------------------------------------------

\* 204: tail.load
SendTail(t) ==
    /\ At(t, "qs_tail")
    /\ loc' = [loc EXCEPT ![t].tl = tail[loc[t].c]]
    /\ Jump(t, "qs_next")
    /\ UNCHANGED sharedV

\* 205: tail.next.load
SendNext(t) ==
    /\ At(t, "qs_next")
    /\ LET n == nxt[loc[t].c][loc[t].tl] IN
         /\ loc' = [loc EXCEPT ![t].n = n]
         /\ Jump(t, IF n = NULL THEN "qs_link" ELSE "qs_help")
    /\ UNCHANGED sharedV

\* 211-219: the exchange of tail.next that links the node. (Planted defects: a store in
\* its place; the node linked behind the head instead of the tail.)
SendLink(t) ==
    /\ At(t, "qs_link")
    /\ LET c == loc[t].c
           v == loc[t].v
           q == nxt[c]
           at == IF "link_front" \in Seeded THEN head[c] ELSE loc[t].tl
           behind == IF "link_front" \in Seeded THEN q[at] ELSE NULL
       IN IF q[at] = behind \/ "link_store" \in Seeded
          THEN /\ nxt' = [nxt EXCEPT ![c] = (v :> behind) @@ [q EXCEPT ![at] = v]]
               /\ vst' = [vst EXCEPT ![v] = "in"]
               /\ lateV' = IF gone[c] THEN lateV \cup {v} ELSE lateV
               /\ Jump(t, "qs_swing")
               /\ UNCHANGED loc
          ELSE /\ Jump(t, "qs_tail")
               /\ loc' = [loc EXCEPT ![t].tl = NULL, ![t].n = NULL]
               /\ UNCHANGED <<nxt, vst, lateV>>
    /\ UNCHANGED <<head, tail, roomV, handV, listV, sigV, partyV, ret, err>>

SwingTail(t, to) ==
    tail' = IF tail[loc[t].c] = loc[t].tl THEN [tail EXCEPT ![loc[t].c] = to] ELSE tail

\* 222-228: the tail is moved to the new node; another thread may have done it.
SendSwing(t) ==
    /\ At(t, "qs_swing")
    /\ SwingTail(t, loc[t].v)
    /\ loc' = [loc EXCEPT ![t].tl = NULL, ![t].n = NULL]
    /\ Return(t)
    /\ UNCHANGED <<nxt, head, roomV, handV, listV, sigV, partyV, ghostV>>

\* 240-246: a tail left behind is moved on.
SendHelp(t) ==
    /\ At(t, "qs_help")
    /\ SwingTail(t, loc[t].n)
    /\ loc' = [loc EXCEPT ![t].tl = NULL, ![t].n = NULL]
    /\ Jump(t, "qs_tail")
    /\ UNCHANGED <<nxt, head, roomV, handV, listV, sigV, partyV, ghostV>>

\* ---------------------------------------------------------------------------
\* Receiver::try_recv, unbounded.rs:267-326. Answers in loc[t].msg.
\* ---------------------------------------------------------------------------

\* 271: head.load
TryHead(t) ==
    /\ At(t, "tr_head")
    /\ loc' = [loc EXCEPT ![t].h = head[loc[t].c], ![t].msg = NULL]
    /\ Jump(t, "tr_tail")
    /\ UNCHANGED sharedV

\* 272: tail.load
TryTail(t) ==
    /\ At(t, "tr_tail")
    /\ loc' = [loc EXCEPT ![t].tl = tail[loc[t].c]]
    /\ Jump(t, "tr_next")
    /\ UNCHANGED sharedV

Forgotten(r) == [r EXCEPT !.h = NULL, !.tl = NULL, !.n = NULL]

\* 273-292: head.next.load, and what follows from the three loads. An answer "empty" given
\* while the queue holds a value is noted ("none"), and so is the case the code calls
\* inconsistent (290: a head that is not the tail and has nothing behind it). (Planted
\* defect: a head that is the tail is moved on too.)
TryNext(t) ==
    /\ At(t, "tr_next")
    /\ LET c == loc[t].c
           n == nxt[c][loc[t].h]
       IN IF loc[t].h = loc[t].tl /\ (n = NULL \/ "pass_tail" \notin Seeded)
          THEN IF n = NULL
               THEN /\ Return(t)
                    /\ loc' = [loc EXCEPT ![t] = Forgotten(@)]
                    /\ err' = IF InQueue(c) = {} THEN err ELSE err \cup {"none"}
               ELSE /\ Jump(t, "tr_help")
                    /\ loc' = [loc EXCEPT ![t].n = n]
                    /\ UNCHANGED err
          ELSE IF n = NULL
               THEN /\ Jump(t, "tr_head")
                    /\ loc' = [loc EXCEPT ![t] = Forgotten(@)]
                    /\ err' = err \cup {"behind"}
               ELSE /\ Jump(t, "tr_take")
                    /\ loc' = [loc EXCEPT ![t].n = n]
                    /\ UNCHANGED err
    /\ UNCHANGED <<queueV, roomV, handV, listV, sigV, partyV, vst, lateV, ret>>

\* 280-286: a tail left behind is moved on.
TryHelp(t) ==
    /\ At(t, "tr_help")
    /\ SwingTail(t, loc[t].n)
    /\ loc' = [loc EXCEPT ![t] = Forgotten(@)]
    /\ Jump(t, "tr_head")
    /\ UNCHANGED <<nxt, head, roomV, handV, listV, sigV, partyV, ghostV>>

\* 297-322: the exchange of the head. Its winner alone retires the old head and moves the
\* value out of the new one (307, 319), both seen by no other thread and so part of this
\* step. The drop of the last receiver takes values this way to drop them.
\* (Planted defects: a store in place of the exchange; the wrong node retired.)
TryTake(t) ==
    /\ At(t, "tr_take")
    /\ LET c == loc[t].c
           n == loc[t].n
           old == <<c, IF "retire_new" \in Seeded THEN n ELSE loc[t].h>>
       IN IF head[c] = loc[t].h \/ "head_store" \in Seeded
          THEN /\ head' = [head EXCEPT ![c] = n]
               /\ vst' = [vst EXCEPT ![n] = IF loc[t].op = "drop_rx" THEN "dropped" ELSE "out"]
               /\ ret' = ret \cup {old}
               /\ err' = err \cup (IF vst[n] = "in" THEN {} ELSE {"twice"})
                             \cup (IF old \in ret THEN {"retired twice"} ELSE {})
               /\ loc' = [loc EXCEPT ![t] = [Forgotten(@) EXCEPT !.msg = n, !.got = @ \cup {n}]]
               /\ IF Bounded(c)
                  THEN Jump(t, IF Rendezvous(c) /\ "ack_swap" \in Fix THEN "tr_taken" ELSE "tr_len")
                  ELSE Return(t)
          ELSE /\ Jump(t, "tr_head")
               /\ loc' = [loc EXCEPT ![t] = Forgotten(@)]
               /\ UNCHANGED <<head, vst, ret, err>>
    /\ UNCHANGED <<nxt, tail, roomV, handV, listV, sigV, partyV, lateV>>

\* ---------------------------------------------------------------------------
\* What a bounded channel's try_recv does with the value taken, bounded.rs:509-525
\* ---------------------------------------------------------------------------

\* 519-521: a rendezvous: one of the sends that wait for their value to be taken is woken.
\* (A suggested fix wakes them all: each waits for its own ticket.)
NotifyAcks(t) ==
    /\ Call(t, IF "ack_all" \in Fix THEN "na_count" ELSE "no_count", "tr_acked")
    /\ loc' = [loc EXCEPT ![t].l = <<loc[t].c, "A">>]

\* 511: the slot is given back. ("ack_swap": after the count of 514, not before it.)
TryLen(t) ==
    /\ At(t, "tr_len")
    /\ LET c == loc[t].c IN
         /\ len' = [len EXCEPT ![c] = @ - 1]
         /\ IF ~Rendezvous(c)
            THEN Jump(t, "no_count") /\ loc' = [loc EXCEPT ![t].l = <<c, "S">>]
            ELSE IF "ack_swap" \in Fix
            THEN NotifyAcks(t)
            ELSE Jump(t, "tr_taken") /\ UNCHANGED loc
    /\ UNCHANGED <<queueV, sent, taken, handV, listV, sigV, partyV, ghostV>>

\* 513-515: a rendezvous: the send of this value is done.
TryTaken(t) ==
    /\ At(t, "tr_taken")
    /\ taken' = [taken EXCEPT ![loc[t].c] = @ + 1]
    /\ IF "ack_swap" \in Fix THEN Jump(t, "tr_len") /\ UNCHANGED loc ELSE NotifyAcks(t)
    /\ UNCHANGED <<queueV, len, sent, handV, listV, sigV, partyV, ghostV>>

\* 522: then one sender that waits for room.
TryAcked(t) ==
    /\ At(t, "tr_acked")
    /\ loc' = [loc EXCEPT ![t].l = <<loc[t].c, "S">>]
    /\ Jump(t, "no_count")
    /\ UNCHANGED sharedV

\* ---------------------------------------------------------------------------
\* Receiver::is_empty, unbounded.rs:474-480 (bounded.rs:439-445). Answers in loc[t].empty.
\* ---------------------------------------------------------------------------

EmptyHead(t) ==
    /\ At(t, "ie_head")
    /\ loc' = [loc EXCEPT ![t].h = head[loc[t].c]]
    /\ Jump(t, "ie_tail")
    /\ UNCHANGED sharedV

EmptyTail(t) ==
    /\ At(t, "ie_tail")
    /\ loc' = [loc EXCEPT ![t].tl = tail[loc[t].c]]
    /\ Jump(t, "ie_next")
    /\ UNCHANGED sharedV

EmptyNext(t) ==
    /\ At(t, "ie_next")
    /\ LET r == loc[t] IN
         loc' = [loc EXCEPT ![t] =
                   [Forgotten(r) EXCEPT !.empty = (r.h = r.tl /\ nxt[r.c][r.h] = NULL)]]
    /\ Return(t)
    /\ UNCHANGED sharedV

QueueStep(t) ==
    \/ SendTail(t) \/ SendNext(t) \/ SendLink(t) \/ SendSwing(t) \/ SendHelp(t)
    \/ TryHead(t) \/ TryTail(t) \/ TryNext(t) \/ TryHelp(t) \/ TryTake(t)
    \/ TryLen(t) \/ TryTaken(t) \/ TryAcked(t)
    \/ EmptyHead(t) \/ EmptyTail(t) \/ EmptyNext(t)

====
