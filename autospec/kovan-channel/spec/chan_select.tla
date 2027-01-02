---- MODULE chan_select ----
(***************************************************************************)
(* select! without a `default` arm: select.rs:75-199. The arms are the       *)
(* channels loc[t].arms, in the order of the macro; loc[t].k is the arm a     *)
(* pass is at. (With a `default` arm, 40-58, it is one try_recv an arm.)      *)
(* Arms of `after` and `tick` have no wait list: they are in clock.tla.       *)
(***************************************************************************)
EXTENDS chan_async

Arms(t)     == Len(loc[t].arms)
Arm(t, k)   == loc[t].arms[k]
LastArm(t)  == loc[t].k = Arms(t)

\* A step at arm k: the operations of a channel read loc[t].c.
AtArm(r, k) == [r EXCEPT !.k = k, !.c = r.arms[k]]

\* 93-96: the loop's head: the arms are tried in order.
SelStart(t) ==
    /\ At(t, "sl_start")
    /\ loc' = [loc EXCEPT ![t] = [AtArm(@, 1) EXCEPT !.sg = NULL, !.quit = FALSE]]
    /\ Call(t, "tr_head", "sl_got")
    /\ UNCHANGED sharedV

\* A message ends the select!; a wakeup this pass began with is passed on first (85-91,
\* 97-99, 111-113). (Planted defects: it is not; the arms after this one are tried too.)
SelTaken(t) ==
    IF "select_two" \in Seeded /\ ~LastArm(t)
    THEN Call(t, "tr_head", "sl_got") /\ loc' = [loc EXCEPT ![t] = AtArm(@, loc[t].k + 1)]
    ELSE IF loc[t].woken /\ "select_keeps_wakeup" \notin Seeded
    THEN Jump(t, "sl_pass") /\ loc' = [loc EXCEPT ![t].k = 1]
    ELSE Jump(t, "op_end") /\ UNCHANGED loc

\* 96-103
SelGot(t) ==
    /\ At(t, "sl_got")
    /\ IF loc[t].msg /= NULL
       THEN SelTaken(t)
       ELSE IF LastArm(t)
       THEN Jump(t, "sl_disc") /\ loc' = [loc EXCEPT ![t] = AtArm(@, 1)]
       ELSE Call(t, "tr_head", "sl_got") /\ loc' = [loc EXCEPT ![t] = AtArm(@, loc[t].k + 1)]
    /\ UNCHANGED sharedV

\* 108: disconnected.load of each arm until one is not. All are: the arms are tried once more.
\* One is not: 130-133: a new signal, to register on every arm.
SelDisc(t) ==
    /\ At(t, "sl_disc")
    /\ IF disc[Arm(t, loc[t].k)]
       THEN /\ IF LastArm(t)
               THEN /\ loc' = [loc EXCEPT ![t] = AtArm(@, 1)]
                    /\ Call(t, "tr_head", "sl_last")
               ELSE /\ loc' = [loc EXCEPT ![t] = AtArm(@, loc[t].k + 1)]
                    /\ Jump(t, "sl_disc")
            /\ UNCHANGED sigV
       ELSE LET s == FreshSig(t) IN
            /\ SetFresh(t, s, FALSE)
            /\ loc' = [loc EXCEPT ![t] = [AtArm(@, 1) EXCEPT !.woken = FALSE, !.sg = s, !.live = 0]]
            /\ Jump(t, "sl_reg")
    /\ UNCHANGED <<queueV, roomV, handV, listV, partyV, ghostV>>

\* 109-121: a last try of each arm, then the end.
SelLast(t) ==
    /\ At(t, "sl_last")
    /\ IF loc[t].msg /= NULL
       THEN SelTaken(t)
       ELSE IF LastArm(t)
       THEN End(t, "end")
       ELSE Call(t, "tr_head", "sl_last") /\ loc' = [loc EXCEPT ![t] = AtArm(@, loc[t].k + 1)]
    /\ UNCHANGED sharedV

\* 134-136: disconnected.load; an arm that is not disconnected gets a registration.
SelReg(t) ==
    /\ At(t, "sl_reg")
    /\ LET c == Arm(t, loc[t].k) IN
       IF disc[c]
       THEN Jump(t, "sl_next") /\ UNCHANGED loc
       ELSE /\ Call(t, "rg_count", "sl_next")
            /\ loc' = [loc EXCEPT ![t].l = <<c, "R">>, ![t].live = @ + 1]
    /\ UNCHANGED sharedV

SelNext(t) ==
    /\ At(t, "sl_next")
    /\ IF LastArm(t)
       THEN /\ loc' = [loc EXCEPT ![t] = [AtArm(@, 1) EXCEPT !.ready = FALSE, !.now = 0]]
            /\ Call(t, "ie_head", "sl_empty")
       ELSE /\ loc' = [loc EXCEPT ![t] = AtArm(@, loc[t].k + 1)]
            /\ Jump(t, "sl_reg")
    /\ UNCHANGED sharedV

\* 151-153: is_empty of the arm
SelEmpty(t) ==
    /\ At(t, "sl_empty")
    /\ loc' = [loc EXCEPT ![t].ready = @ \/ ~loc[t].empty, ![t].empty = FALSE]
    /\ Jump(t, "sl_disc2")
    /\ UNCHANGED sharedV

\* 154-174: disconnected.load of the arm; after the last, whether to wait.
SelDisc2(t) ==
    /\ At(t, "sl_disc2")
    /\ LET r == [loc[t] EXCEPT !.now = IF disc[Arm(t, loc[t].k)] THEN @ ELSE @ + 1]
           quit == r.ready \/ r.live = 0 \/ r.now < r.live
           over == [r EXCEPT !.k = 1, !.quit = quit, !.ready = FALSE, !.live = 0, !.now = 0]
       IN IF ~LastArm(t)
          THEN Call(t, "ie_head", "sl_empty") /\ loc' = [loc EXCEPT ![t] = AtArm(r, r.k + 1)]
          ELSE /\ loc' = [loc EXCEPT ![t] = over]
               /\ IF quit THEN Jump(t, "sl_unreg") ELSE Call(t, "wt_state", "sl_unreg")
    /\ UNCHANGED sharedV

\* 165-167, 193-195: the signal is taken back from every arm.
SelUnreg(t) ==
    /\ At(t, "sl_unreg")
    /\ IF loc[t].k > Arms(t)
       THEN Jump(t, "sl_cancel") /\ UNCHANGED loc
       ELSE /\ Call(t, "un_count", "sl_unreg")
            /\ loc' = [loc EXCEPT ![t].l = <<Arm(t, loc[t].k), "R">>, ![t].k = @ + 1]
    /\ UNCHANGED sharedV

\* 168-173, 196: cancel (signal.rs:168-172). After a wait a lost one is this pass's wakeup;
\* without a wait it is passed on to every arm.
SelCancel(t) ==
    /\ At(t, "sl_cancel")
    /\ LET s == loc[t].sg
           waits == State(s) = "W"
       IN /\ sig' = IF waits THEN [sig EXCEPT ![s].st = "C"] ELSE sig
          /\ loc' = [loc EXCEPT ![t].sg = NULL, ![t].k = 1,
                                ![t].woken = IF loc[t].quit THEN FALSE ELSE ~waits]
          /\ Jump(t, IF loc[t].quit /\ ~waits THEN "sl_wakeall" ELSE "sl_start")
    /\ UNCHANGED <<queueV, roomV, handV, listV, nsig, partyV, ghostV>>

SelWakeAll(t) ==
    /\ At(t, "sl_wakeall")
    /\ IF loc[t].k > Arms(t)
       THEN Jump(t, "sl_start") /\ UNCHANGED loc
       ELSE /\ Call(t, "no_count", "sl_wakeall")
            /\ loc' = [loc EXCEPT ![t].l = <<Arm(t, loc[t].k), "R">>, ![t].k = @ + 1]
    /\ UNCHANGED sharedV

\* 85-91: pass_on: one waiter is woken on every arm that still holds a value.
SelPass(t) ==
    /\ At(t, "sl_pass")
    /\ IF loc[t].k > Arms(t)
       THEN Jump(t, "op_end") /\ UNCHANGED loc
       ELSE Call(t, "ie_head", "sl_passed") /\ loc' = [loc EXCEPT ![t] = AtArm(@, loc[t].k)]
    /\ UNCHANGED sharedV

SelPassed(t) ==
    /\ At(t, "sl_passed")
    /\ LET r == [loc[t] EXCEPT !.k = @ + 1, !.empty = FALSE] IN
       IF loc[t].empty
       THEN Jump(t, "sl_pass") /\ loc' = [loc EXCEPT ![t] = r]
       ELSE /\ Call(t, "no_count", "sl_pass")
            /\ loc' = [loc EXCEPT ![t] = [r EXCEPT !.l = <<Arm(t, loc[t].k), "R">>]]
    /\ UNCHANGED sharedV

SelectStep(t) ==
    \/ SelStart(t) \/ SelGot(t) \/ SelDisc(t) \/ SelLast(t) \/ SelReg(t) \/ SelNext(t)
    \/ SelEmpty(t) \/ SelDisc2(t) \/ SelUnreg(t) \/ SelCancel(t) \/ SelWakeAll(t)
    \/ SelPass(t) \/ SelPassed(t)

====
