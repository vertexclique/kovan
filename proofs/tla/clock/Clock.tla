---- MODULE Clock ----
(***************************************************************************)
(* The clock behind `after` and `tick` (kovan-channel/src/flavors/clock.rs) *)
(* and the receives that read it: Clock::take, Clock::wait under recv and    *)
(* recv_deadline, the clock branch of recv_async (flavors/bounded.rs), and   *)
(* an arm of select! (select.rs). One shared word, the due time; receivers   *)
(* race for the message that is due; a task that waits is woken by the       *)
(* runtime's timer (set_timer), or asks to be polled again without one.      *)
(*                                                                          *)
(* One action per access of the due word and per reading of the clock. Time  *)
(* is a number that a step of its own moves on by one, up to the case's end. *)
(* The channel's inner queue is always empty (it has no sender), so its      *)
(* loads are left out; so is a due time past the end of the clock's range,   *)
(* but for the sentinel NEVER. README.md has the code map.                   *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Case,       \* the name of the case a configuration checks (This, below)
    NULL,
    Mutation    \* "none", or the defect planted in the model

ASSUME Mutation \in {"none",
    \* the code before its fixes
    "wait_two_reads",      \* Clock::wait reads the due word for the end, and again for its sleep
    "poll_over_is_never",  \* recv_async answers Pending for an `after` taken since its last look
    "select_due_last",     \* select! reads the due times after its re-check
    "timer_first_waker",   \* recv_async tells the timer of another due time, not of another waker
    \* planted, to check the checks
    "due_store",           \* take stores the next due time: no compare-and-swap
    "early",               \* take delivers one unit before the message is due
    "no_last_take",        \* recv_async ends without its last take
    "deaf_deadline",       \* Clock::wait sleeps past its deadline
    "no_cap"}              \* a tick's next due time past the clock's range is not made NEVER

\* Clock::due's special values: at or past DONE nothing comes due.
NEVER == 1001
DONE  == 1000

\* A case: the first due time, the period (0: an `after`), how far the clock runs, whether a
\* runtime installed its timer (set_timer), and what each receiver does. `extra`: how often a
\* pending future may be polled again with another waker.
Op(o)      == [op |-> o, deadline |-> 0, extra |-> 0]
Until(d)   == [op |-> "until", deadline |-> d, extra |-> 0]
Repoll(n)  == [op |-> "async", deadline |-> 0, extra |-> n]
This ==
  CASE Case = "after" ->
         [first |-> 2, period |-> 0, end |-> 3, timer |-> TRUE,
          prog |-> << <<Op("try"), Op("recv")>>, <<Op("async")>>, <<Until(1)>> >>]
    [] Case = "tick" ->
         [first |-> 1, period |-> 2, end |-> 4, timer |-> TRUE,
          prog |-> << <<Op("recv")>>, <<Op("async")>>, <<Until(2), Op("try")>> >>]
    [] Case = "select" ->
         [first |-> 1, period |-> 0, end |-> 2, timer |-> TRUE,
          prog |-> << <<Op("select")>>, <<Op("select")>>, <<Op("try")>> >>]
    [] Case = "select_tick" ->
         [first |-> 1, period |-> 2, end |-> 4, timer |-> TRUE,
          prog |-> << <<Op("select")>>, <<Op("select")>> >>]
    [] Case = "no_timer" ->
         [first |-> 1, period |-> 0, end |-> 2, timer |-> FALSE,
          prog |-> << <<Op("async")>>, <<Op("async")>> >>]
    [] Case = "never" ->
         [first |-> NEVER, period |-> 2, end |-> 2, timer |-> TRUE,
          prog |-> << <<Op("try"), Until(1)>>, <<Op("async")>> >>]
    [] Case = "far" ->
         [first |-> 2, period |-> 1000, end |-> 2, timer |-> TRUE, prog |-> << <<Op("try")>> >>]
    \* one receiver takes the message while another gets ready to wait for it
    [] Case = "taken_recv" ->
         [first |-> 1, period |-> 0, end |-> 1, timer |-> TRUE,
          prog |-> << <<Op("recv")>>, <<Op("try")>> >>]
    [] Case = "taken_async" ->
         [first |-> 1, period |-> 0, end |-> 1, timer |-> TRUE,
          prog |-> << <<Op("async")>>, <<Op("try")>> >>]
    [] Case = "taken_select" ->
         [first |-> 1, period |-> 0, end |-> 1, timer |-> TRUE,
          prog |-> << <<Op("select")>>, <<Op("try")>> >>]
    \* a task polled with another waker before its message is due
    [] Case = "waker" ->
         [first |-> 1, period |-> 0, end |-> 2, timer |-> TRUE,
          prog |-> << <<Repoll(1)>> >>]
    [] Case = "waker_tick" ->
         [first |-> 1, period |-> 1, end |-> 3, timer |-> TRUE,
          prog |-> << <<Repoll(1)>>, <<Op("async"), Op("async")>> >>]

Parties == 1..Len(This.prog)
Period  == This.period
MaxNow  == This.end
After   == Period = 0

VARIABLES
    now,        \* the clock
    due,        \* Clock::due
    timers,     \* what the runtime's timer holds: [at, p, w]: wake waker w of p once `at` passed
    wok, wkr,   \* per task: whether the waker of its last poll was woken, and its number
    pc, loc, ip, xp,
    given,      \* history: the due times delivered
    err         \* history: what must never happen

vars == <<now, due, timers, wok, wkr, pc, loc, ip, xp, given, err>>
sharedV == <<now, due, timers, wok, wkr, given, err>>

LocInit == [op |-> "none", deadline |-> 0, d |-> 0, n |-> 0, kept |-> 0, until |-> NULL,
            sched |-> NULL, live |-> FALSE, ready |-> FALSE, ret |-> "none", res |-> "none",
            msg |-> NULL]

Init ==
    /\ now = 0
    /\ due = This.first
    /\ timers = {}
    /\ wok = [p \in Parties |-> FALSE]
    /\ wkr = [p \in Parties |-> 1]
    /\ pc = [p \in Parties |-> "idle"]
    /\ loc = [p \in Parties |-> LocInit]
    /\ ip = [p \in Parties |-> 1]
    /\ xp = [p \in Parties |-> 0]
    /\ given = {}
    /\ err = {}

At(p, l) == pc[p] = l
Go(p, l) == pc' = [pc EXCEPT ![p] = l]
Over(p)  == ip[p] > Len(This.prog[p])
Rest     == UNCHANGED <<ip, xp>>
End(p, r) == Go(p, "op_end") /\ loc' = [loc EXCEPT ![p].res = r, ![p].kept = 0]

\* ---------------------------------------------------------------------------
\* Clock::take. Answers in loc[p].msg; goes on at loc[p].ret.
\* ---------------------------------------------------------------------------

Take(p, r) == Go(p, "tk_load") /\ loc' = [loc EXCEPT ![p].ret = r, ![p].msg = NULL]

Answer(p) == Go(p, loc[p].ret) /\ loc' = [loc EXCEPT ![p].d = 0, ![p].n = 0]

\* due.load: nothing comes due
TakeLoad(p) ==
    /\ At(p, "tk_load")
    /\ IF due >= DONE
       THEN Answer(p)
       ELSE Go(p, "tk_now") /\ loc' = [loc EXCEPT ![p].d = due]
    /\ UNCHANGED sharedV /\ Rest

\* The clock is read once, for every round of the loop. (early: a message is taken one unit
\* before it is due.)
TakeNow(p) ==
    /\ At(p, "tk_now")
    /\ IF now + (IF Mutation = "early" THEN 1 ELSE 0) < loc[p].d
       THEN Answer(p)
       ELSE Go(p, "tk_swap") /\ loc' = [loc EXCEPT ![p].n = now]
    /\ UNCHANGED sharedV /\ Rest

\* The exchange of the due time. Lost: the test again, with what is there now. (It is a weak
\* exchange, which may also fail with the value unchanged: the same test, and again. due_store:
\* a store. no_cap: a due time past the clock's range is not made NEVER.)
TakeSwap(p) ==
    /\ At(p, "tk_swap")
    /\ LET d == loc[p].d
           next == IF After THEN DONE
                   ELSE IF loc[p].n + Period >= DONE /\ Mutation # "no_cap" THEN NEVER
                   ELSE loc[p].n + Period
       IN IF due = d \/ Mutation = "due_store"
          THEN /\ due' = next
               /\ given' = given \cup {d}
               /\ err' = err \cup (IF d \in given THEN {"twice"} ELSE {})
                             \cup (IF now < d THEN {"early"} ELSE {})
                             \cup (IF ~After /\ next # NEVER /\ next < d + Period /\ now >= d
                                   THEN {"gap"} ELSE {})
               /\ Go(p, loc[p].ret)
               /\ loc' = [loc EXCEPT ![p].msg = d, ![p].d = 0, ![p].n = 0]
          ELSE /\ UNCHANGED <<due, given, err>>
               /\ IF due >= DONE \/ loc[p].n < due
                  THEN Answer(p)
                  ELSE UNCHANGED pc /\ loc' = [loc EXCEPT ![p].d = due]
    /\ UNCHANGED <<now, timers, wok, wkr>> /\ Rest

\* ---------------------------------------------------------------------------
\* Clock::is_disconnected of an `after`: DONE, or due by now: two loads of the due word and a
\* reading of the clock. Goes to `yes` or `no`. (A tick answers false at once.)
\* ---------------------------------------------------------------------------

\* the first load
DiscLoad(p, here, yes, no, then) ==
    /\ At(p, here)
    /\ IF After THEN (IF due = DONE THEN Go(p, yes) ELSE Go(p, then)) ELSE Go(p, no)
    /\ UNCHANGED <<sharedV, loc>> /\ Rest

\* is_due: the due word; the clock is read only if there is a due time
IsDue(p, here, then, no) ==
    /\ At(p, here)
    /\ IF due < DONE
       THEN Go(p, then) /\ loc' = [loc EXCEPT ![p].d = due]
       ELSE Go(p, no) /\ UNCHANGED loc
    /\ UNCHANGED sharedV /\ Rest

IsDueNow(p, here, yes, no) ==
    /\ At(p, here)
    /\ Go(p, IF now >= loc[p].d THEN yes ELSE no)
    /\ loc' = [loc EXCEPT ![p].d = 0]
    /\ UNCHANGED sharedV /\ Rest

\* ---------------------------------------------------------------------------
\* Clock::wait, for recv (no deadline) and recv_deadline
\* ---------------------------------------------------------------------------

Took(p, here, next) ==
    /\ At(p, here)
    /\ IF loc[p].msg /= NULL THEN End(p, "msg") ELSE Go(p, next) /\ UNCHANGED loc
    /\ UNCHANGED sharedV /\ Rest

WaitTake(p) == At(p, "wt_take") /\ Take(p, "wt_took") /\ UNCHANGED sharedV /\ Rest

HasDeadline(p) == loc[p].op = "until"

\* next(): one load of the due word says whether the channel is over, and until when to sleep
WaitNext(p) ==
    /\ At(p, "wt_next")
    /\ IF due = DONE
       THEN IF HasDeadline(p) THEN Go(p, "ud_load") /\ UNCHANGED loc ELSE End(p, "end")
       ELSE Go(p, "wt_now") /\ loc' = [loc EXCEPT ![p].kept = due]
    /\ UNCHANGED sharedV /\ Rest

\* the clock, against the deadline
WaitNow(p) ==
    /\ At(p, "wt_now")
    /\ IF HasDeadline(p) /\ now >= loc[p].deadline
       THEN Go(p, "ud_load") /\ loc' = [loc EXCEPT ![p].kept = 0]
       ELSE Go(p, "wt_until") /\ UNCHANGED loc
    /\ UNCHANGED sharedV /\ Rest

\* Until when to sleep: the due time read above, the deadline, the earlier of two; with
\* neither, for good. (wait_two_reads: the due word, read again. deaf_deadline: the deadline is
\* left out.)
WaitUntil(p) ==
    /\ At(p, "wt_until")
    /\ LET d == IF Mutation = "wait_two_reads" THEN due ELSE loc[p].kept
           ends == (IF d < DONE THEN {d} ELSE {})
                     \cup (IF HasDeadline(p) /\ Mutation # "deaf_deadline"
                           THEN {loc[p].deadline} ELSE {})
       IN loc' = [loc EXCEPT ![p].kept = 0, ![p].until =
                    IF ends = {} THEN NULL ELSE CHOOSE x \in ends : \A y \in ends : x <= y]
    /\ Go(p, "wt_sleep")
    /\ UNCHANGED sharedV /\ Rest

\* thread::sleep until then (a park with no time to wake at never ends), and the loop again;
\* for select!, signal.wait_deadline and its loop
WaitSleep(p) ==
    /\ At(p, "wt_sleep")
    /\ loc[p].until /= NULL /\ now >= loc[p].until
    /\ Go(p, IF loc[p].op = "select" THEN "sl_take" ELSE "wt_take")
    /\ loc' = [loc EXCEPT ![p].until = NULL]
    /\ UNCHANGED sharedV /\ Rest

\* recv_deadline after the wait: the deadline passed, or the message was taken by another:
\* is_disconnected, and then one more take.
UntilDisc(p) ==
    \/ DiscLoad(p, "ud_load", "ud_take", "ud_over", "ud_due")
    \/ IsDue(p, "ud_due", "ud_now", "ud_over") \/ IsDueNow(p, "ud_now", "ud_take", "ud_over")
UntilTake(p) == At(p, "ud_take") /\ Take(p, "ud_took") /\ UNCHANGED sharedV /\ Rest
UntilEnd(p) ==
    /\ \/ At(p, "ud_took") /\ End(p, IF loc[p].msg /= NULL THEN "msg" ELSE "end")
       \/ At(p, "ud_over") /\ End(p, "timeout")
    /\ UNCHANGED sharedV /\ Rest

\* ---------------------------------------------------------------------------
\* recv_async's clock branch
\* ---------------------------------------------------------------------------

\* take; then is_disconnected and one more take. (no_last_take: "ended" without it.)
PollTake(p)  == At(p, "po_take") /\ Take(p, "po_took") /\ UNCHANGED sharedV /\ Rest
PollDisc(p) ==
    LET last == IF Mutation = "no_last_take" THEN "po_last" ELSE "po_take2" IN
    \/ DiscLoad(p, "po_disc", last, "po_next", "po_disc2")
    \/ IsDue(p, "po_disc2", "po_disc3", "po_next") \/ IsDueNow(p, "po_disc3", last, "po_next")
PollTake2(p) == At(p, "po_take2") /\ Take(p, "po_last") /\ UNCHANGED sharedV /\ Rest
PollLast(p) ==
    /\ At(p, "po_last")
    /\ End(p, IF loc[p].msg /= NULL THEN "msg" ELSE "end")
    /\ UNCHANGED sharedV /\ Rest

\* next(): one load. Over: another receiver took the message since, None (poll_over_is_never:
\* Pending). Never: Pending. A due time, with a timer: the waker is given to it, unless this due
\* time and this waker were given before (timer_first_waker: unless this due time was, with
\* whatever waker that poll had). Without a timer: the task asks to be polled again at once.
PollNext(p) ==
    /\ At(p, "po_next")
    /\ LET key == IF Mutation = "timer_first_waker" THEN <<due, 0>> ELSE <<due, wkr[p]>> IN
       IF due = DONE /\ Mutation # "poll_over_is_never"
       THEN End(p, "end") /\ UNCHANGED <<timers, wok>>
       ELSE /\ Go(p, "pending")
            /\ IF due >= DONE
               THEN UNCHANGED <<timers, wok, loc>>
               ELSE IF This.timer
               THEN /\ timers' = IF loc[p].sched = key THEN timers
                                 ELSE timers \cup {[at |-> due, p |-> p, w |-> wkr[p]]}
                    /\ loc' = [loc EXCEPT ![p].sched = key]
                    /\ UNCHANGED wok
               ELSE wok' = [wok EXCEPT ![p] = TRUE] /\ UNCHANGED <<timers, loc>>
    /\ UNCHANGED <<now, due, wkr, given, err>> /\ Rest

\* The executor: the next poll, with the waker of the last one once that was woken, or at any
\* time with another.
Poll(p) ==
    /\ At(p, "pending")
    /\ \/ wok[p] /\ UNCHANGED <<wkr, xp>>
       \/ /\ xp[p] < This.prog[p][ip[p] - 1].extra
          /\ wkr' = [wkr EXCEPT ![p] = @ + 1]
          /\ xp' = [xp EXCEPT ![p] = @ + 1]
    /\ wok' = [wok EXCEPT ![p] = FALSE]
    /\ Go(p, "po_take")
    /\ UNCHANGED <<now, due, timers, given, err, loc, ip>>

\* ---------------------------------------------------------------------------
\* select! on this channel alone, with a `disconnected` arm. (An arm of another channel that
\* never delivers and never disconnects changes one thing: the end by "every channel
\* disconnected" is not reached. It is left out.)
\* ---------------------------------------------------------------------------

\* 1. try
SelTake(p) == At(p, "sl_take") /\ Take(p, "sl_took") /\ UNCHANGED sharedV /\ Rest
\* every channel disconnected: one more try, then the `disconnected` arm
SelDisc(p) ==
    \/ DiscLoad(p, "sl_disc", "sl_take2", "sl_reg", "sl_disc_due")
    \/ IsDue(p, "sl_disc_due", "sl_disc_now", "sl_reg")
    \/ IsDueNow(p, "sl_disc_now", "sl_take2", "sl_reg")
SelTake2(p) == At(p, "sl_take2") /\ Take(p, "sl_last") /\ UNCHANGED sharedV /\ Rest
SelLast(p) ==
    /\ At(p, "sl_last")
    /\ End(p, IF loc[p].msg /= NULL THEN "msg" ELSE "end")
    /\ UNCHANGED sharedV /\ Rest
\* 2. is_disconnected again: an arm that is gets no registration, and is not `live`
SelReg(p) ==
    \/ DiscLoad(p, "sl_reg", "sl_keep", "sl_live", "sl_reg_due")
    \/ IsDue(p, "sl_reg_due", "sl_reg_now", "sl_live")
    \/ IsDueNow(p, "sl_reg_now", "sl_keep", "sl_live")
    \/ /\ At(p, "sl_live")
       /\ Go(p, "sl_keep") /\ loc' = [loc EXCEPT ![p].live = TRUE]
       /\ UNCHANGED sharedV /\ Rest
\* next_due: the due word, read before the re-check (select_due_last: after it, at sl_due)
SelKeep(p) ==
    /\ At(p, "sl_keep")
    /\ loc' = [loc EXCEPT ![p].kept = IF Mutation = "select_due_last" THEN 0 ELSE due]
    /\ Go(p, "sl_empty")
    /\ UNCHANGED sharedV /\ Rest
\* 3. is_empty: not due by now
SelEmpty(p) ==
    \/ IsDue(p, "sl_empty", "sl_empty_now", "sl_disc2")
    \/ IsDueNow(p, "sl_empty_now", "sl_ready", "sl_disc2")
    \/ /\ At(p, "sl_ready")
       /\ Go(p, "sl_disc2") /\ loc' = [loc EXCEPT ![p].ready = TRUE]
       /\ UNCHANGED sharedV /\ Rest
\* is_disconnected again; around again when a message is due, or when the arm is not one that a
\* message can still come from
SelDisc2(p) ==
    \/ DiscLoad(p, "sl_disc2", "sl_again", "sl_quit", "sl_disc2_due")
    \/ IsDue(p, "sl_disc2_due", "sl_disc2_now", "sl_quit")
    \/ IsDueNow(p, "sl_disc2_now", "sl_again", "sl_quit")
SelQuit(p) ==
    /\ \/ /\ At(p, "sl_again")
          /\ Go(p, "sl_take")
          /\ loc' = [loc EXCEPT ![p].ready = FALSE, ![p].live = FALSE, ![p].kept = 0]
       \/ /\ At(p, "sl_quit")
          /\ IF loc[p].ready \/ ~loc[p].live
             THEN /\ Go(p, "sl_take")
                  /\ loc' = [loc EXCEPT ![p].ready = FALSE, ![p].live = FALSE, ![p].kept = 0]
             ELSE /\ Go(p, "sl_due")
                  /\ loc' = [loc EXCEPT ![p].ready = FALSE, ![p].live = FALSE]
    /\ UNCHANGED sharedV /\ Rest
\* 4. a wait until the due time read, without one for good
SelDue(p) ==
    /\ At(p, "sl_due")
    /\ LET d == IF Mutation = "select_due_last" THEN due ELSE loc[p].kept IN
       loc' = [loc EXCEPT ![p].kept = 0, ![p].until = IF d < DONE THEN d ELSE NULL]
    /\ Go(p, "wt_sleep")
    /\ UNCHANGED sharedV /\ Rest

\* ---------------------------------------------------------------------------
\* The rest of the world
\* ---------------------------------------------------------------------------

Start(p) ==
    /\ At(p, "idle") /\ ~Over(p)
    /\ LET o == This.prog[p][ip[p]] IN
         /\ loc' = [loc EXCEPT ![p] =
                      [LocInit EXCEPT !.op = o.op, !.deadline = o.deadline, !.ret = "first"]]
         /\ wok' = IF o.op = "async" THEN [wok EXCEPT ![p] = FALSE] ELSE wok
         \* recv, recv_deadline and try_recv begin with try_recv, whose clock branch is a take
         /\ Go(p, IF o.op = "select" THEN "sl_take" ELSE IF o.op = "async" THEN "po_take"
                  ELSE "tk_load")
    /\ ip' = [ip EXCEPT ![p] = @ + 1]
    /\ xp' = [xp EXCEPT ![p] = 0]
    /\ UNCHANGED <<now, due, timers, wkr, given, err>>

First(p) ==
    /\ At(p, "first")
    /\ IF loc[p].msg /= NULL THEN End(p, "msg")
       ELSE IF loc[p].op = "try" THEN End(p, "none")
       ELSE Go(p, "wt_take") /\ UNCHANGED loc
    /\ UNCHANGED sharedV /\ Rest

Finish(p) ==
    /\ At(p, "op_end")
    /\ Go(p, "idle")
    /\ loc' = [loc EXCEPT ![p] = LocInit]
    /\ UNCHANGED sharedV /\ Rest

Step(p) ==
    \/ Start(p) \/ First(p) \/ Finish(p)
    \/ TakeLoad(p) \/ TakeNow(p) \/ TakeSwap(p)
    \/ WaitTake(p) \/ Took(p, "wt_took", "wt_next") \/ WaitNext(p) \/ WaitNow(p) \/ WaitUntil(p)
    \/ WaitSleep(p)
    \/ UntilDisc(p) \/ UntilTake(p) \/ UntilEnd(p)
    \/ PollTake(p) \/ Took(p, "po_took", "po_disc") \/ PollDisc(p) \/ PollTake2(p) \/ PollLast(p)
    \/ PollNext(p) \/ Poll(p)
    \/ SelTake(p) \/ Took(p, "sl_took", "sl_disc") \/ SelDisc(p) \/ SelTake2(p) \/ SelLast(p)
    \/ SelReg(p) \/ SelKeep(p) \/ SelEmpty(p) \/ SelDisc2(p) \/ SelQuit(p) \/ SelDue(p)

\* The clock moves on.
Tick == now < MaxNow /\ now' = now + 1
        /\ UNCHANGED <<due, timers, wok, wkr, pc, loc, ip, xp, given, err>>

\* The runtime's timer wakes a waker once its instant has passed.
FireOne(x) ==
    /\ now >= x.at
    /\ timers' = timers \ {x}
    /\ wok' = IF wkr[x.p] = x.w THEN [wok EXCEPT ![x.p] = TRUE] ELSE wok
    /\ UNCHANGED <<now, due, wkr, pc, loc, ip, xp, given, err>>
Fire == \E x \in timers : FireOne(x)

Next == Tick \/ Fire \/ \E p \in Parties : Step(p)
Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* Properties
\* ---------------------------------------------------------------------------

\* A due time is delivered to one receiver, an `after` once in all; the ticks are a period
\* apart at least.
ClockOnce == {"twice", "gap"} \cap err = {} /\ (After => Cardinality(given) <= 1)

\* No message is delivered before it is due.
NeverEarly == "early" \notin err

Ended(p) == pc[p] = "op_end"

\* A receive says the channel ended only of an `after` whose message was taken, and that its
\* deadline passed only when it has.
EndIsSound ==
    \A p \in Parties : Ended(p) =>
        /\ loc[p].res = "end" => (After /\ due = DONE)
        /\ loc[p].res = "timeout" => now >= loc[p].deadline

\* At rest: the clock has run to its end, no timer is left to fire, and every receiver is
\* through or waits.
Waiting(p) ==
    \/ pc[p] = "wt_sleep" /\ (loc[p].until = NULL \/ now < loc[p].until)
    \/ pc[p] = "pending" /\ ~wok[p]
AtRest ==
    /\ now = MaxNow
    /\ \A x \in timers : now < x.at
    /\ \A p \in Parties : Waiting(p) \/ (pc[p] = "idle" /\ Over(p))

\* At rest no receiver waits for a message that is due, or for one of an `after` that was
\* taken, or past its deadline.
NoLostWakeup ==
    AtRest => \A p \in Parties : Waiting(p) =>
        /\ due > now
        /\ due /= DONE
        /\ HasDeadline(p) => now < loc[p].deadline

TypeOK == due \in Nat /\ (due < DONE \/ due \in {DONE, NEVER}) /\ now \in 0..MaxNow

\* A premise check: violated when every receiver gets through.
NeverDone == ~\A p \in Parties : pc[p] = "idle" /\ Over(p)

====
