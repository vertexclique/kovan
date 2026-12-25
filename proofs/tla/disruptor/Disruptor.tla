---- MODULE Disruptor ----
(***************************************************************************)
(* The disruptor (kovan-queue/src/disruptor.rs and disruptor/wait.rs):     *)
(* producers that claim, write and publish the slots of a ring, consumers  *)
(* that wait for them through a barrier and a wait strategy, and the drop  *)
(* of the producer that alerts and joins the consumers. One action for     *)
(* each atomic step, transcribed from the code.                            *)
(*                                                                         *)
(* An event is named by its sequence. The busy-spin and the yielding       *)
(* strategy are one list of actions: their loops load the same words in    *)
(* the same order and differ in the pause only. A mutex and the set of     *)
(* threads asleep on the condition variable stand for the blocking         *)
(* strategy. Steps are sequentially consistent. A number at an action is a *)
(* line of disruptor.rs, one with "w:" before it a line of                 *)
(* disruptor/wait.rs.                                                      *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, Sequences, TLC

CONSTANTS
    Producers,      \* the threads that publish
    Consumers,      \* the threads that run a processor
    Closer,         \* the thread that drops the producer, once every publish returned
    N,              \* the slots of the ring: a power of two (134, 227)
    Multi,          \* TRUE: MultiProducerSequencer. FALSE: SingleProducerSequencer
    Blocking,       \* TRUE: BlockingWaitStrategy. FALSE: BusySpin and Yielding
    Behind,         \* the consumers whose barrier depends on the consumer Front (raw types); the
    Front,          \* others depend on the producers, as a Disruptor makes them (780-784)
    Gating,         \* the consumers whose sequences gate the ring
    Marks,          \* TRUE: a Disruptor started the consumers (run_to_its_end, 659-670), so a
                    \* handler's panic marks its consumer's sequence. FALSE: the program runs
                    \* the processors itself (run, 620-654), and nothing is marked
    StageDrop,      \* TRUE: a barrier is alerted once the one before is joined. FALSE: as the
                    \* producer's drop does, all are alerted, then all are joined (555-570)
    Spurious,       \* TRUE: a condition variable may wake without a signal
    PanicHandler,   \* TRUE: a handler may panic, which ends its thread
    PanicPin,       \* TRUE: the pin of a publish may panic (no thread ID left), caught
    GiveUp,         \* TRUE: a producer may stop between its claim and its publish (raw types)
    OverAnswer,     \* TRUE: a strategy of the user's that answers one sequence too much
    Mutation,       \* "none", or the one defect put back (see the README)
    NONE

VARIABLES
    claim,      \* the last sequence claimed (single: next_sequence 150-151, multi: 248)
    cursor,     \* single: the last sequence published (173)
    avail,      \* multi: per slot, the sequence published in it last (270)
    slot,       \* per slot, the sequence whose event is in it; -1 for the factory's (546-547)
    cseq,       \* per consumer, its sequence (585, 645)
    alerted,    \* per consumer, its barrier's flag (317)
    mutex,      \* who holds the blocking strategy's lock, or NONE (w:114)
    asleep,     \* the consumers asleep on the condition variable (w:116)
    pc, loc,    \* per thread: its next step and its local variables
    handled,    \* ghost: per consumer, how many events its handler got
    published,  \* ghost: the sequences whose publish was made
    gave,       \* ghost: the sequences claimed that nobody will publish
    dead,       \* the consumers whose handler panicked
    bad         \* ghost: the wrong reads and answers met so far

ring == <<claim, cursor, avail, slot>>
sync == <<alerted, mutex, asleep>>
ghosts == <<handled, published, gave, dead, bad>>
vars == <<ring, cseq, sync, pc, loc, ghosts>>

Threads == Producers \cup Consumers \cup {Closer}
Slots == 0 .. N - 1
INF == 1000                                  \* i64::MAX

ASSUME N \in {1, 2, 4, 8, 16, 32, 64} /\ Gating \subseteq Consumers /\ Behind \subseteq Consumers
ASSUME ~Multi => Cardinality(Producers) = 1

\* A fixed order of a set of consumers, Front first: the order of the gating list and of the
\* barriers (843, 851-856).
InOrder(S) == CHOOSE f \in [1 .. Cardinality(S) -> S] :
                /\ \A i, j \in DOMAIN f : i /= j => f[i] /= f[j]
                /\ Front \in S => f[1] = Front
Gates    == InOrder(Gating)
Barriers == InOrder(Consumers)

NoLoc == [seq |-> 0, k |-> 1, min |-> INF, next |-> 0, a |-> 0, s |-> 0]

FirstWait == IF Blocking THEN "wb_first" ELSE "ws_alert"

Init ==
    /\ claim = -1 /\ cursor = -1
    /\ avail = [i \in Slots |-> -1]
    /\ slot = [i \in Slots |-> -1]
    /\ cseq = [c \in Consumers |-> -1]
    /\ alerted = [c \in Consumers |-> FALSE]
    /\ mutex = NONE /\ asleep = {}
    /\ pc = [t \in Threads |-> IF t \in Consumers THEN FirstWait ELSE "idle"]
    /\ loc = [t \in Threads |-> NoLoc]
    /\ handled = [c \in Consumers |-> 0]
    /\ published = {} /\ gave = {} /\ dead = {} /\ bad = {}

Goto(t, l)      == pc' = [pc EXCEPT ![t] = l]
Local(t, f, x)  == loc' = [loc EXCEPT ![t][f] = x]
Check(ok, name) == bad' = IF ok THEN bad ELSE bad \cup {name}
Idx(s)          == s % N                     \* sequence & mask (269, 303)
Min(a, b)       == IF a < b THEN a ELSE b

\* A producer that returns from publish forgets its locals.
Leave(t, l) == Goto(t, l) /\ loc' = IF l = "idle" THEN [loc EXCEPT ![t] = NoLoc] ELSE loc

\* After the store of a publish or an alert: the signal (174, 271, 365), which only the
\* blocking strategy has a body for, and then back to the caller.
AfterSignal(t) == IF t = Closer THEN "cl_next" ELSE "idle"
AfterStore(t)  == IF ~Blocking THEN AfterSignal(t)
                  ELSE IF Mutation = "signal_no_lock" THEN "sg_notify" ELSE "sg_lock"

----
(* A publish: next (146-170, 245-266), the write, publish (172-175, 268-272) *)

\* The pin comes first (149, 247), so one that panics claims nothing. Mutation "claim_first"
\* (0.2.6): the claim, then the pin, inside the load of the gating list.
ClaimFirst == Mutation = "claim_first"

PublishStart(p) ==
    /\ pc[p] = "idle" /\ p \in Producers
    /\ Goto(p, IF ClaimFirst THEN "pn_claim" ELSE "pn_pin")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

\* Where a producer goes once it has its sequence and the list. With no gating sequence the
\* minimum is i64::MAX and nothing is waited for (159).
GateFrom == IF Mutation = "no_gate" \/ Gates = <<>> THEN "pn_write" ELSE "pn_gate"

Pin(p) ==                                    \* 149, 247
    /\ pc[p] = "pn_pin"
    /\ \/ /\ Goto(p, IF ClaimFirst THEN GateFrom ELSE "pn_claim")
          /\ UNCHANGED <<loc, gave>>
       \/ /\ PanicPin                        \* pin() panics, the caller of publish catches it
          /\ Leave(p, "idle")
          /\ gave' = IF ClaimFirst THEN gave \cup {loc[p].seq} ELSE gave
    /\ UNCHANGED <<ring, cseq, sync, handled, published, dead, bad>>

Claim(p) ==                                  \* 150-151 (one producer: one step), 248-249
    /\ pc[p] = "pn_claim"
    /\ claim' = claim + 1
    /\ Local(p, "seq", claim + 1)
    /\ Goto(p, IF ClaimFirst THEN "pn_pin" ELSE GateFrom)
    /\ UNCHANGED <<cursor, avail, slot, cseq, sync, ghosts>>

Slack == IF Mutation = "gate_late" THEN 1 ELSE 0
\* The consumers whose sequence is marked as ended (68-70): those of a Disruptor whose handler
\* panicked, marked while the panic unwinds (659-666). Mutation "no_end_mark" (0.2.6): none.
Ended == IF Marks /\ Mutation /= "no_end_mark" THEN dead ELSE {}
\* A producer that has to wait while a sequence it waits for is marked does not wait: its
\* publish panics, and its claim is never published (81-85, 164, 260).
Stopped == Gating \cap Ended /= {}

Gate(p) ==                                   \* 158-167, 254-263: one sequence at a time
    /\ pc[p] = "pn_gate"
    /\ LET l == loc[p]
           m == Min(l.min, cseq[Gates[l.k]])
           from1 == [loc EXCEPT ![p].k = 1, ![p].min = INF] IN
       IF l.k < Len(Gates)
       THEN loc' = [loc EXCEPT ![p].k = @ + 1, ![p].min = m] /\ UNCHANGED <<pc, gave>>
       ELSE IF l.seq - N <= m + Slack
       THEN /\ loc' = from1
            /\ Goto(p, IF Mutation = "publish_first" THEN "pn_pub" ELSE "pn_write")
            /\ UNCHANGED gave
       ELSE IF Stopped THEN Leave(p, "idle") /\ gave' = gave \cup {l.seq}
       ELSE loc' = from1 /\ UNCHANGED <<pc, gave>>      \* the slot is in use: yield, load again
    /\ UNCHANGED <<ring, cseq, sync, handled, published, dead, bad>>

Write(p) ==                                  \* 546-547: the update closure writes the slot
    /\ pc[p] = "pn_write"
    /\ slot' = [slot EXCEPT ![Idx(loc[p].seq)] = loc[p].seq]
    /\ Leave(p, IF Mutation = "publish_first" THEN AfterStore(p) ELSE "pn_pub")
    /\ UNCHANGED <<claim, cursor, avail, cseq, sync, ghosts>>

Abandon(p) ==                                \* raw types: next() and never publish()
    /\ GiveUp /\ pc[p] = "pn_write"
    /\ Leave(p, "idle")
    /\ gave' = gave \cup {loc[p].seq}
    /\ UNCHANGED <<ring, cseq, sync, handled, published, dead, bad>>

Publish(p) ==                                \* 173, 269-270
    /\ pc[p] = "pn_pub"
    /\ LET s == loc[p].seq IN
       /\ IF Multi THEN avail' = [avail EXCEPT ![Idx(s)] = s] /\ UNCHANGED cursor
                   ELSE cursor' = s /\ UNCHANGED avail
       /\ published' = published \cup {s}
    /\ Leave(p, IF Mutation = "publish_first" THEN "pn_write" ELSE AfterStore(p))
    /\ UNCHANGED <<claim, slot, cseq, sync, handled, gave, dead, bad>>

----
(* signal_all_when_blocking (w:201-204) of the blocking strategy *)

SignalLock(t) ==                             \* w:202
    /\ pc[t] = "sg_lock" /\ mutex = NONE
    /\ mutex' = t
    /\ Goto(t, "sg_notify")
    /\ UNCHANGED <<ring, cseq, alerted, asleep, loc, ghosts>>

SignalNotify(t) ==                           \* w:203: every sleeper wakes and wants the lock
    /\ pc[t] = "sg_notify"
    /\ asleep' = {}
    /\ pc' = [u \in Threads |-> IF u \in asleep THEN "wb_relock"
                                ELSE IF u /= t THEN pc[u]
                                ELSE IF Mutation = "signal_no_lock" THEN AfterSignal(t)
                                ELSE "sg_unlock"]
    /\ loc' = IF Mutation = "signal_no_lock" /\ t /= Closer THEN [loc EXCEPT ![t] = NoLoc] ELSE loc
    /\ UNCHANGED <<ring, cseq, alerted, mutex, ghosts>>

SignalUnlock(t) ==                           \* w:204
    /\ pc[t] = "sg_unlock"
    /\ mutex' = NONE
    /\ Leave(t, AfterSignal(t))
    /\ UNCHANGED <<ring, cseq, alerted, asleep, ghosts>>

----
(* A consumer: run (620-654), wait_for of its barrier (336-348) and of the strategy *)

\* get_cursor of the ring's sequencer (177-179, 274-276) and of the dependent one.
\* Mutation "behind_ring": the consumer behind another one is made with the ring's in both
\* places.
RingCursor   == IF Multi THEN claim ELSE cursor
DepCursor(c) == IF c \in Behind /\ Mutation /= "behind_ring" THEN cseq[Front] ELSE RingCursor

\* The batch up to hi (625, 635). With nothing in it the consumer looks at the alert.
\* Mutation "seq_first": the sequence is stored before the batch is handled.
Batch(c, hi, l) ==
    /\ loc' = [loc EXCEPT ![c] = [l EXCEPT !.a = hi, !.s = 0]]
    /\ Goto(c, IF l.next > hi THEN "cr_empty"
               ELSE IF Mutation = "seq_first" THEN "cr_set" ELSE "cr_read")

\* get_highest_published_sequence (191-193, 286-298) for the sequences next to a.
Highest(c, a) ==
    IF Multi /\ Mutation /= "multi_unchecked" /\ loc[c].next <= a
    THEN /\ loc' = [loc EXCEPT ![c].a = a, ![c].s = loc[c].next]
         /\ Goto(c, "cb_check")
    ELSE Batch(c, a, loc[c])

\* What the barrier does with the strategy's answer a (345-347).
Answered(c, a) == Highest(c, a)

\* The answer while the lock is held: it is released on the way out.
AnsweredLocked(c, a) == Local(c, "a", a) /\ Goto(c, "wb_unlock")

SpinAlert(c) ==                              \* w:55, w:85
    /\ pc[c] = "ws_alert"
    /\ Goto(c, IF alerted[c] THEN "wa_cursor" ELSE "ws_cursor")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

SpinCursor(c) ==                             \* w:58-60, w:88-90
    /\ pc[c] = "ws_cursor"
    /\ LET a == DepCursor(c) + (IF OverAnswer THEN 1 ELSE 0) IN
       IF a >= loc[c].next THEN Answered(c, a) ELSE Goto(c, "ws_alert") /\ UNCHANGED loc
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

\* after_alert (w:30-37): what is left, else the alert. Mutation "alert_drops": the alert at
\* once.
AfterAlert(c) ==
    /\ pc[c] = "wa_cursor"
    /\ LET a == DepCursor(c)
           left == a >= loc[c].next /\ Mutation /= "alert_drops" IN
       IF left
       THEN IF mutex = c THEN AnsweredLocked(c, a) ELSE Answered(c, a)
       ELSE IF mutex = c THEN AnsweredLocked(c, -1) ELSE Goto(c, "cr_alerted") /\ UNCHANGED loc
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

BlockFirst(c) ==                             \* w:151-152
    /\ pc[c] = "wb_first"
    /\ LET a == DepCursor(c) IN
       IF a < loc[c].next THEN Goto(c, "wb_lock") /\ UNCHANGED loc
       ELSE Answered(c, a)
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

BlockLock(c) ==                              \* w:153, and w:158 on the way out of the wait
    /\ pc[c] \in {"wb_lock", "wb_relock"} /\ mutex = NONE
    /\ mutex' = c
    /\ Goto(c, "wb_cond")
    /\ UNCHANGED <<ring, cseq, alerted, asleep, loc, ghosts>>

BlockCondition(c) ==                         \* w:154
    /\ pc[c] = "wb_cond"
    /\ Goto(c, IF DepCursor(c) < loc[c].next THEN "wb_alert" ELSE "wb_last")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

BlockAlert(c) ==                             \* w:155
    /\ pc[c] = "wb_alert"
    /\ Goto(c, IF alerted[c] THEN "wa_cursor" ELSE "wb_sleep")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

BlockSleep(c) ==                             \* w:158: the lock is released and c sleeps, at once
    /\ pc[c] = "wb_sleep"
    /\ mutex' = NONE
    /\ asleep' = asleep \cup {c}
    /\ Goto(c, "wb_asleep")
    /\ UNCHANGED <<ring, cseq, alerted, loc, ghosts>>

SpuriousWake(c) ==
    /\ Spurious /\ pc[c] = "wb_asleep"
    /\ asleep' = asleep \ {c}
    /\ Goto(c, "wb_relock")
    /\ UNCHANGED <<ring, cseq, alerted, mutex, loc, ghosts>>

BlockLast(c) ==                              \* w:162
    /\ pc[c] = "wb_last"
    /\ AnsweredLocked(c, DepCursor(c))
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

\* w:163, w:156: the lock is released. The loop at w:165-172 never runs: a is at least next,
\* as a cursor never goes back. An answer of -1 is the alert.
BlockUnlock(c) ==
    /\ pc[c] = "wb_unlock"
    /\ mutex' = NONE
    /\ IF loc[c].a < loc[c].next THEN Goto(c, "cr_alerted") /\ Local(c, "a", 0)
       ELSE Answered(c, loc[c].a)
    /\ UNCHANGED <<ring, cseq, alerted, asleep, ghosts>>

BarrierCheck(c) ==                           \* 290-297, 302-305: one entry at a time
    /\ pc[c] = "cb_check"
    /\ LET l == loc[c]
           here == IF Mutation = "avail_flag" THEN avail[Idx(l.s)] >= 0 ELSE avail[Idx(l.s)] = l.s IN
       /\ IF ~here THEN Batch(c, l.s - 1, l)
          ELSE IF l.s = l.a THEN Batch(c, l.a, l)
          ELSE Local(c, "s", l.s + 1) /\ UNCHANGED pc
       /\ Check(~Blocking \/ here \/ l.s > l.next, "nothing")
    /\ UNCHANGED <<ring, cseq, sync, handled, published, gave, dead>>

\* Nothing to read (625-634): with many producers, a sequence that is claimed and not
\* published. A consumer that is alerted and finds it still not published stops: it was not
\* published before the alert and never may be. Mutation "empty_goes_on" (0.2.6): it asks again.
EmptyAlert(c) ==                             \* 630, the alert
    /\ pc[c] = "cr_empty"
    /\ IF alerted[c] /\ Mutation /= "empty_goes_on"
       THEN Goto(c, "cr_pub") /\ UNCHANGED loc
       ELSE Goto(c, FirstWait) /\ Local(c, "a", 0)
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

EmptyPublished(c) ==                         \* 630, is_published (351-355): one producer has
    /\ pc[c] = "cr_pub"                      \* no record to ask, and answers yes (191-193)
    /\ Goto(c, IF ~Multi \/ avail[Idx(loc[c].next)] = loc[c].next THEN FirstWait ELSE "stopped")
    /\ Local(c, "a", 0)
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

Handle(c) ==                                 \* 635-644
    /\ pc[c] = "cr_read"
    /\ LET l == loc[c]
           n == IF Mutation = "skip_batch" THEN l.a ELSE l.next IN
       /\ bad' = bad \cup (IF slot[Idx(n)] = n THEN {} ELSE {"event"})
                     \cup (IF n \in published THEN {} ELSE {"unpublished"})
                     \cup (IF n = handled[c] THEN {} ELSE {"order"})
       /\ handled' = [handled EXCEPT ![c] = @ + 1]
       /\ Local(c, "next", n + 1)
       /\ Goto(c, IF n + 1 <= l.a THEN "cr_read"
                  ELSE IF Mutation = "seq_first" THEN FirstWait ELSE "cr_set")
    /\ UNCHANGED <<ring, cseq, sync, published, gave, dead>>

\* 638: the panic leaves run with the sequence where the last whole batch left it, and ends
\* the thread. With Marks the sequence is marked while the panic unwinds (see Ended).
HandlerPanics(c) ==
    /\ PanicHandler /\ pc[c] = "cr_read"
    /\ dead' = dead \cup {c}
    /\ Goto(c, "dead")
    /\ UNCHANGED <<ring, cseq, sync, loc, handled, published, gave, bad>>

StoreSequence(c) ==                          \* 645
    /\ pc[c] = "cr_set"
    /\ cseq' = [cseq EXCEPT ![c] = loc[c].a]
    /\ IF Mutation = "seq_first" /\ loc[c].next <= loc[c].a
       THEN Goto(c, "cr_read") /\ UNCHANGED loc
       ELSE Goto(c, FirstWait) /\ Local(c, "a", 0)
    /\ UNCHANGED <<ring, sync, ghosts>>

RunAlerted(c) ==                             \* 647-651
    /\ pc[c] = "cr_alerted"
    /\ Goto(c, IF alerted[c] THEN "stopped" ELSE FirstWait)
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

----
(* The drop of the producer (552-578) *)

CloseStart ==
    /\ pc[Closer] = "idle"
    /\ Goto(Closer, IF Barriers = <<>> THEN "closed" ELSE "cl_alert")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

CloseAlert ==                                \* 556, 364
    /\ pc[Closer] = "cl_alert"
    /\ alerted' = [alerted EXCEPT ![Barriers[loc[Closer].k]] = TRUE]
    /\ Goto(Closer, IF Mutation = "alert_no_signal" THEN "cl_next" ELSE AfterStore(Closer))
    /\ UNCHANGED <<ring, cseq, mutex, asleep, loc, ghosts>>

CloseNext ==                                 \* 555-557 to 564
    /\ pc[Closer] = "cl_next"
    /\ IF StageDrop THEN Goto(Closer, "cl_join") /\ UNCHANGED loc
       ELSE IF loc[Closer].k < Len(Barriers)
       THEN Local(Closer, "k", loc[Closer].k + 1) /\ Goto(Closer, "cl_alert")
       ELSE Local(Closer, "k", 1) /\ Goto(Closer, "cl_join")
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

CloseJoin ==                                 \* 564-570: waits for the thread's end, however it ended
    /\ pc[Closer] = "cl_join"
    /\ LET k == loc[Closer].k IN
       /\ pc[Barriers[k]] \in {"stopped", "dead"}
       /\ IF k < Len(Barriers)
          THEN Local(Closer, "k", k + 1) /\ Goto(Closer, IF StageDrop THEN "cl_alert" ELSE "cl_join")
          ELSE Local(Closer, "k", 1) /\ Goto(Closer, "closed")
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

----
ProducerStep(p) ==
    \/ Pin(p) \/ Claim(p) \/ Gate(p) \/ Write(p) \/ Abandon(p) \/ Publish(p)
    \/ SignalLock(p) \/ SignalNotify(p) \/ SignalUnlock(p)

ConsumerStep(c) ==
    \/ SpinAlert(c) \/ SpinCursor(c) \/ AfterAlert(c)
    \/ BlockFirst(c) \/ BlockLock(c) \/ BlockCondition(c) \/ BlockAlert(c) \/ BlockSleep(c)
    \/ SpuriousWake(c) \/ BlockLast(c) \/ BlockUnlock(c)
    \/ BarrierCheck(c) \/ EmptyAlert(c) \/ EmptyPublished(c)
    \/ Handle(c) \/ HandlerPanics(c) \/ StoreSequence(c) \/ RunAlerted(c)

CloserStep ==
    \/ CloseAlert \/ CloseNext \/ CloseJoin
    \/ SignalLock(Closer) \/ SignalNotify(Closer) \/ SignalUnlock(Closer)

----
(* Invariants *)

TypeOK ==
    /\ claim \in Int /\ cursor \in Int
    /\ avail \in [Slots -> Int] /\ slot \in [Slots -> Int]
    /\ cseq \in [Consumers -> Int]
    /\ alerted \in [Consumers -> BOOLEAN]
    /\ mutex \in Threads \cup {NONE}
    /\ asleep = {c \in Consumers : pc[c] = "wb_asleep"}

\* Two threads that are both about to access one slot, one of them to write it: a data race.
NoSlotRace ==
    \A p \in Producers : pc[p] = "pn_write" =>
        /\ \A c \in Consumers : pc[c] = "cr_read" => Idx(loc[c].next) /= Idx(loc[p].seq)
        /\ \A q \in Producers \ {p} : pc[q] = "pn_write" => Idx(loc[q].seq) /= Idx(loc[p].seq)

\* What a consumer reads for a sequence is what the publish of that sequence wrote.
EventIntact == "event" \notin bad

\* A handler is called only for a sequence that a publish made available.
OnlyPublished == "unpublished" \notin bad

\* A handler gets 0, 1, 2 and so on, each once.
InOrderOnce == "order" \notin bad

\* A consumer behind another one handles an event after that one is done with it.
StageOrder == \A c \in Behind : handled[c] <= cseq[Front] + 1

\* A producer writes a slot only once every gating consumer has finished its last use.
GateHolds ==
    \A p \in Producers : pc[p] = "pn_write" => \A c \in Gating \ dead : cseq[c] >= loc[p].seq - N

\* No producer goes on waiting for the sequence of a consumer whose thread has ended.
NoDeadGate ==
    \A p \in Producers : pc[p] = "pn_gate" =>
        Stopped \/ \A c \in Gating \cap dead : cseq[c] >= loc[p].seq - N

\* What consumer c sleeps for has happened: its next event is there, or its barrier is alerted.
Ready(c) ==
    \/ alerted[c]
    \/ IF c \in Behind THEN cseq[Front] >= loc[c].next
       ELSE IF Multi THEN avail[Idx(loc[c].next)] = loc[c].next
       ELSE cursor >= loc[c].next
\* A thread that is about to wake every sleeper.
SignalPending == \E t \in Threads : pc[t] \in {"sg_lock", "sg_notify"}
NoLostWakeup == \A c \in asleep : Ready(c) => SignalPending

\* The blocking strategy answers only when an event can be handled.
BlockingSleeps == "nothing" \notin bad

\* When the producer's drop returns, every consumer whose handler did not panic has handled
\* every event published (up to the first sequence that nobody published, if there is one).
Reachable == {s \in published : \A g \in gave : s < g}
AllHandledAtDrop ==
    pc[Closer] = "closed" => \A c \in Consumers \ dead : \A s \in Reachable : s < handled[c]

====
