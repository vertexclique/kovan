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
    N,              \* the slots of the ring: a power of two (134, 231)
    Multi,          \* TRUE: MultiProducerSequencer. FALSE: SingleProducerSequencer
    Blocking,       \* TRUE: BlockingWaitStrategy. FALSE: BusySpin and Yielding
    Behind,         \* the consumers whose barrier depends on the consumer Front (raw types); the
    Front,          \* others depend on the producers, as a Disruptor makes them (829-833)
    Gating,         \* the consumers whose sequences gate the ring
    Marks,          \* TRUE: a Disruptor started the consumers (run_to_its_end, 708-719), so a
                    \* handler's panic marks its consumer's sequence. FALSE: the program runs
                    \* the processors itself (run, 665-703), and nothing is marked
    StageDrop,      \* TRUE: a barrier is alerted once the one before is joined. FALSE: as the
                    \* producer's drop does, all are alerted, then all are joined (600-615)
    Spurious,       \* TRUE: a condition variable may wake without a signal
    PanicHandler,   \* TRUE: a handler may panic, which ends its thread
    PanicPin,       \* TRUE: the pin of a publish may panic (no thread ID left), caught
    GiveUp,         \* TRUE: a producer may stop between its claim and its publish (raw types)
    OverAnswer,     \* TRUE: a strategy of the user's that answers one sequence too much, which
                    \* its barrier checks (w:Checked)
    Mutation,       \* "none", or the one defect put back (see the README)
    NONE

VARIABLES
    claim,      \* the last sequence claimed (single: next_sequence 150-151, multi: 254)
    cursor,     \* single: the last sequence published (173)
    avail,      \* multi: per slot, the sequence published in it last (292); at first the one
                \* of the turn before the first (232-237)
    slot,       \* per slot, the sequence whose event is in it; -1 for the factory's (591-592)
    cseq,       \* per consumer, its sequence (630, 694)
    alerted,    \* per consumer, its barrier's flag (339)
    mutex,      \* who holds the blocking strategy's lock, or NONE (w:255)
    asleep,     \* the consumers asleep on the condition variable (w:257)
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
\* barriers (892, 900-905).
InOrder(S) == CHOOSE f \in [1 .. Cardinality(S) -> S] :
                /\ \A i, j \in DOMAIN f : i /= j => f[i] /= f[j]
                /\ Front \in S => f[1] = Front
Gates    == InOrder(Gating)
Barriers == InOrder(Consumers)

NoLoc == [seq |-> 0, k |-> 1, min |-> INF, next |-> 0, a |-> 0, s |-> 0]

FirstWait == IF Blocking THEN "wb_first" ELSE "ws_alert"

Init ==
    /\ claim = -1 /\ cursor = -1
    /\ avail = [i \in Slots |-> i - N]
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
Idx(s)          == s % N                     \* sequence & mask (291, 325)
Min(a, b)       == IF a < b THEN a ELSE b

\* A producer that returns from publish forgets its locals.
Leave(t, l) == Goto(t, l) /\ loc' = IF l = "idle" THEN [loc EXCEPT ![t] = NoLoc] ELSE loc

\* After the store of a publish or an alert: the signal (174, 293, 410), which only the
\* blocking strategy has a body for, and then back to the caller.
AfterSignal(t) == IF t = Closer THEN "cl_next" ELSE "idle"
AfterStore(t)  == IF ~Blocking THEN AfterSignal(t)
                  ELSE IF Mutation = "signal_no_lock" THEN "sg_notify" ELSE "sg_lock"

----
(* A publish: next (146-170, 251-288), the write, publish (172-175, 290-294) *)

\* The pin comes first (149, 253), so one that panics claims nothing. Mutation "claim_first"
\* (0.2.6): the claim, then the pin, inside the load of the gating list.
ClaimFirst == Mutation = "claim_first"

PublishStart(p) ==
    /\ pc[p] = "idle" /\ p \in Producers
    /\ Goto(p, IF ClaimFirst THEN "pn_claim" ELSE "pn_pin")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

\* Where a producer goes once it has its sequence and the list. With no gating sequence the
\* many-producer sequencer waits for the publish of the slot's turn before (Turn). One
\* producer waits for nothing then (the minimum of no sequence is i64::MAX), and writes no
\* slot at once with itself. Mutation "ungated_passes" (0.2.6): many producers do not wait
\* either.
GateFrom == IF Mutation = "no_gate" THEN "pn_write"
            ELSE IF Gates /= <<>> THEN "pn_gate"
            ELSE IF Multi /\ Mutation /= "ungated_passes" THEN "pn_turn" ELSE "pn_write"

Pin(p) ==                                    \* 149, 253
    /\ pc[p] = "pn_pin"
    /\ \/ /\ Goto(p, IF ClaimFirst THEN GateFrom ELSE "pn_claim")
          /\ UNCHANGED <<loc, gave>>
       \/ /\ PanicPin                        \* pin() panics, the caller of publish catches it
          /\ Leave(p, "idle")
          /\ gave' = IF ClaimFirst THEN gave \cup {loc[p].seq} ELSE gave
    /\ UNCHANGED <<ring, cseq, sync, handled, published, dead, bad>>

Claim(p) ==                                  \* 150-151 (one producer: one step), 254-255
    /\ pc[p] = "pn_claim"
    /\ claim' = claim + 1
    /\ Local(p, "seq", claim + 1)
    /\ Goto(p, IF ClaimFirst THEN "pn_pin" ELSE GateFrom)
    /\ UNCHANGED <<cursor, avail, slot, cseq, sync, ghosts>>

Slack == IF Mutation = "gate_late" THEN 1 ELSE 0
\* The consumers whose sequence is marked as ended (68-70): those of a Disruptor whose handler
\* panicked, marked while the panic unwinds (708-715). Mutation "no_end_mark" (0.2.6): none.
Ended == IF Marks /\ Mutation /= "no_end_mark" THEN dead ELSE {}
\* A producer that has to wait while a sequence it waits for is marked does not wait: its
\* publish panics, and its claim is never published (81-85, 164, 281).
Stopped == Gating \cap Ended /= {}

Gate(p) ==                                   \* 158-167, 262 and 280-285: one sequence at a time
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

\* The claim in a ring that nothing gates: once the slot's turn before is published. Until
\* then the producer yields and looks again.
Turn(p) ==                                   \* 262-277
    /\ pc[p] = "pn_turn"
    /\ IF avail[Idx(loc[p].seq)] = loc[p].seq - N THEN Goto(p, "pn_write") ELSE UNCHANGED pc
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

Write(p) ==                                  \* 591-592: the update closure writes the slot
    /\ pc[p] = "pn_write"
    /\ slot' = [slot EXCEPT ![Idx(loc[p].seq)] = loc[p].seq]
    /\ Leave(p, IF Mutation = "publish_first" THEN AfterStore(p) ELSE "pn_pub")
    /\ UNCHANGED <<claim, cursor, avail, cseq, sync, ghosts>>

Abandon(p) ==                                \* raw types: next() and never publish()
    /\ GiveUp /\ pc[p] = "pn_write"
    /\ Leave(p, "idle")
    /\ gave' = gave \cup {loc[p].seq}
    /\ UNCHANGED <<ring, cseq, sync, handled, published, dead, bad>>

Publish(p) ==                                \* 173, 291-292
    /\ pc[p] = "pn_pub"
    /\ LET s == loc[p].seq IN
       /\ IF Multi THEN avail' = [avail EXCEPT ![Idx(s)] = s] /\ UNCHANGED cursor
                   ELSE cursor' = s /\ UNCHANGED avail
       /\ published' = published \cup {s}
    /\ Leave(p, IF Mutation = "publish_first" THEN "pn_write" ELSE AfterStore(p))
    /\ UNCHANGED <<claim, slot, cseq, sync, handled, gave, dead, bad>>

----
(* signal_all_when_blocking (w:348-351) of the blocking strategy *)

\* Where a sleeper goes when it wakes: back to its lock (w:306), the one of the wait for a
\* publish to its own.
Relock(u) == IF pc[u] = "wp_asleep" THEN "wp_lock" ELSE "wb_relock"

SignalLock(t) ==                             \* w:349
    /\ pc[t] = "sg_lock" /\ mutex = NONE
    /\ mutex' = t
    /\ Goto(t, "sg_notify")
    /\ UNCHANGED <<ring, cseq, alerted, asleep, loc, ghosts>>

SignalNotify(t) ==                           \* w:350: every sleeper wakes and wants the lock
    /\ pc[t] = "sg_notify"
    /\ asleep' = {}
    /\ pc' = [u \in Threads |-> IF u \in asleep THEN Relock(u)
                                ELSE IF u /= t THEN pc[u]
                                ELSE IF Mutation = "signal_no_lock" THEN AfterSignal(t)
                                ELSE "sg_unlock"]
    /\ loc' = IF Mutation = "signal_no_lock" /\ t /= Closer THEN [loc EXCEPT ![t] = NoLoc] ELSE loc
    /\ UNCHANGED <<ring, cseq, alerted, mutex, ghosts>>

SignalUnlock(t) ==                           \* w:351
    /\ pc[t] = "sg_unlock"
    /\ mutex' = NONE
    /\ Leave(t, AfterSignal(t))
    /\ UNCHANGED <<ring, cseq, alerted, asleep, ghosts>>

----
(* A consumer: run (665-703), wait_for of its barrier (368-393) and of the strategy *)

\* get_cursor of the ring's sequencer (177-179, 296-298) and of the dependent one.
\* Mutation "behind_ring": the consumer behind another one is made with the ring's in both
\* places.
RingCursor   == IF Multi THEN claim ELSE cursor
DepCursor(c) == IF c \in Behind /\ Mutation /= "behind_ring" THEN cseq[Front] ELSE RingCursor

\* is_published (396-400) for the sequence a consumer asks for. One producer has no record
\* to ask, and answers yes (191-193).
PublishedNext(c) == ~Multi \/ avail[Idx(loc[c].next)] = loc[c].next

\* Nothing to hand on: the sequence asked for is claimed and not published. The barrier waits
\* the strategy's way for the publish or an alert, and then answers (await_publish). The
\* blocking strategy sleeps; the other two look again, which the caller's next wait is.
\* Mutation "block_asks_again" (0.2.6): no strategy waits here.
Empty == IF Blocking /\ Mutation /= "block_asks_again" THEN "wp_lock" ELSE "cr_empty"

\* The batch up to hi (670, 680). With nothing in it the consumer looks at the alert.
\* Mutation "seq_first": the sequence is stored before the batch is handled.
Batch(c, hi, l) ==
    /\ loc' = [loc EXCEPT ![c] = [l EXCEPT !.a = hi, !.s = 0]]
    /\ Goto(c, IF l.next > hi THEN Empty
               ELSE IF Mutation = "seq_first" THEN "cr_set" ELSE "cr_read")

\* get_highest_published_sequence (191-193, 308-320) for the sequences next to a.
Highest(c, a) ==
    IF Multi /\ Mutation /= "multi_unchecked" /\ loc[c].next <= a
    THEN /\ loc' = [loc EXCEPT ![c].a = a, ![c].s = loc[c].next]
         /\ Goto(c, "cb_check")
    ELSE Batch(c, a, loc[c])

\* What the barrier does with the strategy's answer a. One of the crate's own strategies
\* answers the cursor it read, and is taken as it is. Any other is checked (w:Checked): the
\* answer is cut at the dependent cursor, read after it. Mutation "answer_trusted" (0.2.6):
\* every answer is taken as it is.
Answered(c, a) == IF OverAnswer /\ Mutation /= "answer_trusted"
                  THEN Local(c, "a", a) /\ Goto(c, "cc_cut")
                  ELSE Highest(c, a)

\* The answer while the lock is held: it is released on the way out.
AnsweredLocked(c, a) == Local(c, "a", a) /\ Goto(c, "wb_unlock")

Cut(c) ==                                    \* w:100
    /\ pc[c] = "cc_cut"
    /\ Highest(c, Min(loc[c].a, DepCursor(c)))
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

SpinAlert(c) ==                              \* w:173, w:207
    /\ pc[c] = "ws_alert"
    /\ Goto(c, IF alerted[c] THEN "wa_cursor" ELSE "ws_cursor")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

SpinCursor(c) ==                             \* w:176-178, w:210-212
    /\ pc[c] = "ws_cursor"
    /\ LET a == DepCursor(c) + (IF OverAnswer THEN 1 ELSE 0) IN
       IF a >= loc[c].next THEN Answered(c, a) ELSE Goto(c, "ws_alert") /\ UNCHANGED loc
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

\* after_alert (w:148-155): what is left, else the alert. Mutation "alert_drops": the alert at
\* once.
AfterAlert(c) ==
    /\ pc[c] = "wa_cursor"
    /\ LET a == DepCursor(c)
           left == a >= loc[c].next /\ Mutation /= "alert_drops" IN
       IF left
       THEN IF mutex = c THEN AnsweredLocked(c, a) ELSE Answered(c, a)
       ELSE IF mutex = c THEN AnsweredLocked(c, -1) ELSE Goto(c, "cr_alerted") /\ UNCHANGED loc
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

BlockFirst(c) ==                             \* w:292-295
    /\ pc[c] = "wb_first"
    /\ LET a == DepCursor(c) IN
       IF a < loc[c].next THEN Goto(c, "wb_lock") /\ UNCHANGED loc
       ELSE Answered(c, a)
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

BlockLock(c) ==                              \* w:301, and w:306 on the way out of the wait
    /\ pc[c] \in {"wb_lock", "wb_relock"} /\ mutex = NONE
    /\ mutex' = c
    /\ Goto(c, "wb_cond")
    /\ UNCHANGED <<ring, cseq, alerted, asleep, loc, ghosts>>

\* The cursor the blocking strategy sleeps on: the ring's, which a publish moves and signals.
\* Mutation "sleep_on_dependent" (0.2.6): the dependent one, which for a consumer behind
\* another is that consumer's sequence, and nobody signals when it moves.
SleepCursor(c) == IF Mutation = "sleep_on_dependent" THEN DepCursor(c) ELSE RingCursor

BlockCondition(c) ==                         \* w:302
    /\ pc[c] = "wb_cond"
    /\ Goto(c, IF SleepCursor(c) < loc[c].next THEN "wb_alert" ELSE "wb_out")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

BlockAlert(c) ==                             \* w:303
    /\ pc[c] = "wb_alert"
    /\ Goto(c, IF alerted[c] THEN "wa_cursor" ELSE "wb_sleep")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

BlockSleep(c) ==                             \* w:306: the lock is released and c sleeps, at once
    /\ pc[c] = "wb_sleep"
    /\ mutex' = NONE
    /\ asleep' = asleep \cup {c}
    /\ Goto(c, "wb_asleep")
    /\ UNCHANGED <<ring, cseq, alerted, loc, ghosts>>

SpuriousWake(c) ==
    /\ Spurious /\ pc[c] \in {"wb_asleep", "wp_asleep"}
    /\ asleep' = asleep \ {c}
    /\ Goto(c, Relock(c))
    /\ UNCHANGED <<ring, cseq, alerted, mutex, loc, ghosts>>

BlockOut(c) ==                               \* w:308: the ring has the event, the lock is released
    /\ pc[c] = "wb_out"
    /\ mutex' = NONE
    /\ Goto(c, "wy_cursor")
    /\ UNCHANGED <<ring, cseq, alerted, asleep, loc, ghosts>>

\* Until the dependent cursor has the event too: behind another consumer, that one is at
\* work on it. A yield between two looks.
YieldCursor(c) ==                            \* w:313-316
    /\ pc[c] = "wy_cursor"
    /\ LET a == DepCursor(c) IN
       IF a >= loc[c].next THEN Answered(c, a) ELSE Goto(c, "wy_alert") /\ UNCHANGED loc
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

YieldAlert(c) ==                             \* w:317-320
    /\ pc[c] = "wy_alert"
    /\ Goto(c, IF alerted[c] THEN "wa_cursor" ELSE "wy_cursor")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

\* The lock is released on the way out of an alert under it. An answer of -1 is the alert.
BlockUnlock(c) ==                            \* w:304
    /\ pc[c] = "wb_unlock"
    /\ mutex' = NONE
    /\ IF loc[c].a < loc[c].next THEN Goto(c, "cr_alerted") /\ Local(c, "a", 0)
       ELSE Answered(c, loc[c].a)
    /\ UNCHANGED <<ring, cseq, alerted, asleep, ghosts>>

PublishLock(c) ==                            \* 380-381, 390-392; w:361
    /\ pc[c] = "wp_lock" /\ mutex = NONE
    /\ mutex' = c
    /\ Goto(c, "wp_cond")
    /\ UNCHANGED <<ring, cseq, alerted, asleep, loc, ghosts>>

PublishCondition(c) ==                       \* w:362: is_published (396-400), then the alert
    /\ pc[c] = "wp_cond"
    /\ Goto(c, IF PublishedNext(c) THEN "wp_unlock" ELSE "wp_alert")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

PublishAlert(c) ==                           \* w:362
    /\ pc[c] = "wp_alert"
    /\ Goto(c, IF alerted[c] THEN "wp_unlock" ELSE "wp_sleep")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

PublishSleep(c) ==                           \* w:363: the lock is released and c sleeps, at once
    /\ pc[c] = "wp_sleep"
    /\ mutex' = NONE
    /\ asleep' = asleep \cup {c}
    /\ Goto(c, "wp_asleep")
    /\ UNCHANGED <<ring, cseq, alerted, loc, ghosts>>

PublishUnlock(c) ==                          \* w:365
    /\ pc[c] = "wp_unlock"
    /\ mutex' = NONE
    /\ Goto(c, "cr_empty")
    /\ UNCHANGED <<ring, cseq, alerted, asleep, loc, ghosts>>

BarrierCheck(c) ==                           \* 312-319, 324-327: one entry at a time
    /\ pc[c] = "cb_check"
    /\ LET l == loc[c]
           here == IF Mutation = "avail_flag" THEN avail[Idx(l.s)] >= 0 ELSE avail[Idx(l.s)] = l.s IN
       IF ~here THEN Batch(c, l.s - 1, l)
       ELSE IF l.s = l.a THEN Batch(c, l.a, l)
       ELSE Local(c, "s", l.s + 1) /\ UNCHANGED pc
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

\* Nothing to read (670-679): with many producers, a sequence that is claimed and not
\* published. A consumer that is alerted and finds it still not published stops: it was not
\* published before the alert and never may be. Mutation "empty_goes_on" (0.2.6): it asks again.
EmptyAlert(c) ==                             \* 675, the alert
    /\ pc[c] = "cr_empty"
    /\ IF alerted[c] /\ Mutation /= "empty_goes_on"
       THEN Goto(c, "cr_pub") /\ UNCHANGED <<loc, bad>>
       ELSE /\ Goto(c, FirstWait) /\ Local(c, "a", 0)
            \* A consumer of the blocking strategy asks again for a sequence that is published
            \* (BlockingSleeps); for one that is not, it has slept.
            /\ Check(~Blocking \/ PublishedNext(c), "nothing")
    /\ UNCHANGED <<ring, cseq, sync, handled, published, gave, dead>>

EmptyPublished(c) ==                         \* 675, is_published (396-400): one producer has
    /\ pc[c] = "cr_pub"                      \* no record to ask, and answers yes (191-193)
    /\ Goto(c, IF PublishedNext(c) THEN FirstWait ELSE "stopped")
    /\ Local(c, "a", 0)
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

Handle(c) ==                                 \* 680-693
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

\* 687: the panic leaves run with the sequence where the last whole batch left it, and ends
\* the thread. With Marks the sequence is marked while the panic unwinds (see Ended).
HandlerPanics(c) ==
    /\ PanicHandler /\ pc[c] = "cr_read"
    /\ dead' = dead \cup {c}
    /\ Goto(c, "dead")
    /\ UNCHANGED <<ring, cseq, sync, loc, handled, published, gave, bad>>

StoreSequence(c) ==                          \* 694
    /\ pc[c] = "cr_set"
    /\ cseq' = [cseq EXCEPT ![c] = loc[c].a]
    /\ IF Mutation = "seq_first" /\ loc[c].next <= loc[c].a
       THEN Goto(c, "cr_read") /\ UNCHANGED loc
       ELSE Goto(c, FirstWait) /\ Local(c, "a", 0)
    /\ UNCHANGED <<ring, sync, ghosts>>

RunAlerted(c) ==                             \* 696-700
    /\ pc[c] = "cr_alerted"
    /\ Goto(c, IF alerted[c] THEN "stopped" ELSE FirstWait)
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

----
(* The drop of the producer (597-623) *)

CloseStart ==
    /\ pc[Closer] = "idle"
    /\ Goto(Closer, IF Barriers = <<>> THEN "closed" ELSE "cl_alert")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

CloseAlert ==                                \* 601, 409
    /\ pc[Closer] = "cl_alert"
    /\ alerted' = [alerted EXCEPT ![Barriers[loc[Closer].k]] = TRUE]
    /\ Goto(Closer, IF Mutation = "alert_no_signal" THEN "cl_next" ELSE AfterStore(Closer))
    /\ UNCHANGED <<ring, cseq, mutex, asleep, loc, ghosts>>

CloseNext ==                                 \* 600-602 to 609
    /\ pc[Closer] = "cl_next"
    /\ IF StageDrop THEN Goto(Closer, "cl_join") /\ UNCHANGED loc
       ELSE IF loc[Closer].k < Len(Barriers)
       THEN Local(Closer, "k", loc[Closer].k + 1) /\ Goto(Closer, "cl_alert")
       ELSE Local(Closer, "k", 1) /\ Goto(Closer, "cl_join")
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

CloseJoin ==                                 \* 609-615: waits for the thread's end, however it ended
    /\ pc[Closer] = "cl_join"
    /\ LET k == loc[Closer].k IN
       /\ pc[Barriers[k]] \in {"stopped", "dead"}
       /\ IF k < Len(Barriers)
          THEN Local(Closer, "k", k + 1) /\ Goto(Closer, IF StageDrop THEN "cl_alert" ELSE "cl_join")
          ELSE Local(Closer, "k", 1) /\ Goto(Closer, "closed")
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

----
ProducerStep(p) ==
    \/ Pin(p) \/ Claim(p) \/ Gate(p) \/ Turn(p) \/ Write(p) \/ Abandon(p) \/ Publish(p)
    \/ SignalLock(p) \/ SignalNotify(p) \/ SignalUnlock(p)

ConsumerStep(c) ==
    \/ SpinAlert(c) \/ SpinCursor(c) \/ AfterAlert(c) \/ Cut(c)
    \/ BlockFirst(c) \/ BlockLock(c) \/ BlockCondition(c) \/ BlockAlert(c) \/ BlockSleep(c)
    \/ SpuriousWake(c) \/ BlockOut(c) \/ YieldCursor(c) \/ YieldAlert(c) \/ BlockUnlock(c)
    \/ PublishLock(c) \/ PublishCondition(c) \/ PublishAlert(c) \/ PublishSleep(c)
    \/ PublishUnlock(c)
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
    /\ asleep = {c \in Consumers : pc[c] \in {"wb_asleep", "wp_asleep"}}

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

\* What consumer c sleeps for has happened: its next event is published, or its barrier is
\* alerted. With mutation "sleep_on_dependent" a consumer behind another sleeps for that one's
\* sequence.
Ready(c) ==
    \/ alerted[c]
    \/ IF c \in Behind /\ Mutation = "sleep_on_dependent" THEN cseq[Front] >= loc[c].next
       ELSE IF Multi THEN avail[Idx(loc[c].next)] = loc[c].next
       ELSE cursor >= loc[c].next
\* A thread that is about to wake every sleeper.
SignalPending == \E t \in Threads : pc[t] \in {"sg_lock", "sg_notify"}
NoLostWakeup == \A c \in asleep : Ready(c) => SignalPending

\* A consumer of the blocking strategy does not ask again for an event that is still written.
BlockingSleeps == "nothing" \notin bad

\* When the producer's drop returns, every consumer whose handler did not panic has handled
\* every event published (up to the first sequence that nobody published, if there is one).
Reachable == {s \in published : \A g \in gave : s < g}
AllHandledAtDrop ==
    pc[Closer] = "closed" => \A c \in Consumers \ dead : \A s \in Reachable : s < handled[c]

====
