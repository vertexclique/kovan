---- MODULE disruptor ----
(***************************************************************************)
(* The disruptor (kovan-queue/src/disruptor.rs): producers that claim,     *)
(* write and publish the slots of a ring, consumers that wait for them     *)
(* through a barrier and a wait strategy, and the drop of the producer     *)
(* that alerts and joins the consumers. One action for each atomic step.   *)
(* Built from the code.                                                    *)
(*                                                                         *)
(* An event is named by its sequence. The busy-spin and the yielding       *)
(* strategy are one list of actions: their loops load the same words in    *)
(* the same order (306-315, 336-352) and differ in the pause only. A mutex *)
(* and the set of threads asleep on the condition variable stand for the   *)
(* blocking strategy. Steps are sequentially consistent.                   *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, Sequences, TLC

CONSTANTS
    Producers,      \* the threads that publish
    Consumers,      \* the threads that run a processor
    Closer,         \* the thread that drops the producer, once every publish returned
    N,              \* the slots of the ring: a power of two (87-89)
    Multi,          \* TRUE: MultiProducerSequencer. FALSE: SingleProducerSequencer
    Blocking,       \* TRUE: BlockingWaitStrategy. FALSE: BusySpin and Yielding
    Behind,         \* the consumers whose barrier depends on the consumer Front (raw API); the
    Front,          \* others depend on the producers, as the facade makes them (818-822)
    Gating,         \* the consumers whose sequences gate the ring
    StageDrop,      \* TRUE: a barrier is alerted once the one before is joined. FALSE: as the
                    \* producer's drop does, all are alerted, then all are joined (638-651)
    Spurious,       \* TRUE: a condition variable may wake without a signal
    PanicHandler,   \* TRUE: a handler may panic, which ends its thread
    PanicClaim,     \* TRUE: the load of the gating list may panic (no thread ID), caught
    GiveUp,         \* TRUE: a producer may stop between its claim and its publish (raw API)
    OverAnswer,     \* TRUE: a strategy of the user's that answers one sequence too much
    Seeded,         \* defects planted in the model, to check that the invariants see them
    Fixed,          \* suggested fixes switched on
    NONE

VARIABLES
    claim,      \* the last sequence claimed (single: next_sequence 70, multi: claim_sequence 165)
    cursor,     \* single: the last sequence published (68)
    avail,      \* multi: per slot, the sequence published in it last (167)
    slot,       \* per slot, the sequence whose event is in it; -1 for the factory's (490)
    cseq,       \* per consumer, its sequence (658)
    alerted,    \* per consumer, its barrier's flag (431)
    mutex,      \* who holds the blocking strategy's lock, or NONE (362)
    asleep,     \* the consumers asleep on the condition variable (363)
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
\* barriers (595-601, 844-851).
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
Idx(s)          == s % N                     \* sequence & mask (221, 255, 541, 559, 575)
Min(a, b)       == IF a < b THEN a ELSE b

\* A producer that returns from publish forgets its locals.
Leave(t, l) == Goto(t, l) /\ loc' = IF l = "idle" THEN [loc EXCEPT ![t] = NoLoc] ELSE loc

\* After the store of a publish or an alert: the signal (132, 223, 472), which only the
\* blocking strategy has a body for, and then back to the caller.
AfterSignal(t) == IF t = Closer THEN "cl_next" ELSE "idle"
AfterStore(t)  == IF ~Blocking THEN AfterSignal(t)
                  ELSE IF "signal_no_lock" \in Seeded THEN "sg_notify" ELSE "sg_lock"

----
(* A publish: next (107-128, 199-218), the write, publish (130-133, 220-224) *)

\* Fixed "list_first": the gating list is loaded before the claim.
ListFirst == "list_first" \in Fixed

PublishStart(p) ==
    /\ pc[p] = "idle" /\ p \in Producers
    /\ Goto(p, IF ListFirst THEN "pn_list" ELSE "pn_claim")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

\* Where a producer goes when no consumer is there to wait for (the min of no sequence is
\* i64::MAX, 117-118). Fixed "last_turn": with many producers it waits for the producer that
\* had the slot one turn before.
Ungated  == IF "last_turn" \in Fixed /\ Multi THEN "pn_last" ELSE "pn_write"
\* Where a producer goes once it has its sequence and the list.
GateFrom == IF "no_gate" \in Seeded THEN "pn_write" ELSE IF Gates = <<>> THEN Ungated ELSE "pn_gate"

Claim(p) ==                                  \* 108-109 (one producer: one step), 200-201
    /\ pc[p] = "pn_claim"
    /\ claim' = claim + 1
    /\ Local(p, "seq", claim + 1)
    /\ Goto(p, IF ListFirst THEN GateFrom ELSE "pn_list")
    /\ UNCHANGED <<cursor, avail, slot, cseq, sync, ghosts>>

LoadList(p) ==                               \* 114-115, 204-205: Atom::load, which pins
    /\ pc[p] = "pn_list"
    /\ \/ /\ Goto(p, IF ListFirst THEN "pn_claim" ELSE GateFrom)
          /\ UNCHANGED <<loc, gave>>
       \/ /\ PanicClaim                      \* pin() panics, the caller of publish catches it
          /\ Leave(p, "idle")
          /\ gave' = IF ListFirst THEN gave ELSE gave \cup {loc[p].seq}
    /\ UNCHANGED <<ring, cseq, sync, handled, published, dead, bad>>

\* What a consumer's sequence counts as in the gate. Fixed "skip_dead": the sequence of a
\* consumer whose thread has ended no longer counts.
GateSeq(c) == IF c \in dead /\ "skip_dead" \in Fixed THEN INF ELSE cseq[c]
Slack == IF "gate_late" \in Seeded THEN 1 ELSE 0
\* Fixed "stop_on_dead": a producer that has to wait while a consumer's thread has ended does not
\* wait: publish panics, and its claim is never published.
Stopped == "stop_on_dead" \in Fixed /\ dead /= {}

Gate(p) ==                                   \* 120-125, 210-215: one sequence at a time
    /\ pc[p] = "pn_gate"
    /\ LET l == loc[p]
           m == Min(l.min, GateSeq(Gates[l.k]))
           from1 == [loc EXCEPT ![p].k = 1, ![p].min = INF] IN
       IF l.k < Len(Gates)
       THEN loc' = [loc EXCEPT ![p].k = @ + 1, ![p].min = m] /\ UNCHANGED <<pc, gave>>
       ELSE IF l.seq - N <= m + Slack
       THEN /\ loc' = from1
            /\ Goto(p, IF "publish_first" \in Seeded THEN "pn_pub"
                       ELSE IF m = INF THEN Ungated ELSE "pn_write")
            /\ UNCHANGED gave
       ELSE IF Stopped THEN Leave(p, "idle") /\ gave' = gave \cup {l.seq}
       ELSE loc' = from1 /\ UNCHANGED <<pc, gave>>      \* the slot is in use: yield, load again
    /\ UNCHANGED <<ring, cseq, sync, handled, published, dead, bad>>

LastTurn(p) ==                               \* Fixed "last_turn"
    /\ pc[p] = "pn_last"
    /\ LET s == loc[p].seq IN s < N \/ avail[Idx(s)] = s - N
    /\ Goto(p, "pn_write")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

Write(p) ==                                  \* 632-633: the update closure writes the slot
    /\ pc[p] = "pn_write"
    /\ slot' = [slot EXCEPT ![Idx(loc[p].seq)] = loc[p].seq]
    /\ Leave(p, IF "publish_first" \in Seeded THEN AfterStore(p) ELSE "pn_pub")
    /\ UNCHANGED <<claim, cursor, avail, cseq, sync, ghosts>>

Abandon(p) ==                                \* raw API: next() and never publish()
    /\ GiveUp /\ pc[p] = "pn_write"
    /\ Leave(p, "idle")
    /\ gave' = gave \cup {loc[p].seq}
    /\ UNCHANGED <<ring, cseq, sync, handled, published, dead, bad>>

Publish(p) ==                                \* 131, 221-222
    /\ pc[p] = "pn_pub"
    /\ LET s == loc[p].seq IN
       /\ IF Multi THEN avail' = [avail EXCEPT ![Idx(s)] = s] /\ UNCHANGED cursor
                   ELSE cursor' = s /\ UNCHANGED avail
       /\ published' = published \cup {s}
    /\ Leave(p, IF "publish_first" \in Seeded THEN "pn_write" ELSE AfterStore(p))
    /\ UNCHANGED <<claim, slot, cseq, sync, handled, gave, dead, bad>>

----
(* signal_all_when_blocking (416-419) of the blocking strategy *)

SignalLock(t) ==                             \* 417
    /\ pc[t] = "sg_lock" /\ mutex = NONE
    /\ mutex' = t
    /\ Goto(t, "sg_notify")
    /\ UNCHANGED <<ring, cseq, alerted, asleep, loc, ghosts>>

SignalNotify(t) ==                           \* 418: every sleeper wakes and wants the lock
    /\ pc[t] = "sg_notify"
    /\ asleep' = {}
    /\ pc' = [u \in Threads |-> IF u \in asleep THEN "wb_relock"
                                ELSE IF u /= t THEN pc[u]
                                ELSE IF "signal_no_lock" \in Seeded THEN AfterSignal(t)
                                ELSE "sg_unlock"]
    /\ loc' = IF "signal_no_lock" \in Seeded /\ t /= Closer THEN [loc EXCEPT ![t] = NoLoc] ELSE loc
    /\ UNCHANGED <<ring, cseq, alerted, mutex, ghosts>>

SignalUnlock(t) ==                           \* 419
    /\ pc[t] = "sg_unlock"
    /\ mutex' = NONE
    /\ Leave(t, AfterSignal(t))
    /\ UNCHANGED <<ring, cseq, alerted, asleep, ghosts>>

----
(* A consumer: run (686-710), wait_for of its barrier (450-462) and of the strategy *)

\* get_cursor of the ring's sequencer (135-137, 226-228) and of the dependent one.
\* behind_ring: the consumer behind another one is made with the ring's in both places.
RingCursor   == IF Multi THEN claim ELSE cursor
DepCursor(c) == IF c \in Behind /\ "behind_ring" \notin Seeded THEN cseq[Front] ELSE RingCursor

\* The batch up to hi: handle it, or, with nothing in it, only store the sequence (691, 701).
\* seq_first: the sequence is stored before the batch is handled.
Batch(c, hi, l) ==
    /\ loc' = [loc EXCEPT ![c] = [l EXCEPT !.a = hi, !.s = 0]]
    /\ Goto(c, IF l.next <= hi /\ "seq_first" \notin Seeded THEN "cr_read" ELSE "cr_set")

\* get_highest_published_sequence (149-151, 238-250) for the sequences next to a.
Highest(c, a) ==
    IF Multi /\ "multi_unchecked" \notin Seeded /\ loc[c].next <= a
    THEN /\ loc' = [loc EXCEPT ![c].a = a, ![c].s = loc[c].next]
         /\ Goto(c, "cb_check")
    ELSE Batch(c, a, loc[c])

\* What the barrier does with the strategy's answer a (459-461). Fixed "clamp": it cuts the
\* answer at the cursor of the dependent sequencer first.
Answered(c, a) ==
    IF "clamp" \in Fixed THEN Local(c, "a", a) /\ Goto(c, "cb_clamp") ELSE Highest(c, a)

\* The answer while the lock is held: it is released on the way out.
AnsweredLocked(c, a) == Local(c, "a", a) /\ Goto(c, "wb_unlock")

SpinAlert(c) ==                              \* 307, 337
    /\ pc[c] = "ws_alert"
    /\ Goto(c, IF alerted[c] THEN "wa_cursor" ELSE "ws_cursor")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

SpinCursor(c) ==                             \* 310-312, 340-342
    /\ pc[c] = "ws_cursor"
    /\ LET a == DepCursor(c) + (IF OverAnswer THEN 1 ELSE 0) IN
       IF a >= loc[c].next THEN Answered(c, a) ELSE Goto(c, "ws_alert") /\ UNCHANGED loc
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

\* after_alert (283-290): what is left, else the alert. alert_drops: the alert at once.
\* Fixed "alert_published": it asks for the highest published sequence.
AfterAlert(c) ==
    /\ pc[c] = "wa_cursor"
    /\ LET next == loc[c].next
           a == DepCursor(c)
           left == /\ a >= next
                   /\ "alert_drops" \notin Seeded
                   /\ ("alert_published" \in Fixed /\ Multi) => avail[Idx(next)] = next IN
       /\ Check(left /\ Multi => next \in published, "alert")
       /\ IF left
          THEN IF mutex = c THEN AnsweredLocked(c, a) ELSE Answered(c, a)
          ELSE IF mutex = c THEN AnsweredLocked(c, -1) ELSE Goto(c, "cr_alerted") /\ UNCHANGED loc
    /\ UNCHANGED <<ring, cseq, sync, handled, published, gave, dead>>

\* What the blocking strategy sleeps on: the dependent sequencer. Fixed "wait_on_cursor":
\* the producers' cursor, and then it spins on the dependent one. Fixed "wait_published": with
\* many producers, the published sequences instead of the claimed ones.
OnCursor == "wait_on_cursor" \in Fixed
WaitedFor(c) ==
    LET next == loc[c].next IN
    IF c \in Behind /\ ~OnCursor THEN cseq[Front]
    ELSE IF "wait_published" \in Fixed /\ Multi /\ avail[Idx(next)] /= next THEN next - 1
    ELSE RingCursor

BlockFirst(c) ==                             \* 390-391
    /\ pc[c] = "wb_first"
    /\ LET a == WaitedFor(c) IN
       IF a < loc[c].next THEN Goto(c, "wb_lock") /\ UNCHANGED loc
       ELSE IF OnCursor THEN Goto(c, "wf_dep") /\ UNCHANGED loc
       ELSE Answered(c, a)
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

BlockLock(c) ==                              \* 392, and 397 on the way out of the wait
    /\ pc[c] \in {"wb_lock", "wb_relock"} /\ mutex = NONE
    /\ mutex' = c
    /\ Goto(c, "wb_cond")
    /\ UNCHANGED <<ring, cseq, alerted, asleep, loc, ghosts>>

BlockCondition(c) ==                         \* 393
    /\ pc[c] = "wb_cond"
    /\ Goto(c, IF WaitedFor(c) < loc[c].next THEN "wb_alert" ELSE "wb_last")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

BlockAlert(c) ==                             \* 394
    /\ pc[c] = "wb_alert"
    /\ Goto(c, IF alerted[c] THEN "wa_cursor" ELSE "wb_sleep")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

BlockSleep(c) ==                             \* 397: the lock is released and c sleeps, at once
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

BlockLast(c) ==                              \* 401
    /\ pc[c] = "wb_last"
    /\ AnsweredLocked(c, WaitedFor(c))
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

\* 402, 395: the lock is released. The loop at 404-411 never runs: a is at least next, as a
\* cursor never goes back. An answer of -1 is the alert.
BlockUnlock(c) ==
    /\ pc[c] = "wb_unlock"
    /\ mutex' = NONE
    /\ IF loc[c].a < loc[c].next THEN Goto(c, "cr_alerted") /\ Local(c, "a", 0)
       ELSE IF OnCursor THEN Goto(c, "wf_dep") /\ Local(c, "a", 0)
       ELSE Answered(c, loc[c].a)
    /\ UNCHANGED <<ring, cseq, alerted, asleep, ghosts>>

\* Fixed "wait_on_cursor": the spin on the dependent sequencer, with the alert looked at.
FixedDepend(c) ==
    /\ pc[c] = "wf_dep"
    /\ LET a == DepCursor(c) IN
       IF a >= loc[c].next THEN Answered(c, a) ELSE Goto(c, "wf_alert") /\ UNCHANGED loc
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>
FixedAlert(c) ==
    /\ pc[c] = "wf_alert"
    /\ Goto(c, IF alerted[c] THEN "wa_cursor" ELSE "wf_dep")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

BarrierCheck(c) ==                           \* 238-250, 254-257: one entry at a time
    /\ pc[c] = "cb_check"
    /\ LET l == loc[c]
           here == IF "avail_flag" \in Seeded THEN avail[Idx(l.s)] >= 0 ELSE avail[Idx(l.s)] = l.s IN
       /\ IF ~here THEN Batch(c, l.s - 1, l)
          ELSE IF l.s = l.a THEN Batch(c, l.a, l)
          ELSE Local(c, "s", l.s + 1) /\ UNCHANGED pc
       /\ Check(~Blocking \/ here \/ l.s > l.next, "nothing")
    /\ UNCHANGED <<ring, cseq, sync, handled, published, gave, dead>>

BarrierClamp(c) ==                           \* Fixed "clamp"
    /\ pc[c] = "cb_clamp"
    /\ Highest(c, Min(loc[c].a, DepCursor(c)))
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

ReadPcs == {"cr_read"}

Handle(c) ==                                 \* 693-699
    /\ pc[c] = "cr_read"
    /\ LET l == loc[c]
           n == IF "skip_batch" \in Seeded THEN l.a ELSE l.next IN
       /\ bad' = bad \cup (IF slot[Idx(n)] = n THEN {} ELSE {"event"})
                     \cup (IF n \in published THEN {} ELSE {"unpublished"})
                     \cup (IF n = handled[c] THEN {} ELSE {"order"})
       /\ handled' = [handled EXCEPT ![c] = @ + 1]
       /\ Local(c, "next", n + 1)
       /\ Goto(c, IF n + 1 <= l.a THEN "cr_read"
                  ELSE IF "seq_first" \in Seeded THEN FirstWait ELSE "cr_set")
    /\ UNCHANGED <<ring, cseq, sync, published, gave, dead>>

HandlerPanics(c) ==                          \* 694: nothing catches it, the thread ends
    /\ PanicHandler /\ pc[c] = "cr_read"
    /\ dead' = dead \cup {c}
    /\ Goto(c, "dead")
    /\ UNCHANGED <<ring, cseq, sync, loc, handled, published, gave, bad>>

StoreSequence(c) ==                          \* 701
    /\ pc[c] = "cr_set"
    /\ cseq' = [cseq EXCEPT ![c] = loc[c].a]
    /\ IF "seq_first" \in Seeded /\ loc[c].next <= loc[c].a
       THEN Goto(c, "cr_read") /\ UNCHANGED loc
       ELSE Goto(c, FirstWait) /\ Local(c, "a", 0)
    /\ UNCHANGED <<ring, sync, ghosts>>

RunAlerted(c) ==                             \* 703-707
    /\ pc[c] = "cr_alerted"
    /\ Goto(c, IF alerted[c] THEN "stopped" ELSE FirstWait)
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

----
(* The drop of the producer (638-651) *)

CloseStart ==
    /\ pc[Closer] = "idle"
    /\ Goto(Closer, IF Barriers = <<>> THEN "closed" ELSE "cl_alert")
    /\ UNCHANGED <<ring, cseq, sync, loc, ghosts>>

CloseAlert ==                                \* 642, 471
    /\ pc[Closer] = "cl_alert"
    /\ alerted' = [alerted EXCEPT ![Barriers[loc[Closer].k]] = TRUE]
    /\ Goto(Closer, IF "alert_no_signal" \in Seeded THEN "cl_next" ELSE AfterStore(Closer))
    /\ UNCHANGED <<ring, cseq, mutex, asleep, loc, ghosts>>

CloseNext ==                                 \* 641-643 to 645
    /\ pc[Closer] = "cl_next"
    /\ IF StageDrop THEN Goto(Closer, "cl_join") /\ UNCHANGED loc
       ELSE IF loc[Closer].k < Len(Barriers)
       THEN Local(Closer, "k", loc[Closer].k + 1) /\ Goto(Closer, "cl_alert")
       ELSE Local(Closer, "k", 1) /\ Goto(Closer, "cl_join")
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

CloseJoin ==                                 \* 645-649: waits for the thread's end, however it ended
    /\ pc[Closer] = "cl_join"
    /\ LET k == loc[Closer].k IN
       /\ pc[Barriers[k]] \in {"stopped", "dead"}
       /\ IF k < Len(Barriers)
          THEN Local(Closer, "k", k + 1) /\ Goto(Closer, IF StageDrop THEN "cl_alert" ELSE "cl_join")
          ELSE Local(Closer, "k", 1) /\ Goto(Closer, "closed")
    /\ UNCHANGED <<ring, cseq, sync, ghosts>>

----
ProducerStep(p) ==
    \/ Claim(p) \/ LoadList(p) \/ Gate(p) \/ LastTurn(p) \/ Write(p) \/ Abandon(p) \/ Publish(p)
    \/ SignalLock(p) \/ SignalNotify(p) \/ SignalUnlock(p)

ConsumerStep(c) ==
    \/ SpinAlert(c) \/ SpinCursor(c) \/ AfterAlert(c)
    \/ BlockFirst(c) \/ BlockLock(c) \/ BlockCondition(c) \/ BlockAlert(c) \/ BlockSleep(c)
    \/ SpuriousWake(c) \/ BlockLast(c) \/ BlockUnlock(c) \/ FixedDepend(c) \/ FixedAlert(c)
    \/ BarrierCheck(c) \/ BarrierClamp(c)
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

\* No producer waits for the sequence of a consumer whose thread has ended.
NoDeadGate ==
    \A p \in Producers : pc[p] = "pn_gate" =>
        Stopped \/ \A c \in Gating \cap dead : GateSeq(c) >= loc[p].seq - N

\* What consumer c sleeps for has happened: its next event is there, or its barrier is alerted.
Ready(c) ==
    \/ alerted[c]
    \/ IF c \in Behind THEN cseq[Front] >= loc[c].next
       ELSE IF Multi THEN avail[Idx(loc[c].next)] = loc[c].next
       ELSE cursor >= loc[c].next
\* A thread that is about to wake every sleeper.
SignalPending == \E t \in Threads : pc[t] \in {"sg_lock", "sg_notify"}
NoLostWakeup == \A c \in asleep : Ready(c) => SignalPending

\* after_alert answers "events are left" only if the next one was published (278-282).
AlertStops == "alert" \notin bad

\* The blocking strategy answers only when an event can be handled.
BlockingSleeps == "nothing" \notin bad

\* When the producer's drop returns, every consumer whose handler did not panic has handled
\* every event published (up to the first sequence that nobody published, if there is one).
Reachable == {s \in published : \A g \in gave : s < g}
AllHandledAtDrop ==
    pc[Closer] = "closed" => \A c \in Consumers \ dead : \A s \in Reachable : s < handled[c]

====
