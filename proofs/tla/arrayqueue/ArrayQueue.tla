---- MODULE ArrayQueue ----
(***************************************************************************)
(* ArrayQueue (kovan-queue/src/array_queue.rs): one action for each atomic *)
(* step of push, pop, is_empty and is_full, transcribed from the code.     *)
(*                                                                         *)
(* A position names a slot (position modulo the capacity) and a lap. A     *)
(* push claims the tail's position, writes the value and stores the stamp  *)
(* "occupied" (position + 1); a pop claims the head's position, takes the  *)
(* value and stores the stamp "free for the next lap" (position + lap).    *)
(*                                                                         *)
(* A value is named by the number of the push that wrote it (the n-th      *)
(* claim of the tail), which is all that matters of it: values are never   *)
(* compared by the code. A fence and the load behind it are one action.    *)
(* Steps are sequentially consistent. The numbers at the actions are lines *)
(* of array_queue.rs.                                                      *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    Threads,
    Cap,        \* the capacity: a power of two (78-79)
    Mod,        \* positions are counted modulo Mod (usize::MAX + 1 in the code)
    Start,      \* the first position (0 in the code; close to Mod to cross the wrap)
    WeakCas,    \* TRUE: compare_exchange_weak may fail although the value matches
    Mutation    \* "none", or the one defect put back (see the README)

VARIABLES
    head, tail, \* the two positions (43, 46)
    stamp,      \* per slot, its stamp (34)
    val,        \* per slot, the number of the push whose value is in it, or NoVal (37)
    pc, loc,    \* per thread: its next step; the position it works on, its claim's number
    np, nq,     \* ghost: how many pushes and how many pops claimed a position
    saw,        \* ghost: per thread, what the queue was at some state of its call
    bad         \* ghost: the wrong answers and values met so far

shared == <<head, tail, stamp, val>>
vars == <<shared, pc, loc, np, nq, saw, bad>>

NoVal == -1
Slots == 0 .. Cap - 1

\* One lap of positions (54-64, 92): twice the capacity, so that the stamp of an occupied slot
\* never equals the stamp of a slot free for the next lap. Mutation "old_lap": the scheme before.
Lap == IF Mutation = "old_lap" THEN Cap ELSE 2 * Cap

ASSUME Cap \in {1, 2, 4, 8, 16, 32, 64} /\ Mod % Lap = 0 /\ Start % Lap = 0 /\ Start < Mod

Idx(p)     == p % Cap                                     \* tail & mask (111, 156)
Wrap(p)    == p % Mod                                     \* wrapping arithmetic
NextLap(p) == Wrap((p - (p % Lap)) + Lap)                 \* next_lap (101-103)
After(p)   == IF Idx(p) + 1 < Cap \/ Mutation = "no_jump"    \* 116-120, 161-165
              THEN Wrap(p + 1) ELSE NextLap(p)
\* The position of the n-th claim (ghost).
PosOf(n)   == Wrap((Start + ((n \div Cap) * Lap)) + (n % Cap))

NoLoc == [pos |-> 0, n |-> 0]

Init ==
    /\ head = Start /\ tail = Start
    /\ stamp = [i \in Slots |-> Start + i]                \* 82-87
    /\ val = [i \in Slots |-> NoVal]
    /\ pc = [t \in Threads |-> "idle"]
    /\ loc = [t \in Threads |-> NoLoc]
    /\ np = 0 /\ nq = 0
    /\ saw = [t \in Threads |-> {}]
    /\ bad = {}

----
\* Ghost: what the queue is (a claimed push counts as an element, a claimed pop does not).
Now(p, q) == (IF p = q THEN {"empty"} ELSE {"some"}) \cup (IF p - q = Cap THEN {"full"} ELSE {"room"})

PushPcs == {"pu_tail", "pu_stamp", "pu_cas", "pu_val", "pu_set", "pu_head"}
PopPcs  == {"po_head", "po_stamp", "po_cas", "po_val", "po_set", "po_tail"}

\* The facts an operation's answer rests on.
Rel(p) == CASE p \in PushPcs -> {"full"}
            [] p \in PopPcs  -> {"empty"}
            [] p \in {"ie_1", "ie_2"} -> {"empty", "some"}
            [] p \in {"if_1", "if_2"} -> {"full", "room"}
            [] OTHER -> {}

\* What each running call has seen, over every state it was running in, the new one included.
Watch ==
    saw' = [u \in Threads |->
              IF pc'[u] = "idle" THEN {}
              ELSE (IF pc[u] = "idle" THEN {} ELSE saw[u]) \cup (Now(np', nq') \cap Rel(pc'[u]))]

Goto(t, l)  == pc' = [pc EXCEPT ![t] = l]
Return(t)   == pc' = [pc EXCEPT ![t] = "idle"] /\ loc' = [loc EXCEPT ![t] = NoLoc]
Check(ok, name) == bad' = IF ok THEN bad ELSE bad \cup {name}
\* Back to the top of the loop: the position is loaded again (146, 190).
Again(t, l) == Goto(t, l) /\ loc' = [loc EXCEPT ![t] = NoLoc]

----
(* push (106-148) *)

PushStart(t) == pc[t] = "idle" /\ Goto(t, "pu_tail") /\ UNCHANGED <<shared, loc, np, nq, bad>>

PushLoadTail(t) ==                                        \* 108, 146
    /\ pc[t] = "pu_tail"
    /\ loc' = [loc EXCEPT ![t].pos = tail]
    /\ Goto(t, "pu_stamp")
    /\ UNCHANGED <<shared, np, nq, bad>>

PushLoadStamp(t) ==                                       \* 113, 115, 132, 143
    /\ pc[t] = "pu_stamp"
    /\ LET p == loc[t].pos
           st == stamp[Idx(p)] IN
       IF p = st
       THEN Goto(t, "pu_cas") /\ UNCHANGED <<loc, bad>>
       ELSE IF Wrap(st + Lap) = p + 1
       THEN IF Mutation = "full_no_recheck"
            THEN Check("full" \in saw[t], "push_full") /\ Return(t)
            ELSE Goto(t, "pu_head") /\ UNCHANGED <<loc, bad>>
       ELSE Again(t, "pu_tail") /\ UNCHANGED bad
    /\ UNCHANGED <<shared, np, nq>>

PushCas(t) ==                                             \* 121-125
    /\ pc[t] = "pu_cas"
    /\ \/ /\ tail = loc[t].pos \/ Mutation = "tail_store"
          /\ tail' = After(loc[t].pos)
          /\ np' = np + 1
          /\ loc' = [loc EXCEPT ![t].n = np]
          /\ Goto(t, IF Mutation = "stamp_first" THEN "pu_set" ELSE "pu_val")
       \/ /\ tail /= loc[t].pos \/ WeakCas
          /\ Mutation # "tail_store"
          /\ Again(t, "pu_tail")
          /\ UNCHANGED <<tail, np>>
    /\ UNCHANGED <<head, stamp, val, nq, bad>>

PushValue(t) ==                                           \* 126-128
    /\ pc[t] = "pu_val"
    /\ val' = [val EXCEPT ![Idx(loc[t].pos)] = loc[t].n]
    /\ IF Mutation = "stamp_first" THEN Return(t) ELSE Goto(t, "pu_set") /\ UNCHANGED loc
    /\ UNCHANGED <<head, tail, stamp, np, nq, bad>>

PushStamp(t) ==                                           \* 129-130
    /\ pc[t] = "pu_set"
    /\ stamp' = [stamp EXCEPT ![Idx(loc[t].pos)] = loc[t].pos + 1]
    /\ IF Mutation = "stamp_first" THEN Goto(t, "pu_val") /\ UNCHANGED loc ELSE Return(t)
    /\ UNCHANGED <<head, tail, val, np, nq, bad>>

PushLoadHead(t) ==                                        \* 137-142
    /\ pc[t] = "pu_head"
    /\ IF Wrap(head + Lap) = loc[t].pos
       THEN Check("full" \in saw[t], "push_full") /\ Return(t)
       ELSE Again(t, "pu_tail") /\ UNCHANGED bad
    /\ UNCHANGED <<shared, np, nq>>

----
(* pop (151-192) *)

PopStart(t) == pc[t] = "idle" /\ Goto(t, "po_head") /\ UNCHANGED <<shared, loc, np, nq, bad>>

PopLoadHead(t) ==                                         \* 153, 190
    /\ pc[t] = "po_head"
    /\ loc' = [loc EXCEPT ![t].pos = head]
    /\ Goto(t, "po_stamp")
    /\ UNCHANGED <<shared, np, nq, bad>>

PopLoadStamp(t) ==                                        \* 158, 160, 178, 187
    /\ pc[t] = "po_stamp"
    /\ LET p == loc[t].pos
           st == stamp[Idx(p)] IN
       IF p + 1 = st
       THEN Goto(t, "po_cas") /\ UNCHANGED <<loc, bad>>
       ELSE IF p = st
       THEN IF Mutation = "empty_no_recheck"
            THEN Check("empty" \in saw[t], "pop_empty") /\ Return(t)
            ELSE Goto(t, "po_tail") /\ UNCHANGED <<loc, bad>>
       ELSE Again(t, "po_head") /\ UNCHANGED bad
    /\ UNCHANGED <<shared, np, nq>>

PopCas(t) ==                                              \* 166-170
    /\ pc[t] = "po_cas"
    /\ \/ /\ head = loc[t].pos \/ Mutation = "head_store"
          /\ head' = After(loc[t].pos)
          /\ nq' = nq + 1
          /\ loc' = [loc EXCEPT ![t].n = nq]
          /\ Goto(t, IF Mutation = "free_first" THEN "po_set" ELSE "po_val")
       \/ /\ head /= loc[t].pos \/ WeakCas
          /\ Mutation # "head_store"
          /\ Again(t, "po_head")
          /\ UNCHANGED <<head, nq>>
    /\ UNCHANGED <<tail, stamp, val, np, bad>>

PopValue(t) ==                                            \* 171
    /\ pc[t] = "po_val"
    /\ Check(val[Idx(loc[t].pos)] = loc[t].n, "value")
    /\ val' = [val EXCEPT ![Idx(loc[t].pos)] = NoVal]
    /\ IF Mutation = "free_first" THEN Return(t) ELSE Goto(t, "po_set") /\ UNCHANGED loc
    /\ UNCHANGED <<head, tail, stamp, np, nq>>

PopStamp(t) ==                                            \* 174-176
    /\ pc[t] = "po_set"
    /\ stamp' = [stamp EXCEPT ![Idx(loc[t].pos)] =
                    IF Mutation = "free_same_lap" THEN loc[t].pos ELSE Wrap(loc[t].pos + Lap)]
    /\ IF Mutation = "free_first" THEN Goto(t, "po_val") /\ UNCHANGED loc ELSE Return(t)
    /\ UNCHANGED <<head, tail, val, np, nq, bad>>

PopLoadTail(t) ==                                         \* 181-186
    /\ pc[t] = "po_tail"
    /\ IF tail = loc[t].pos
       THEN Check("empty" \in saw[t], "pop_empty") /\ Return(t)
       ELSE Again(t, "po_head") /\ UNCHANGED bad
    /\ UNCHANGED <<shared, np, nq>>

----
(* is_empty (200-204) and is_full (210-220): two loads and a comparison *)

IsEmptyStart(t) == pc[t] = "idle" /\ Goto(t, "ie_1") /\ UNCHANGED <<shared, loc, np, nq, bad>>

IsEmptyFirst(t) ==                                        \* 201
    /\ pc[t] = "ie_1"
    /\ loc' = [loc EXCEPT ![t].pos = IF Mutation = "is_empty_order" THEN tail ELSE head]
    /\ Goto(t, "ie_2")
    /\ UNCHANGED <<shared, np, nq, bad>>

IsEmptySecond(t) ==                                       \* 202-203
    /\ pc[t] = "ie_2"
    /\ LET answer == loc[t].pos = IF Mutation = "is_empty_order" THEN head ELSE tail IN
       Check((IF answer THEN "empty" ELSE "some") \in saw[t], "is_empty")
    /\ Return(t)
    /\ UNCHANGED <<shared, np, nq>>

IsFullStart(t) == pc[t] = "idle" /\ Goto(t, "if_1") /\ UNCHANGED <<shared, loc, np, nq, bad>>

\* The tail first (216-217): the head only grows and the tail is never more than a lap ahead of
\* it, so a tail one lap ahead of a head read after it had not moved when that head was read.
\* Mutation "is_full_head_first" (0.2.6): the head first, where a pop and a push between the
\* two loads make the same difference in a queue that never was full.
TailFirst == Mutation # "is_full_head_first"

IsFullFirst(t) ==                                         \* 216
    /\ pc[t] = "if_1"
    /\ loc' = [loc EXCEPT ![t].pos = IF TailFirst THEN tail ELSE head]
    /\ Goto(t, "if_2")
    /\ UNCHANGED <<shared, np, nq, bad>>

IsFullSecond(t) ==                                        \* 217-219
    /\ pc[t] = "if_2"
    /\ LET h == IF TailFirst THEN head ELSE loc[t].pos
           l == IF TailFirst THEN loc[t].pos ELSE tail
           answer == l = Wrap(h + Lap) IN
       Check((IF answer THEN "full" ELSE "room") \in saw[t], "is_full")
    /\ Return(t)
    /\ UNCHANGED <<shared, np, nq>>

----
\* A step inside an operation that is running.
Step(t) ==
    \/ PushLoadTail(t) \/ PushLoadStamp(t) \/ PushCas(t) \/ PushValue(t) \/ PushStamp(t)
    \/ PushLoadHead(t)
    \/ PopLoadHead(t) \/ PopLoadStamp(t) \/ PopCas(t) \/ PopValue(t) \/ PopStamp(t)
    \/ PopLoadTail(t)
    \/ IsEmptyFirst(t) \/ IsEmptySecond(t) \/ IsFullFirst(t) \/ IsFullSecond(t)

----
(* Invariants *)

TypeOK ==
    /\ head \in 0 .. Mod - 1 /\ tail \in 0 .. Mod - 1
    /\ stamp \in [Slots -> 0 .. Mod - 1]
    /\ val \in [Slots -> Nat \cup {NoVal}]
    /\ pc \in [Threads -> {"idle", "ie_1", "ie_2", "if_1", "if_2"} \cup PushPcs \cup PopPcs]

\* A slot's value is accessed by one thread at a time: two threads that are both about to
\* access it would be a data race (every access writes: a pop moves the value out).
SlotExclusive ==
    \A t, u \in Threads :
        (t /= u /\ {pc[t], pc[u]} \subseteq {"pu_val", "po_val"})
            => Idx(loc[t].pos) /= Idx(loc[u].pos)

\* The pop that claimed the n-th position takes what the push that claimed it wrote: no
\* value is torn, returned twice or out of order.
ValueOfPosition == "value" \notin bad

\* The queue never holds more than its capacity.
NeverOverFull == np - nq \in 0 .. Cap

\* The claims are the positions, across the wrap.
PositionsInOrder == head = PosOf(nq) /\ tail = PosOf(np)

\* With no operation running: the slots hold exactly the values pushed and not popped, each
\* in its slot with the stamp that lets it be popped, and every other slot can be pushed to.
NothingLost ==
    (\A t \in Threads : pc[t] = "idle") =>
        /\ \A n \in nq .. np - 1 :
              val[Idx(PosOf(n))] = n /\ stamp[Idx(PosOf(n))] = PosOf(n) + 1
        /\ \A n \in np .. nq + Cap - 1 :
              val[Idx(PosOf(n))] = NoVal /\ stamp[Idx(PosOf(n))] = PosOf(n)

\* pop answers None, and push hands the value back, only if the queue was empty, or full,
\* at some moment of the call.
EmptyTruthful == "pop_empty" \notin bad
FullTruthful  == "push_full" \notin bad

\* is_empty and is_full answer what was the case at some moment of the call.
IsEmptyTruthful == "is_empty" \notin bad
IsFullTruthful  == "is_full" \notin bad

====
