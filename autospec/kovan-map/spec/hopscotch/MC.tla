---- MODULE MC ----
(***************************************************************************)
(* Model checking of base.tla: which calls each thread makes, and how      *)
(* many, is bounded; every step inside a call is left free. The constants  *)
(* below select a scenario of ../../modeling-brief.md; ../brief-coverage.md*)
(* says which file checks what.                                            *)
(***************************************************************************)
EXTENDS base

CONSTANTS
    Writers, WriterOps, WriterKeys, WriterCalls, \* a role: its threads, which are interchangeable,
    Others, OtherOps, OtherKeys, OtherCalls,     \* the calls each may make (base.tla: KeyOps, iter,
    Readers, ReaderOps, ReaderKeys, ReaderCalls, \* clear), with which keys, and how many
    InitCap, InitSlots                           \* the map at the start: homes; the key in each slot

VARIABLE used
mcVars == <<vars, used>>

AllProcs == Writers \cup Others \cup Readers
OpsOf(p) == IF p \in Writers THEN WriterOps ELSE IF p \in Others THEN OtherOps ELSE ReaderOps
KeysOf(p) == IF p \in Writers THEN WriterKeys ELSE IF p \in Others THEN OtherKeys ELSE ReaderKeys
CallsOf(p) == IF p \in Writers THEN WriterCalls ELSE IF p \in Others THEN OtherCalls ELSE ReaderCalls
NoValue == {"get", "remove", "remove_if"}    \* the calls that bring no value

MCInit == InitWith(InitCap, InitSlots) /\ used = [p \in Procs |-> 0]

\* Every write brings a value of its own.
MCCall(p) ==
    /\ used[p] < CallsOf(p)
    /\ \E o \in OpsOf(p) :
          IF o \in {"iter", "clear"} THEN Start(p, [o |-> o, k |-> 0, v |-> NONE])
          ELSE \E k \in KeysOf(p) :
                  Start(p, [o |-> o, k |-> k, v |-> IF o \in NoValue THEN NONE ELSE <<p, used[p] + 1>>])
    /\ used' = [used EXCEPT ![p] = @ + 1]

MCStep(p) == Internal(p) /\ UNCHANGED used

\* Every thread has made its calls: the run is over (without this TLC would call it a deadlock).
Over ==
    /\ \A p \in Procs : pc[p] = "idle" /\ used[p] = CallsOf(p)
    /\ UNCHANGED mcVars

MCNext == (\E p \in Procs : MCStep(p) \/ MCCall(p)) \/ Over

MCSpec == MCInit /\ [][MCNext]_mcVars

\* Fair scheduling: a thread inside a call that can take a step takes one in the end. (The threads
\* are the caller's, run by the operating system.)
Fairness == \A p \in Procs : WF_mcVars(MCStep(p))
LiveSpec == MCSpec /\ Fairness

\* Every call returns.
Termination == \A p \in Procs : (pc[p] /= "idle") ~> (pc[p] = "idle")
\* The premise of Termination is reachable: this one has to be violated.
NoCall == \A p \in Procs : pc[p] = "idle"

\* Writers that never stop: each inserts its key and removes it again, for ever. The other threads
\* make their calls as above. Strong fairness: a thread that can take a step again and again takes
\* one in the end. (Can a stream of other writes keep a call from returning?)
Churn(p) ==
    /\ \E k \in WriterKeys : Start(p, IF used[p] = 0 THEN [o |-> "insert", k |-> k, v |-> <<p, 1>>]
                                      ELSE [o |-> "remove", k |-> k, v |-> NONE])
    /\ used' = [used EXCEPT ![p] = 1 - @]
EndlessStep(p) == MCStep(p) \/ (IF p \in Writers THEN Churn(p) ELSE MCCall(p))
EndlessSpec ==
    /\ MCInit /\ [][\E p \in Procs : EndlessStep(p)]_mcVars
    /\ \A p \in Procs : SF_mcVars(MCStep(p) \/ (p \in Writers /\ Churn(p)))
OthersReturn == \A p \in Others : (pc[p] /= "idle") ~> (pc[p] = "idle")

Symm == Permutations(Writers) \cup Permutations(Others) \cup Permutations(Readers)

\* Keys are numbers and their own hash. With four homes, keys 4 and 8 are of home 0, 1 and 5 of
\* home 1, 2 and 6 of home 2, 3 and 7 of home 3; with two homes, even keys are of home 0.
HashId(k) == k
\* Every key has one hash.
HashOne(k) == 0

\* Slots at the start: the key in slot 0, in slot 1, and so on; 0 for a free slot.
Empty    == <<>>
At1      == <<0, 1>>
At15     == <<0, 1, 5>>
At159    == <<0, 1, 5, 9>>
At41     == <<4, 1>>
At412    == <<4, 1, 2>>
At415    == <<4, 1, 5>>
At21     == <<2, 1>>
At4153   == <<4, 1, 5, 3>>
At81204  == <<8, 1, 2, 0, 4>>   \* eight homes: 8 and 16 are of home 0, 4 of home 4
AtEqual  == <<1, 2>>          \* both of home 0 under HashOne

\* A slow closure: the threads of Others may stop for good where a compute's closure runs, those of
\* Writers and Readers are scheduled fairly. (D-10: who waits for that closure?)
InClosure(p) == pc[p] \in {"held", "reserved"}
SlowClosures ==
    /\ \A p \in Writers \cup Readers : WF_mcVars(MCStep(p))
    /\ \A p \in Others : WF_mcVars(MCStep(p) /\ ~InClosure(p))
SlowSpec == MCSpec /\ SlowClosures
WritersReturn == \A p \in Writers : (pc[p] /= "idle") ~> (pc[p] = "idle")

====
