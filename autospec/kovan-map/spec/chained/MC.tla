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
    InitCap, InitKeys                            \* the map at the start: buckets; keys, in order

VARIABLE used
mcVars == <<vars, used>>

AllProcs == Writers \cup Others \cup Readers
OpsOf(p) == IF p \in Writers THEN WriterOps ELSE IF p \in Others THEN OtherOps ELSE ReaderOps
KeysOf(p) == IF p \in Writers THEN WriterKeys ELSE IF p \in Others THEN OtherKeys ELSE ReaderKeys
CallsOf(p) == IF p \in Writers THEN WriterCalls ELSE IF p \in Others THEN OtherCalls ELSE ReaderCalls
NoValue == {"get", "remove", "remove_if"}    \* the calls that bring no value

MCInit == InitWith(InitCap, InitKeys) /\ used = [p \in Procs |-> 0]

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

\* Keys are numbers and their own hash: keys 1 and 2 share the one bucket of a table of one and
\* part in a table of two; keys 1 and 3 part in a table of four.
HashId(k) == k
NoKeys == <<>>
Keys1  == <<1>>
Keys2  == <<2>>
Keys12 == <<1, 2>>
Keys13 == <<1, 3>>
Keys15 == <<1, 5>>
Keys123 == <<1, 2, 3>>

====
