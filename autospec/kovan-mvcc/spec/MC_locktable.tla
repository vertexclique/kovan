---- MODULE MC_locktable ----
(***************************************************************************)
(* Bounded runs of lock_table.tla: each thread makes at most Calls calls.   *)
(***************************************************************************)
EXTENDS lock_table

CONSTANTS Alone, Together, Calls
VARIABLE calls

AllThreads == Alone \cup Together
\* The threads of Together serve one transaction, each of Alone one of its own.
Serves(p) == IF p \in Together THEN CHOOSE q \in Together : TRUE ELSE p
Perms == Permutations(Alone)

MCInit == LockInit /\ calls = [p \in Threads |-> 0]
MCNext ==
    \E p \in Threads :
        \/ Insert(p) /\ UNCHANGED calls
        \/ /\ calls[p] < Calls
           /\ \E k \in Keys : OpTryLock(p, k) \/ OpUnlock(p, k)
           /\ calls' = [calls EXCEPT ![p] = @ + 1]
MCSpec == MCInit /\ [][MCNext]_<<lvars, calls>>
====
