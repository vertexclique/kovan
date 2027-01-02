---- MODULE MC_seg ----
(***************************************************************************)
(* Model checking of seg_queue.tla: which thread starts which operation    *)
(* and how many are bounded; every step inside an operation, and the       *)
(* moment kovan frees a retired segment, are left free. After the last     *)
(* operation the queue is dropped. See brief-coverage.md.                  *)
(***************************************************************************)
EXTENDS seg_queue

CONSTANTS
    Pushers, PushOps,       \* the threads that push, and how many values each at most
    Poppers, PopOps,        \* the threads that pop
    TryPoppers, TryOps,     \* the threads that call try_pop
    Askers, AskOps          \* the threads that call is_empty and len

VARIABLES
    cnt,                    \* per thread, the operations of each kind it started
    dropped                 \* the queue was dropped
mcVars == <<vars, cnt, dropped>>

MCInit ==
    /\ Init
    /\ cnt = [t \in Threads |-> [push |-> 0, pop |-> 0, try |-> 0, ask |-> 0]]
    /\ dropped = FALSE

Count(t, f) == cnt' = [cnt EXCEPT ![t][f] = @ + 1]

MCStart(t) ==
    /\ ~dropped
    /\ \/ t \in Pushers /\ cnt[t].push < PushOps /\ PushStart(t) /\ Count(t, "push")
       \/ t \in Poppers /\ cnt[t].pop < PopOps /\ PopStart(t, "pop") /\ Count(t, "pop")
       \/ t \in TryPoppers /\ cnt[t].try < TryOps /\ PopStart(t, "try") /\ Count(t, "try")
       \/ t \in Askers /\ cnt[t].ask < AskOps /\ (IsEmptyStart(t) \/ LenStart(t)) /\ Count(t, "ask")
    /\ UNCHANGED dropped

Done(t) ==
    /\ pc[t] = "idle"
    /\ t \in Pushers => cnt[t].push = PushOps
    /\ t \in Poppers => cnt[t].pop = PopOps
    /\ t \in TryPoppers => cnt[t].try = TryOps
    /\ t \in Askers => cnt[t].ask = AskOps
AllDone == \A t \in Threads : Done(t)

MCDrop == AllDone /\ ~dropped /\ DropQueue /\ dropped' = TRUE /\ UNCHANGED cnt

\* Everything is over (so that TLC's deadlock check means a thread that is stuck, or a run that
\* needs more nodes than MaxNodes).
MCEnd == dropped /\ (\A n \in Nodes : nst[n] /= "retired") /\ UNCHANGED mcVars

MCNext ==
    \/ (\/ \E t \in Threads : (Step(t) /\ UNCHANGED <<cnt, dropped>>) \/ MCStart(t)
        \/ \E n \in Nodes : Free(n) /\ UNCHANGED <<cnt, dropped>>
        \/ MCDrop) /\ Watch
    \/ MCEnd

MCSpec == MCInit /\ [][MCNext]_mcVars

\* Threads of one role are interchangeable.
Role(t) == <<t \in Pushers, t \in Poppers, t \in TryPoppers, t \in Askers>>
Symm == {f \in Permutations(Threads) : \A t \in Threads : Role(f[t]) = Role(t)}

----
\* Progress (76-97): whatever a thread that stops for good was doing, the operations of the
\* others come to their end. Stopped: the threads that may stop, at any step.
CONSTANT Stopped
Moves(t) == (Step(t) /\ UNCHANGED <<cnt, dropped>>) \/ MCStart(t)
LiveSpec == MCSpec /\ \A t \in Threads \ Stopped : WF_mcVars(Moves(t) /\ Watch)
OpsFinish == <>(\A t \in Threads \ Stopped : Done(t))
====
