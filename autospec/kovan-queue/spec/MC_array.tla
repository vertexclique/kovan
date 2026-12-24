---- MODULE MC_array ----
(***************************************************************************)
(* Model checking of array_queue.tla: which thread starts which operation  *)
(* and how many are bounded; every step inside an operation is left free.  *)
(* After the last operation the queue is dropped, which pops until it is   *)
(* empty (array_queue.rs:214-222). See brief-coverage.md.                  *)
(***************************************************************************)
EXTENDS array_queue

CONSTANTS
    Pushers, Poppers,       \* the threads that push, that pop (a thread may do both)
    AskEmpty, AskFull,      \* the threads that call is_empty, is_full
    Ops                     \* operations a thread starts at most

\* No run pushes a whole turn of the positions, after which a thread that slept through it would
\* find the position it knew (on the real counter that is half of usize::MAX + 1 pushes during
\* one call: 2^63, or 2^31 where usize has 32 bits). Not checked here, see brief-coverage.md.
ASSUME (Cardinality(Threads) * Ops + Cap) \div 2 < (Mod \div Lap) * Cap

VARIABLES
    cnt,        \* per thread, the operations it started
    dropping    \* the drain of the drop: "no", "run", "done", and nq at its last pop's start
mcVars == <<vars, cnt, dropping>>

MCInit ==
    /\ Init
    /\ cnt = [t \in Threads |-> 0]
    /\ dropping = [st |-> "no", q |-> 0]

MCStart(t) ==
    /\ cnt[t] < Ops /\ dropping.st = "no"
    /\ \/ t \in Pushers  /\ PushStart(t)
       \/ t \in Poppers  /\ PopStart(t)
       \/ t \in AskEmpty /\ IsEmptyStart(t)
       \/ t \in AskFull  /\ IsFullStart(t)
    /\ cnt' = [cnt EXCEPT ![t] = @ + 1]
    /\ UNCHANGED dropping

AllDone == \A t \in Threads : pc[t] = "idle" /\ cnt[t] = Ops

\* The thread that drops the queue (any one: every operation is over).
Dropper == CHOOSE t \in Threads : TRUE

MCDrop ==
    /\ AllDone /\ dropping.st /= "done"
    /\ IF dropping.st = "run" /\ dropping.q = nq
       THEN /\ dropping' = [dropping EXCEPT !.st = "done"]    \* the last pop answered None
            /\ UNCHANGED <<shared, pc, loc, np, nq, bad>>
       ELSE IF "drop_one" \in Seeded /\ dropping.st = "run"
       THEN dropping' = [dropping EXCEPT !.st = "done"] /\ UNCHANGED <<shared, pc, loc, np, nq, bad>>
       ELSE PopStart(Dropper) /\ dropping' = [st |-> "run", q |-> nq]
    /\ UNCHANGED cnt

\* Everything is over (so that TLC's deadlock check means a thread that is stuck).
MCEnd == dropping.st = "done" /\ UNCHANGED mcVars

MCNext ==
    \/ (\/ \E t \in Threads : (Step(t) /\ UNCHANGED <<cnt, dropping>>) \/ MCStart(t)
        \/ MCDrop) /\ Watch
    \/ MCEnd

MCSpec == MCInit /\ [][MCNext]_mcVars

\* The drop took every value.
DropTakesAll == dropping.st = "done" => nq = np

\* Threads of one role are interchangeable.
Role(t) == <<t \in Pushers, t \in Poppers, t \in AskEmpty, t \in AskFull>>
Symm == {f \in Permutations(Threads) : \A t \in Threads : Role(f[t]) = Role(t)}

----
\* Progress: with every thread running, every operation and the drop come to their end.
Moves(t) == (Step(t) /\ UNCHANGED <<cnt, dropping>>) \/ MCStart(t)
LiveSpec ==
    /\ MCSpec
    /\ \A t \in Threads : WF_mcVars(Moves(t) /\ Watch)
    /\ WF_mcVars(MCDrop /\ Watch)
OpsFinish == <>(dropping.st = "done")
====
