---- MODULE MC ----
(***************************************************************************)
(* Model checking of base.tla: each thread's own choices (which operation   *)
(* it starts next) are counted and bounded; every step inside an operation  *)
(* is left free. The limits and the two switches below select a scenario of *)
(* ../modeling-brief.md; see brief-coverage.md for which file checks what.  *)
(***************************************************************************)
EXTENDS base

CONSTANTS
    PinLimit,       \* pin() calls a thread makes at most
    LoadLimit,      \* protected loads
    ReplaceLimit,   \* a value swapped out and retired
    OwnLimit,       \* a value never shared, retired
    FlushLimit,     \* flush() calls
    PostLimit,      \* operations a thread starts from thread-local destructors that run
                    \* after kovan's exit (0: none)
    GuardPastExit,  \* TRUE: a guard may be kept in a thread-local that is destroyed after
                    \* kovan's exit. FALSE: a thread drops its guards before it ends.
    Retirers        \* the threads that retire and flush (the others pin, load and exit)

VARIABLE cnt
mcVars == <<vars, cnt>>

MCInit ==
    /\ Init
    /\ cnt = [t \in Threads |->
                [pins |-> 0, loads |-> 0, reps |-> 0, owns |-> 0, flushes |-> 0, post |-> 0]]

InPost(t) == phase[t] = "post"
MayStart(t) == ~InPost(t) \/ cnt[t].post < PostLimit
Count(t, f) ==
    cnt' = [cnt EXCEPT ![t][f] = @ + 1, ![t].post = IF InPost(t) THEN @ + 1 ELSE @]

MCOp(t) ==
    \/ /\ cnt[t].pins < PinLimit /\ MayStart(t)
       /\ OpPin(t) /\ Count(t, "pins")
    \/ \E g \in guards[t] :
          \/ /\ cnt[t].loads < LoadLimit /\ MayStart(t)
             /\ OpLoad(t, g) /\ Count(t, "loads")
          \/ /\ t \in Retirers /\ cnt[t].reps < ReplaceLimit /\ MayStart(t)
             /\ OpReplace(t, g) /\ Count(t, "reps")
          \/ /\ OpDrop(t, g) /\ UNCHANGED cnt
    \/ /\ t \in Retirers /\ cnt[t].owns < OwnLimit /\ MayStart(t)
       /\ OpRetireOwn(t) /\ Count(t, "owns")
    \/ /\ t \in Retirers /\ cnt[t].flushes < FlushLimit /\ MayStart(t)
       /\ OpFlush(t) /\ Count(t, "flushes")
    \/ /\ GuardPastExit \/ guards[t] = {}
       /\ OpExit(t) /\ UNCHANGED cnt
    \/ /\ OpEnd(t) /\ UNCHANGED cnt

MCNext == \E t \in Threads : (Internal(t) /\ UNCHANGED cnt) \/ MCOp(t)

MCSpec == MCInit /\ [][MCNext]_mcVars

\* For a hunt only (CONSTRAINT): the retirers do nothing until every other thread has
\* used up its operations after its exit and holds one guard. It leaves behaviours out,
\* so it serves to look for a violation and never to conclude that there is none.
Untouched(t) ==
    /\ cnt[t] = [pins |-> 0, loads |-> 0, reps |-> 0, owns |-> 0, flushes |-> 0, post |-> 0]
    /\ phase[t] = "run" /\ pc[t] = "idle"
KeeperReady(t) ==
    phase[t] = "post" /\ pc[t] = "idle" /\ cnt[t].post = PostLimit /\ Cardinality(guards[t]) = 1
RetirersLast ==
    (\A r \in Retirers : Untouched(r)) \/ (\A k \in Threads \ Retirers : KeeperReady(k))

\* Threads of one role are interchangeable.
Symm == Permutations(Retirers) \cup Permutations(Threads \ Retirers)

\* Depth guard for simulation runs.
Finite == TLCGet("level") < 2000

====
