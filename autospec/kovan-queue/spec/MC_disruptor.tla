---- MODULE MC_disruptor ----
(***************************************************************************)
(* Model checking of disruptor.tla: each producer publishes a bounded      *)
(* number of events, then the producer is dropped. The switches of the     *)
(* base module select a scenario of ../modeling-brief.md; brief-coverage.md *)
(* says which configuration checks what.                                   *)
(***************************************************************************)
EXTENDS disruptor

CONSTANT Events         \* publishes each producer starts

VARIABLE cnt
mcVars == <<vars, cnt>>

MCInit == Init /\ cnt = [p \in Producers |-> 0]

Produce(p) ==
    \/ ProducerStep(p) /\ UNCHANGED cnt
    \/ cnt[p] < Events /\ PublishStart(p) /\ cnt' = [cnt EXCEPT ![p] = @ + 1]

ProducersDone == \A p \in Producers : pc[p] = "idle" /\ cnt[p] = Events
Close == (CloserStep \/ (ProducersDone /\ CloseStart)) /\ UNCHANGED cnt

\* Everything is over (so that TLC's deadlock check means a thread that is stuck).
MCEnd == pc[Closer] = "closed" /\ UNCHANGED mcVars

MCNext ==
    \/ \E p \in Producers : Produce(p)
    \/ \E c \in Consumers : ConsumerStep(c) /\ UNCHANGED cnt
    \/ Close
    \/ MCEnd

MCSpec == MCInit /\ [][MCNext]_mcVars

Symm == Permutations(Producers)

----
\* Progress: with every thread running, every publish and the drop return.
LiveSpec ==
    /\ MCSpec
    /\ \A p \in Producers : WF_mcVars(Produce(p))
    /\ \A c \in Consumers : WF_mcVars(ConsumerStep(c) /\ UNCHANGED cnt)
    /\ WF_mcVars(Close)
AllDone == <>(pc[Closer] = "closed")
====
