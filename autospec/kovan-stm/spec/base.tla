---- MODULE base ----
(***************************************************************************)
(* kovan-stm: transactions on versioned variables (TL2).                    *)
(*                                                                          *)
(* Built from the code at 8eba37a (see ../modeling-brief.md), one action    *)
(* per atomic operation on shared memory. Every line reference is to       *)
(* kovan-stm/src/ at that revision. The model is sequentially consistent;   *)
(* weak.tla has the same protocol with the orderings the code writes.       *)
(*                                                                          *)
(* The parts: stm_state (state), stm_run (the closure and its loads),       *)
(* stm_commit (the commit and the ends), and this module (Next, the         *)
(* invariants).                                                             *)
(*                                                                          *)
(* kovan is taken as its documentation states it: a node loaded under a     *)
(* live guard, before it was retired, can be read until that guard drops;   *)
(* a node is retired once, after it was unlinked; destructors may run       *)
(* inside any call. What kovan asks of its user is checked here             *)
(* (LoadsLiveNode, RetiredOnce); what it does is checked in                 *)
(* ../../kovan/.                                                            *)
(*                                                                          *)
(* Not modeled (../modeling-brief.md, 3.2): reference counts, the types of  *)
(* the values, the length of the back-off, the overflow of the clock.       *)
(***************************************************************************)
EXTENDS stm_commit

Step(t) ==
    \/ Begin(t)
    \/ \E x \in Vars : LoadWord(t, x)
    \/ LoadPtr(t) \/ LoadAgain(t)
    \/ \E W \in SUBSET Vars : EndOk(t, W)
    \/ EndFail(t) \/ Nest(t)
    \/ LockLoad(t) \/ LockCas(t) \/ AbortUnlock(t)
    \/ ClockBump(t) \/ Validate(t)
    \/ Swap(t) \/ Retire(t) \/ Destructor(t) \/ RetirePanics(t) \/ Unlock(t)
    \/ CommitEnd(t) \/ AbortEnd(t)

\* A thread has nothing left to do, or no attempt left to do it with.
Finished(t) == stack[t] = <<>> /\ over[t] = Len(Prog[t])
Spent(t)    == made[t] = MaxAttempts[t] /\ (stack[t] = <<>> \/ At(t, "begin"))
AllAtRest   == \A t \in Threads : Finished(t) \/ Spent(t)

\* The last disjunct lets a finished run stay as it is, so that TLC reports as a deadlock any
\* other state without a successor: an attempt under way can always take a step.
Next == (\E t \in Threads : Step(t)) \/ (AllAtRest /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

\* Every thread that can take a step goes on taking steps: the operating system's scheduler.
FairSpec == Spec /\ \A t \in Threads : WF_vars(Step(t))

\* ---------------------------------------------------------------------------
\* What every state must look like
\* ---------------------------------------------------------------------------

TypeOK ==
    /\ \A e \in Engines : clock[e] \in Nat
    /\ \A x \in Vars : word[x].lock \in BOOLEAN /\ word[x].ver \in Nat
    /\ \A f \in Live :
         /\ f.pc \in {"begin", "run", "ld_ptr", "ld_again", "lk_load", "lk_cas", "clk", "val",
                      "swap", "retire", "unlock", "undo", "fin", "rb"}
         /\ f.kind \in {"top", "nested", "dtor"}
         /\ f.ws \subseteq Vars /\ f.held \subseteq f.ws /\ f.todo \subseteq DOMAIN f.rs
         /\ f.x \in 0..NVars
    /\ \A t \in Threads : over[t] <= Len(Prog[t]) /\ made[t] <= MaxAttempts[t]

\* A set lock bit belongs to an attempt under way that knows it holds it (it will unlock),
\* and an attempt holds no lock another one took.
LockOwned ==
    /\ \A x \in Vars : word[x].lock <=> owner[x] /= NULL
    /\ \A x \in Vars : owner[x] /= NULL => \E f \in Live : f.id = owner[x] /\ x \in f.held
    /\ \A f \in Live : \A x \in f.held : owner[x] = f.id

\* Of an attempt that ended without a commit nothing is installed.
AbortNoTrace ==
    \A x \in Vars : \A i \in 1..Len(chain[x]) :
        LET a == chain[x][i] IN a \in DOMAIN hist => hist[a].ok

\* With one engine: no version is ahead of the clock, and a variable's versions grow.
VersionsGrow ==
    /\ "a version did not grow" \notin odd
    /\ Cardinality(Engines) = 1 => \A x \in Vars, e \in Engines : word[x].ver <= clock[e]

\* With one engine, by the version numbers alone: what an attempt has read is the state at
\* its read version. Nothing in it is newer, and nothing was overwritten at or below it.
SnapshotAtRv ==
    \A f \in Live : f.pc \in {"run", "ld_ptr", "ld_again"} =>
        \A x \in DOMAIN f.rs :
            f.rs[x].ver <= f.rv /\ (word[x].ver = f.rs[x].ver \/ word[x].ver > f.rv)

\* The same for a commit past its validation, at its write version; what it both read and
\* stores is as it read it until it publishes it.
CommitAtWv ==
    \A f \in Live : f.pc \in {"swap", "retire", "unlock"} =>
        \A x \in DOMAIN f.rs :
            IF x \in f.held THEN word[x].ver = f.rs[x].ver
            ELSE word[x].ver = f.rs[x].ver \/ word[x].ver >= f.wv

\* What a commit replaces is what the transaction read, if it read that variable.
NoLostUpdate == "an update was lost" \notin odd

\* What the STM owes kovan.
LoadsLiveNode == "loaded a retired node" \notin odd
RetiredOnce   == {"retired twice", "retired while linked"} \cap odd = {}

\* Commit hooks run after the commit and with no lock held, rollback hooks without a commit.
HooksRight == {"a commit hook ran under a lock", "a rollback hook ran after a commit"} \cap odd = {}

\* An attempt that gives up does so because of a transaction of another thread that overlaps
\* it. So a transaction that runs alone commits at its first attempt.
AbortHasCause == "without cause" \notin odd
\* No attempt is blocked by a lock its own thread holds further out: only that thread could
\* release it, and it is waiting.
NoSelfDeadlock == "blocked by itself" \notin odd
\* No attempt is undone by a transaction its own thread ran inside it: the retry runs that
\* transaction again.
NoSelfDoom == "undone by itself" \notin odd

\* ---------------------------------------------------------------------------
\* Serializability and opacity: the graph of dependencies
\* ---------------------------------------------------------------------------

\* Attempts that have ended or are under way, with what they read and which attempts had
\* ended when they began.
InHist(a)  == a \in DOMAIN hist
FrameOf(a) == CHOOSE f \in Live : f.id = a
Reads(a)   == IF InHist(a) THEN hist[a].rd
              ELSE LET f == FrameOf(a) IN [x \in DOMAIN f.rs |-> f.rs[x].node]
Before(a)  == IF InHist(a) THEN hist[a].bf ELSE FrameOf(a).bf

\* Where in the installs of x attempt a comes: 0 when it is not one of them.
Place(a, x) ==
    IF \E i \in 1..Len(chain[x]) : chain[x][i] = a
    THEN CHOOSE i \in 1..Len(chain[x]) : chain[x][i] = a ELSE 0

\* What has to come before attempt a, among S: those whose write it read, those that ended
\* before it began, those whose write it overwrote, and those that read what it overwrote.
Preds(a, S) ==
    LET rd == Reads(a)
        over1(x) == LET i == Place(a, x) IN
                    IF i = 0 THEN {}
                    ELSE LET prev == IF i = 1 THEN Fresh ELSE chain[x][i - 1] IN
                         {prev} \cup {b \in S : x \in DOMAIN Reads(b) /\ Reads(b)[x] = prev}
    IN ((({rd[x] : x \in DOMAIN rd} \cup Before(a) \cup UNION {over1(x) : x \in Vars}) \cap S) \ {a})

RECURSIVE Acyclic(_, _)
Acyclic(S, P) ==
    IF S = {} THEN TRUE
    ELSE LET free == {a \in S : P[a] \cap S = {}}
         IN free /= {} /\ Acyclic(S \ free, P)

InOrder(S) == Acyclic(S, [a \in S |-> Preds(a, S)])

\* The transactions that committed, or are past the last point where they could fail.
Committed == {a \in DOMAIN hist : hist[a].ok}
             \cup {f.id : f \in {g \in Live : g.pc \in {"swap", "retire", "unlock", "fin"}}}
Attempts  == DOMAIN hist \cup Committed \cup {f.id : f \in {g \in Live : DOMAIN g.rs /= {}}}

\* The committed transactions can be put in one order that explains every value they read
\* and that keeps the order of those that did not overlap.
Serializable == InOrder(Committed)

\* So can all attempts together, those that failed and those that run counted as readers: no
\* attempt, at any moment, has seen values of two different states.
Opaque == "two values of one variable" \notin odd /\ InOrder(Attempts)

\* ---------------------------------------------------------------------------
\* Progress
\* ---------------------------------------------------------------------------

Terminates == <>(\A t \in Threads \ Forever : Finished(t))

====
