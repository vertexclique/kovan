---- MODULE MC ----
(***************************************************************************)
(* Bounded runs of base.tla: each transaction runs one program out of a set *)
(* (what it reads and writes, at which level, and whether it commits), a    *)
(* collector starts at most Rounds collections, at most Panics calls panic, *)
(* and a resolver may take over the locks of dead or of any transactions.   *)
(***************************************************************************)
EXTENDS base

CONSTANTS
    A, B, C,             \* groups of transactions; those of one group are alike
    ProgA, ProgB, ProgC, \* each group's programs
    Rounds, Panics,
    PanicAt,             \* the program counters a call may panic at
    Resolver,            \* "none", "dead" or "any": whose locks it resolves
    Reduce               \* TRUE: the quiet steps of a transaction follow at once

VARIABLES prog, ip, rounds, panics
mcV == <<rounds, panics>>
mcVars == <<vars, prog, ip, mcV>>

AllTxns == A \cup B \cup C
Perms == UNION {Permutations(G) : G \in {A, B, C} \ {{}}}

\* ---------------------------------------------------------------------------
\* Programs
\* ---------------------------------------------------------------------------

Ops(lvl, ops) == [lvl |-> lvl, ops |-> ops, end |-> "commit", any |-> 0]
Drops(lvl, ops) == [lvl |-> lvl, ops |-> ops, end |-> "drop", any |-> 0]
\* At most n operations of any kind, chosen as the run goes, and any end.
AnyOps(lvl, n) == [lvl |-> lvl, ops |-> <<>>, end |-> "any", any |-> n]
NoProg == Ops("none", <<>>)
Rd(k) == <<"r", k>>
Wr(k) == <<"w", k>>
De(k) == <<"d", k>>
Reg == <<"reg", 0>>   \* registered in flight: the embedder's first write intent
Hz  == <<"hz", 0>>    \* asks safe_read_ts for its horizon
SI == {"RC", "RR"}
Levels == {"RC", "RR", "SER"}
Nobody == {}
FirstKey == {1}
NoAge == -1
Never == FALSE

Writers == {Ops("RR", <<Rd(1), Wr(1)>>), Ops("RC", <<Rd(1), Wr(1)>>), Ops("RR", <<Wr(1), Wr(2)>>),
            Ops("RR", <<Wr(2), Wr(1)>>), Ops("RR", <<Rd(2), Wr(1)>>), Ops("RR", <<De(1)>>)}
Readers == {Ops("RR", <<Rd(1), Rd(2)>>), Ops("RR", <<Rd(2), Rd(1)>>), Ops("RC", <<Rd(1), Rd(2)>>)}
\* Three that all write, some two keys.
Rivals == {Ops("RR", <<Rd(1), Wr(1)>>), Ops("RR", <<Wr(1), Wr(2)>>), Ops("RR", <<Wr(2), Wr(1)>>),
           Ops("RR", <<Rd(1), Wr(1), Wr(2)>>)}
Once == {Ops("SER", <<Rd(1), Wr(1)>>)}
Serials == {Ops("SER", <<Rd(1), Wr(2)>>), Ops("SER", <<Rd(2), Wr(1)>>), Ops("SER", <<Rd(1), Wr(1)>>),
            Ops("SER", <<Wr(1), Wr(2)>>), Ops("SER", <<Rd(1), Rd(2)>>),
            Ops("SER", <<Rd(1), Rd(2), Wr(1)>>), Ops("SER", <<De(1)>>)}
\* Each reads what the other writes; Tangled: and some write a common key too.
Crossed == {Ops("SER", <<Rd(1), Wr(2)>>), Ops("SER", <<Rd(2), Wr(1)>>)}
Tangled == Crossed \cup {Ops("SER", <<Rd(2), Wr(1), Wr(2)>>), Ops("SER", <<Rd(1), Wr(1), Wr(2)>>)}
\* A blind writer below Serializable, a Serializable writer, a Serializable reader.
Blind == {Ops("RC", <<Wr(1)>>)}
BlindSer == {Ops("SER", <<Wr(1)>>)}
Skew == {Ops("SER", <<Rd(1), Wr(2)>>)}
SkewBack == {Ops("SER", <<Rd(2), Wr(1)>>)}
SerReader == {Ops("SER", <<Rd(1), Rd(2)>>)}
Mixed == {Ops("RC", <<Wr(1)>>), Ops("RR", <<Wr(2), Wr(1)>>), Ops("RR", <<Rd(2), Wr(1)>>),
          Ops("SER", <<Rd(1), Wr(2)>>), Ops("SER", <<Rd(1), Wr(1)>>)}
Anything == {AnyOps(l, 2) : l \in Levels}
Anything3 == {AnyOps(l, 3) : l \in Levels}
\* Versions of one key for the collector, and readers of them.
Versioners == {Ops("RR", <<Wr(1)>>), Ops("RR", <<De(1)>>)}
OldReaders == {Ops("RR", <<Rd(1)>>), Ops("RC", <<Rd(1)>>), Ops("RR", <<Rd(1), Rd(1)>>)}
OldReader == {Ops("RR", <<Rd(1)>>)}
TwiceReader == {Ops("RR", <<Rd(1), Rd(1)>>)}
BothReader == {Ops("RR", <<Rd(1), Rd(2)>>)}
FreshReader == {Ops("RC", <<Rd(1)>>)}
OneWriter == {Ops("RR", <<Wr(1)>>)}
Singles == {Ops("RR", <<Wr(1)>>), Ops("RR", <<Wr(2)>>)}
Pairs == {Ops("RR", <<Wr(1), Wr(2)>>)}
Committers == {Ops("RR", <<Wr(1), Wr(2)>>), Ops("SER", <<Rd(1), Wr(1)>>), Ops("SER", <<Rd(1), Wr(2)>>)}
Dropped == {Drops("RR", <<Wr(1)>>)}
Droppers == {Drops("RR", <<Wr(1), Wr(2)>>), Ops("RR", <<Wr(1), Wr(2)>>), Ops("SER", <<Rd(1), Wr(1)>>)}
\* Everything a transaction can wait for or fail at, for the liveness property.
Lively == Committers \cup {Drops("RR", <<Wr(1), Wr(2)>>), Ops("RR", <<Wr(2), Wr(1)>>),
                          Ops("SER", <<Rd(2), Wr(1)>>), Ops("RC", <<Rd(1), Rd(2)>>)}
\* External apply: writers registered before they commit, and readers that ask for a horizon.
Applied == {Ops("RR", <<Reg, Wr(1)>>), Ops("RR", <<Wr(1), Reg>>), Drops("RR", <<Reg, Wr(1)>>)}
Horizons == {Ops("RR", <<Hz>>), Ops("RC", <<Hz>>)}
Horizoned == {Ops("RR", <<Hz>>)}
AppliedOnce == {Ops("RR", <<Reg, Wr(1)>>)}
AppliedTwo == Applied \cup {Ops("SER", <<Reg, Rd(1), Wr(2), Wr(1)>>), Ops("RR", <<Reg, Wr(1), Wr(2)>>)}
AppliedSer == {Ops("SER", <<Reg, Rd(1), Wr(2)>>), Ops("SER", <<Reg, Rd(2), Wr(1)>>)}
RegisteredReader == {Ops("RR", <<Reg, Rd(1)>>)}

\* Where a call can panic: the oracle's or the storage's.
ForwardCall == {"pw_lock", "pw_check", "pw_data", "ss_val", "sv_lock", "sv_rec", "nx_lock", "nx_wait",
                "nx_rec", "cm_ts", "cp_get", "cp_put", "cp_del", "cs_put", "cs_get", "cs_del", "cm_inflight"}
AnyCall == {"bg_reg1", "bg_ts", "bg_reg2", "rd_ts", "rd_lock", "rd_rec", "rd_data", "pw_rel",
            "rb_inflight", "rb_get", "rb_dlock", "rb_ddata", "rb_rec"} \cup ForwardCall

\* ---------------------------------------------------------------------------
\* The environment of a transaction
\* ---------------------------------------------------------------------------

Group(t) == IF t \in A THEN ProgA ELSE IF t \in B THEN ProgB ELSE ProgC
Begin(t) ==
    /\ \E p \in Group(t) : OpBegin(t, p.lvl) /\ prog' = [prog EXCEPT ![t] = p]
    /\ UNCHANGED <<ip, mcV>>
Do(t, o) ==
    CASE o[1] = "r"   -> OpRead(t, o[2])
      [] o[1] = "w"   -> OpWrite(t, o[2], "put")
      [] o[1] = "d"   -> OpWrite(t, o[2], "del")
      [] o[1] = "reg" -> OpRegister(t)
      [] o[1] = "hz"  -> OpHorizon(t)
Op(t) ==
    /\ pc[t] = "run"
    /\ LET p == prog[t]
           next == ip' = [ip EXCEPT ![t] = @ + 1]
       IN IF p.end = "any"
          THEN \/ OpCommit(t) /\ UNCHANGED ip
               \/ OpDrop(t) /\ UNCHANGED ip
               \/ /\ ip[t] <= p.any
                  /\ \E o \in {"r", "w", "d"} \X Keys : Do(t, o)
                  /\ next
          ELSE IF ip[t] <= Len(p.ops) THEN Do(t, p.ops[ip[t]]) /\ next
          ELSE (IF p.end = "commit" THEN OpCommit(t) ELSE OpDrop(t)) /\ UNCHANGED ip
    /\ UNCHANGED <<prog, mcV>>
\* A backoff can run out at any look. A configuration that asks who waits for whom has none
\* (GivesUp <- Never).
GivesUp == TRUE
\* What a program was is forgotten when it ends.
Walk(t) ==
    /\ TxnStep(t) \/ (GivesUp /\ (RdGiveUp(t) \/ LockGiveUp(t))) \/ EnvStep(t)
    /\ prog' = IF pc'[t] = "done" THEN [prog EXCEPT ![t] = NoProg] ELSE prog
    /\ ip' = IF pc'[t] = "done" THEN [ip EXCEPT ![t] = 1] ELSE ip
    /\ UNCHANGED mcV
Panic(t) ==
    /\ panics > 0 /\ pc[t] \in PanicAt
    /\ Unwind(t)
    /\ panics' = panics - 1
    /\ UNCHANGED <<prog, ip, rounds>>
Step(t) == Op(t) \/ Walk(t) \/ Panic(t)

Collect ==
    \/ rounds > 0 /\ GcLoad /\ rounds' = rounds - 1 /\ UNCHANGED <<prog, ip, panics>>
    \/ GcStep /\ UNCHANGED <<prog, ip, mcV>>
Resolve ==
    /\ \/ \E k \in Keys :
             /\ Resolver = "any" \/ (Resolver = "dead" /\ locks[k].t \in {t \in Txns : pc[t] = "dead"})
             /\ RsSee(k)
       \/ RsStep
    /\ UNCHANGED <<prog, ip, mcV>>

\* ---------------------------------------------------------------------------
\* A step nobody else can tell from the one before it is taken at once: it touches only the
\* transaction's own state, or shared state nothing reads or writes in that configuration.
\* A block of such steps holds at most one that is not (begin's draw, when nothing collects),
\* so no order of the others is lost. MC_steps.cfg has it off.
\*   without a collector: the active registry and `issued` have no reader, and data is loaded
\*     only once a record names it, by which time it stays;
\*   without a user of the in-flight registry: its removals;
\*   without a resolver: whether a lock is a transaction's own is settled by itself (LockHeld);
\*   the mutex's release: a waiter does nothing but wait.
\* ---------------------------------------------------------------------------

InflightUsed == \E t \in Txns : \E p \in Group(t) : \E i \in 1..Len(p.ops) : p.ops[i][1] \in {"reg", "hz"}
Quiet ==
    {"run", "cm_sunlock"}
    \cup (IF Rounds = 0 /\ Resolver = "none"
          THEN BeginPcs \cup {"rd_max", "rd_data", "pw_data", "cm_max", "cm_unreg", "rb_ddata"} ELSE {})
    \cup (IF InflightUsed THEN {} ELSE {"cm_inflight", "rb_inflight"})
    \cup (IF Resolver = "none" THEN {"cp_get", "cs_get", "rb_get"} ELSE {})
Going == IF Reduce THEN {t \in Txns : pc[t] \in Quiet} ELSE {}

MCInit ==
    /\ Init
    /\ prog = [t \in Txns |-> NoProg]
    /\ ip = [t \in Txns |-> 1]
    /\ rounds = Rounds /\ panics = Panics
\* The end: all have ended. A state no step leaves is a deadlock, which TLC reports.
Finish == (\A t \in Txns : Ended(t)) /\ UNCHANGED mcVars
MCNext ==
    IF Going /= {} THEN \E t \in Going : Step(t)
    ELSE (\E t \in Txns : Begin(t) \/ Step(t)) \/ Collect \/ Resolve \/ Finish
MCSpec == MCInit /\ [][MCNext]_mcVars

\* For a hunt only (CONSTRAINT): a transaction of A has ended before a second one begins, so that
\* there is a version to start from.
OneFirst == (\E t \in A : Ended(t)) \/ Cardinality({t \in Txns : pc[t] /= "off"}) <= 1
\* For a hunt only: the collection begins once the transactions of C have ended.
LateCollection == gc.pc = "idle" \/ \A t \in C : Ended(t)

\* ---------------------------------------------------------------------------
\* Liveness: a transaction that began ends, when each is given its turns.
\* ---------------------------------------------------------------------------

LiveSpec == MCSpec /\ \A t \in Txns : WF_mcVars(Step(t))
Ends == \A t \in Txns : (pc[t] /= "off") ~> Ended(t)
\* The premise can come true: refuted when some transaction begins and ends.
NeverEnds == \A t \in Txns : ~Ended(t)
====
