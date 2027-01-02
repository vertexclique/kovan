---- MODULE Trace ----
(***************************************************************************)
(* Trace validation of base.tla against the instrumented code (../harness): *)
(* is a recorded run of kovan-mvcc a behaviour of the model? How a run is   *)
(* searched is in timebox.tla. The last event compares the whole state.     *)
(***************************************************************************)
EXTENDS base, timebox
LOCAL INSTANCE IOUtils

\* Transactions and keys are numbered from 1, keys in the order of their bytes.
TraceTxns == 1..Trc.txns
TraceKeys == 1..Trc.keys
TraceExternal == Trc.external
TraceMaxAge == Trc.max_age      \* -1: gc_watermark, else min_active_ts_bounded with this age
traceVars == <<vars, cur>>

Set(s) == {s[i] : i \in DOMAIN s}
Holder(k) == IF locks[k] = NoLock THEN 0 ELSE locks[k].t
\* What a lookup of the lock map answered: the holder (0: none) and its start_ts.
SeesLock(e) == e.holder = Holder(e.k) /\ e.lstart = locks[e.k].start
Sees(e, r) == e.rts = r.ts /\ e.rkind = r.kind
Stored(k) == {<<r.ts, r.start, r.kind>> : r \in recs[k]}

\* What a read answered: the value names the transaction that wrote it by its start_ts (0: none).
Got(t, e) ==
    /\ pc[t] = "run" /\ e.err = tx[t].err
    /\ e.err = "" => \E r \in reads[t] : r.k = e.k /\ r.val = e.val

\* The state after the run, as the main thread read it once every other thread had ended, and
\* with it every transaction.
Final(e) ==
    /\ \A t \in Txns : Ended(t)
    /\ \A k \in Keys :
          /\ e.locks[k] = Holder(k)
          /\ Set(e.recs[k]) = Stored(k)
          /\ Set(e.data[k]) = data[k]
    /\ \A t \in Txns : e.active[t] = active[t] /\ e.inflight[t] = inflight[t]
    /\ e.watermark = Min({issued} \cup ({active[t] : t \in Txns} \ {NONE}))
    /\ e.ts = oracle + 1 /\ e.free = (ssi = NULL) /\ UNCHANGED vars

\* The step of the model an event records, and what the code was answered in it. The checks
\* read the state before the step. One call site is one event name, except the two halves of
\* take_timestamp (12-16), which three callers share.
Match(p) ==
    LET e == Ev(p)
        t == e.x
    IN
    CASE e.event = "OpBegin"  -> OpBegin(t, e.lvl) /\ e.bound = issued
      [] e.event = "BgReg1"   -> BgReg1(t)
      [] e.event = "Ts"       -> (BgTs(t) \/ RdTs(t) \/ CmTs(t) \/ SrTs(t)) /\ e.ts = oracle + 1
      [] e.event = "Max"      -> (BgMax(t) \/ RdMax(t) \/ CmMax(t)) /\ e.prev = issued
      [] e.event = "BgReg2"   -> BgReg2(t) /\ e.start_ts = tx[t].start
      [] e.event = "OpWrite"  -> OpWrite(t, e.k, e.kind)
      [] e.event = "OpRead"   -> OpRead(t, e.k) /\ e.buffered = (tx[t].buf[e.k] /= "no")
      [] e.event = "RdLock"   -> /\ e.k = tx[t].k /\ SeesLock(e)
                                 /\ CASE e.then = "go"   -> RdLock(t)
                                      [] e.then = "wait" -> RdWait(t)
                                      [] e.then = "stop" -> RdGiveUp(t)
      [] e.event = "RdRec"    -> RdRec(t) /\ e.k = tx[t].k /\ Sees(e, LatestCommit(e.k, tx[t].tmp))
      [] e.event = "RdData"   -> RdData(t) /\ e.k = tx[t].k /\ e.found = (tx[t].rec.start \in data[e.k])
      [] e.event = "Got"      -> Got(t, e) /\ UNCHANGED vars
      \* commit
      [] e.event = "OpCommit" -> OpCommit(t)
      [] e.event = "PwLock"   -> PwLock(t) /\ e.k = Min(tx[t].todo) /\ e.holder = Holder(e.k)
      [] e.event = "PwCheck"  -> PwCheck(t) /\ e.k = Min(tx[t].todo) /\ Sees(e, LatestRecord(e.k))
      [] e.event = "PwRel"    -> PwRel(t) /\ e.k = Min(tx[t].todo)
      [] e.event = "PwData"   -> PwData(t) /\ e.k = Min(tx[t].todo)
      [] e.event = "SsLock"   -> SsLock(t)
      [] e.event = "SsVal"    -> SsVal(t, e.k) /\ Sees(e, LatestCommit(e.k, oracle))
      [] e.event = "CpGet"    -> CpGet(t) /\ e.k = tx[t].prim /\ SeesLock(e)
      [] e.event = "CpPut"    -> CpPut(t) /\ e.k = tx[t].prim /\ e.ts = tx[t].commit /\ e.kind = tx[t].buf[e.k]
      [] e.event = "CpDel"    -> CpDel(t) /\ e.k = tx[t].prim
      [] e.event = "CsPut"    -> CsPut(t, e.k) /\ e.ts = tx[t].commit /\ e.kind = tx[t].buf[e.k]
      [] e.event = "CsGet"    -> CsGet(t) /\ e.k = tx[t].k /\ SeesLock(e)
      [] e.event = "CsDel"    -> CsDel(t) /\ e.k = tx[t].k
      [] e.event = "CmInflight" -> CmInflight(t)
      [] e.event = "CmSunlock"  -> CmSunlock(t)
      [] e.event = "CmUnreg"    -> CmUnreg(t)
      \* What the call answered: the error's name, or the commit_ts (start_ts of an empty one).
      [] e.event = "Answer" ->
            /\ pc[t] \in {"done", "ap_apply"}
            /\ e.err = tx[t].err
            /\ e.err = "" => e.ts = IF tx[t].pt THEN tx[t].commit ELSE tx[t].start
            /\ UNCHANGED vars
      \* rollback
      [] e.event = "OpDrop"     -> OpDrop(t)
      [] e.event = "RbInflight" -> RbInflight(t)
      [] e.event = "RbGet"      -> RbGet(t, e.k) /\ SeesLock(e)
      [] e.event = "RbDLock"    -> RbDLock(t) /\ e.k = tx[t].k
      [] e.event = "RbDData"    -> RbDData(t) /\ e.k = tx[t].k
      [] e.event = "RbRec"      -> RbRec(t) /\ e.k = tx[t].k
      [] e.event = "Unwind"     -> Unwind(t)
      \* the in-flight registry
      [] e.event = "OpRegister" -> OpRegister(t)
      [] e.event = "ErEpoch"    -> ErEpoch(t) /\ e.epoch = epoch
      [] e.event = "ApApply"    -> ApApply(t)
      [] e.event = "ApMark"     -> ApMark(t)
      [] e.event = "OpHorizon"  -> OpHorizon(t)
      [] e.event = "SrE1"       -> SrE1(t) /\ e.epoch = epoch
      [] e.event = "SrWalk"     -> SrWalk(t, e.u) /\ e.at = inflight[e.u]
      [] e.event = "SrE2"       -> SrE2(t) /\ e.epoch = epoch
      [] e.event = "Horizon"    -> pc[t] = "run" /\ e.hz = tx[t].hz /\ UNCHANGED vars
      \* the collector
      [] e.event = "GcLoad"     -> GcLoad /\ e.bound = (IF MaxAge = NONE THEN issued ELSE oracle + 1)
      [] e.event = "GcWalk"     -> GcWalk(e.u) /\ e.at = active[e.u]
      [] e.event = "GcMark"     -> GcMark /\ e.w = Watermark(gc)
      [] e.event = "GcWrites"   -> /\ GcWrites(e.k)
                                   /\ e.removed = Cardinality(recs[e.k]) - Cardinality(recs'[e.k])
      [] e.event = "GcDataKeep" -> GcDataKeep(e.k) /\ e.keep = LatestCommit(e.k, gc.w).start
      [] e.event = "GcDataCut"  -> /\ GcDataCut /\ e.k = gc.k
                                   /\ e.removed = Cardinality(data[e.k]) - Cardinality(data'[e.k])
      [] e.event = "Final"      -> Final(e)
      [] OTHER -> FALSE

\* A walk of a registry answers only the entries it met. The model's walk also passes those that
\* are not there: at the first instant such an entry is absent, which loses no behaviour, since
\* it changes nothing but that the walk has passed it. An entry that stays for the whole walk
\* and was not met stops the trace (the map's contract).
\* The event that starts a pass names what the pass met.
Unmet(p, seen) ==
    LET i == CHOOSE i \in 1..(cur[p] - 1) :
                /\ Log[p][i].event \in {"SrE1", "GcLoad"}
                /\ \A j \in (i + 1)..(cur[p] - 1) : Log[p][j].event \notin {"SrE1", "GcLoad"}
    IN Txns \ (seen \cup Set(Log[p][i].met))
\* The thread whose event is next in the walk that t (or the collector) is on.
Walker(t) == CHOOSE p \in TraceThreads : Pending(p) /\ Ev(p).event \in {"SrWalk", "SrE2"} /\ Ev(p).x = t
Collector == CHOOSE p \in TraceThreads : Pending(p) /\ Ev(p).event \in {"GcWalk", "GcMark"}
Passed(t) == {u \in Unmet(Walker(t), sr[t].seen) : inflight[u] = NONE}
GcPassed == {u \in Unmet(Collector, gc.seen) : active[u] = NONE}
Walking == {t \in Txns : pc[t] = "sr_walk"}

TraceInit == Init /\ CurInit

TraceNext ==
    IF \E t \in Walking : Passed(t) /= {}
    THEN /\ LET t == CHOOSE t \in Walking : Passed(t) /= {} IN SrWalk(t, CHOOSE u \in Passed(t) : TRUE)
         /\ UNCHANGED cur
    ELSE IF gc.pc = "walk" /\ GcPassed /= {}
    THEN GcWalk(CHOOSE u \in GcPassed : TRUE) /\ UNCHANGED cur
    ELSE \E p \in TraceThreads : Viable(p) /\ Match(p) /\ Advance(p)

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

\* What a run is asked for depends on it: SerialAtCommit only when every transaction is
\* Serializable (D-3), the snapshots and the watermark only when the collector leaves no
\* transaction out for its age (D-8).
SerialRun == (\A t \in InHistory : tx[t].lvl = "SER") => SerialAtCommit
SnapshotRun == MaxAge = NONE => SnapshotRead
WatermarkRun == MaxAge = NONE => WatermarkSound

\* With FINDING set (findings.sh): the property that finding breaks, which the recorded run of
\* its scenario has to violate.
FindingHolds ==
    "FINDING" \in DOMAIN IOEnv =>
        CASE IOEnv.FINDING = "D-1" -> NoOrphanLock
          [] IOEnv.FINDING = "D-2" -> AllEnded => \A t \in Txns : tx[t].start = 0 => active[t] = NONE
          [] IOEnv.FINDING = "D-3" -> SerialOrder
          [] IOEnv.FINDING = "D-4" -> HorizonKept
          [] IOEnv.FINDING = "D-5" -> NoOrphanInflight
          [] IOEnv.FINDING = "D-8" -> SnapshotRead
====
