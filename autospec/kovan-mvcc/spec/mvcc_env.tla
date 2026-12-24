---- MODULE mvcc_env ----
(***************************************************************************)
(* What runs beside the transactions: a collector (gc_watermark, gc_writes, *)
(* gc_data), the in-flight registry with safe_read_ts and an embedder that  *)
(* applies commits in a store of its own, and a resolver of other           *)
(* transactions' locks. Line references without a file are to               *)
(* percolator.rs.                                                           *)
(***************************************************************************)
EXTENDS mvcc_txn

\* ---------------------------------------------------------------------------
\* The collector. gc_watermark, 393-398: `issued` first, then the walk of the registry. A
\* walk visits the entries in any order, each at an instant of its own: it meets every entry
\* present for its whole length, and one that came or went meanwhile maybe (the map's
\* contract, kovan-map/src/hopscotch/iter.rs:20-36).
\* ---------------------------------------------------------------------------

GcIdleVars == <<issued, storV, regV, ssi, rs, applied, txV>>

\* With MaxAge: the caller takes a timestamp of its own, and min_active_ts_bounded (64-77)
\* leaves out what started more than MaxAge before it.
GcLoad ==
    /\ gc.pc = "idle"
    /\ IF MaxAge = NONE
       THEN gc' = [NewGc EXCEPT !.pc = "walk", !.top = gc.top,
                                !.bound = IF S("bound_after_walk") THEN NONE ELSE issued]
            /\ UNCHANGED oraV
       ELSE gc' = [NewGc EXCEPT !.pc = "walk", !.top = gc.top, !.bound = oracle + 1]
            /\ oracle' = oracle + 1 /\ UNCHANGED badTs
    /\ UNCHANGED GcIdleVars
Watermark(g) ==
    LET b == IF g.bound = NONE THEN issued ELSE g.bound IN
    IF g.min = NONE THEN b ELSE Min({g.min, b})
\* 51-59 (or 66-76): one entry.
GcWalk(u) ==
    /\ gc.pc = "walk" /\ u \in Txns \ gc.seen
    /\ LET a == active[u]
           skip == a = NONE \/ (MaxAge /= NONE /\ a < gc.bound - MaxAge)
       IN gc' = [gc EXCEPT !.seen = @ \cup {u}, !.min = IF skip THEN @ ELSE Least(@, a),
                           !.pc = IF gc.seen \cup {u} = Txns THEN "mark" ELSE "walk"]
    /\ UNCHANGED <<oraV, GcIdleVars>>
\* 397: the watermark is known; what follows is one call a key and a column, for the keys the
\* caller chooses: all, unless a configuration says otherwise.
GcKeys == Keys
GcMark ==
    /\ gc.pc = "mark"
    /\ LET w == Watermark(gc) IN
       gc' = [NewGc EXCEPT !.pc = "run", !.w = w, !.top = Max({gc.top, w}),
                           !.todo = {"w", "d"} \X GcKeys]
    /\ UNCHANGED <<oraV, GcIdleVars>>

\* gc_writes, storage.rs:215-227, under the key's mutex: the latest commit at or below the
\* watermark stays, with every record above it. Seeded: the latest record of any kind.
GcWrites(k) ==
    /\ gc.pc = "run" /\ <<"w", k>> \in gc.todo
    /\ LET keep == IF S("gc_keeps_latest_record")
                   THEN Latest({r \in recs[k] : r.ts <= gc.w}) ELSE LatestCommit(k, gc.w)
           out == {r \in recs[k] : r.ts < keep.ts}
       IN /\ recs' = [recs EXCEPT ![k] = @ \ out]
          /\ gone' = [gone EXCEPT ![k] = @ \cup {r \in out : IsCommit(r)}]
    /\ gc' = [gc EXCEPT !.todo = @ \ {<<"w", k>>},
                        !.pc = IF gc.todo = {<<"w", k>>} THEN "idle" ELSE "run"]
    /\ UNCHANGED <<oraV, issued, locks, data, held, regV, ssi, rs, applied, txV>>
\* gc_data, storage.rs:229-240: the version to keep, read under the records' mutex.
GcDataKeep(k) ==
    /\ gc.pc = "run" /\ <<"d", k>> \in gc.todo
    /\ LET keep == IF S("gc_keeps_latest_data")
                   THEN Max({0} \cup {s \in data[k] : s <= gc.w}) ELSE LatestCommit(k, gc.w).start
       IN gc' = [gc EXCEPT !.pc = "data", !.k = k, !.keep = keep]
    /\ UNCHANGED <<oraV, GcIdleVars>>
\* storage.rs:241-244: the older data goes, under the data's mutex.
GcDataCut ==
    /\ gc.pc = "data"
    /\ data' = [data EXCEPT ![gc.k] = {s \in @ : s >= gc.keep}]
    /\ gc' = [gc EXCEPT !.todo = @ \ {<<"d", gc.k>>}, !.k = 0, !.keep = 0,
                        !.pc = IF gc.todo = {<<"d", gc.k>>} THEN "idle" ELSE "run"]
    /\ UNCHANGED <<oraV, issued, locks, recs, held, gone, regV, ssi, rs, applied, txV>>

GcStep ==
    \/ \E u \in Txns : GcWalk(u)
    \/ GcMark
    \/ \E k \in Keys : GcWrites(k) \/ GcDataKeep(k)
    \/ GcDataCut

\* ---------------------------------------------------------------------------
\* The in-flight registry, 113-194. The embedder registers a writer at its first write
\* intent, before it commits (98-103).
\* ---------------------------------------------------------------------------

EnvIdleVars == <<oraV, issued, storV, active, ssi, gc, rs, reads>>

\* register, 139-140: the first start_ts stays.
OpRegister(t) ==
    /\ pc[t] = "run"
    /\ inflight' = [inflight EXCEPT ![t] = IF @ = NONE THEN tx[t].start ELSE @]
    /\ Goto(t, "er_epoch")
    /\ UNCHANGED <<EnvIdleVars, epoch, applied, tx, sr>>
\* 144
ErEpoch(t) ==
    /\ pc[t] = "er_epoch"
    /\ epoch' = epoch + 1
    /\ Goto(t, "run")
    /\ UNCHANGED <<EnvIdleVars, inflight, applied, tx, sr>>
\* External apply: after commit answered Ok the effects are applied, then marked (327-329).
ApApply(t) ==
    /\ pc[t] = "ap_apply"
    /\ applied' = applied \cup {t}
    /\ Goto(t, "ap_mark")
    /\ UNCHANGED <<EnvIdleVars, inflight, epoch, tx, sr>>
ApMark(t) ==
    /\ pc[t] = "ap_mark"
    /\ inflight' = [inflight EXCEPT ![t] = NONE]
    /\ active' = [active EXCEPT ![t] = NONE]
    /\ Goto(t, "done")
    /\ UNCHANGED <<oraV, issued, storV, epoch, ssi, gc, rs, reads, applied, tx, sr>>

\* safe_read_ts, 347-382, called with a fresh timestamp of the oracle (ReadCommitted) or with
\* the transaction's start_ts.
OpHorizon(t) ==
    /\ pc[t] = "run" /\ tx[t].hz = NONE
    /\ sr' = [sr EXCEPT ![t] = [NewSr EXCEPT !.now = tx[t].start]]
    /\ Goto(t, IF tx[t].lvl = "RC" THEN "sr_ts" ELSE "sr_e1")
    /\ UNCHANGED <<EnvIdleVars, inflight, epoch, applied, tx>>
SrTs(t) ==
    /\ pc[t] = "sr_ts"
    /\ Draw(t)
    /\ sr' = [sr EXCEPT ![t].now = Drawn(t)]
    /\ Goto(t, "sr_e1")
    /\ UNCHANGED <<issued, storV, active, ssi, gc, rs, reads, inflight, epoch, applied, tx>>
\* min_ts, 164
SrE1(t) ==
    /\ pc[t] = "sr_e1"
    /\ sr' = [sr EXCEPT ![t].e = epoch, ![t].seen = {}, ![t].min = NONE]
    /\ Goto(t, "sr_walk")
    /\ UNCHANGED <<EnvIdleVars, inflight, epoch, applied, tx>>
\* 165-172: one entry.
SrWalk(t, u) ==
    /\ pc[t] = "sr_walk" /\ u \in Txns \ sr[t].seen
    /\ sr' = [sr EXCEPT ![t].seen = @ \cup {u}, ![t].min = Least(@, inflight[u])]
    /\ Goto(t, IF sr[t].seen \cup {u} = Txns THEN "sr_e2" ELSE "sr_walk")
    /\ UNCHANGED <<EnvIdleVars, inflight, epoch, applied, tx>>
\* 361-379 with min_ts's answer m: the horizon, or another look.
Horizon(t, m) ==
    LET q == sr[t] IN
    IF m = NONE \/ m > q.now \/ (q.att >= SpinCap /\ S("cap_answers_now"))
    THEN /\ tx' = [tx EXCEPT ![t].hz = q.now]
         /\ sr' = [sr EXCEPT ![t] = NewSr] /\ Goto(t, "run")
    ELSE IF q.att >= SpinCap
    THEN /\ tx' = [tx EXCEPT ![t].hz = Min({q.now, Max({m - 1, 0})})]
         /\ sr' = [sr EXCEPT ![t] = NewSr] /\ Goto(t, "run")
    ELSE /\ sr' = [sr EXCEPT ![t] = [NewSr EXCEPT !.now = q.now, !.att = q.att + 1]]
         /\ Goto(t, "sr_e1") /\ UNCHANGED tx
\* 173-183
SrE2(t) ==
    /\ pc[t] = "sr_e2"
    /\ LET q == sr[t]
           both == Least(q.cons, q.min)
       IN IF epoch = q.e \/ S("no_epoch") THEN Horizon(t, q.min)
          ELSE IF q.try + 1 >= ScanRetries THEN Horizon(t, both)
          ELSE /\ sr' = [sr EXCEPT ![t] = [q EXCEPT !.try = @ + 1, !.cons = both, !.seen = {},
                                                    !.min = NONE]]
               /\ Goto(t, "sr_e1") /\ UNCHANGED tx
    /\ UNCHANGED <<EnvIdleVars, inflight, epoch, applied>>

EnvStep(t) ==
    \/ ErEpoch(t) \/ ApApply(t) \/ ApMark(t)
    \/ SrTs(t) \/ SrE1(t) \/ (\E u \in Txns : SrWalk(t, u)) \/ SrE2(t)

\* ---------------------------------------------------------------------------
\* A resolver of locks in the manner of Percolator, over the public Storage trait: not in the
\* crate, which has none. The lock names its transaction, start_ts and primary key
\* (lock_table.rs:3-17). The primary's record decides: with one the transaction goes forward,
\* without one it is rolled back, primary first. Percolator can go by the primary's lock alone,
\* since it writes the record and removes that lock in one step; here they are two calls (839,
\* 842), and a holder can stop between them (Seeded "resolver_by_lock").
\* ---------------------------------------------------------------------------

RsIdleVars == <<oraV, issued, held, gone, regV, ssi, gc, applied, txV>>
Start(u) == tx[u].start

RsSee(k) ==
    /\ rs.pc = "idle" /\ locks[k] /= NoLock
    /\ rs' = [NewRs EXCEPT !.pc = "prim", !.k = k, !.u = locks[k].t]
    /\ UNCHANGED <<RsIdleVars, locks, recs, data>>
\* The primary's lock.
RsPrim ==
    /\ rs.pc = "prim"
    /\ LET there == locks[tx[rs.u].prim].t = rs.u IN
       rs' = [rs EXCEPT !.pc = IF S("resolver_never_looks") \/ (there /\ S("resolver_by_lock"))
                               THEN (IF there THEN "pdel" ELSE "bdel")
                               ELSE (IF there THEN "look_locked" ELSE "look")]
    /\ UNCHANGED <<RsIdleVars, locks, recs, data>>
\* The primary's record of that transaction.
RsLook ==
    /\ rs.pc \in {"look", "look_locked"}
    /\ LET c == Latest({r \in recs[tx[rs.u].prim] : IsCommit(r) /\ r.start = Start(rs.u)}) IN
       rs' = [rs EXCEPT !.pc = IF c /= NoRec THEN "fput" ELSE IF rs.pc = "look" THEN "bdel" ELSE "pdel",
                        !.ts = c.ts]
    /\ UNCHANGED <<RsIdleVars, locks, recs, data>>
\* Back, the primary: lock, data, Rollback record.
RsPDel ==
    /\ rs.pc = "pdel"
    /\ locks' = [locks EXCEPT ![tx[rs.u].prim] = NoLock]
    /\ rs' = [rs EXCEPT !.pc = "pdata"]
    /\ UNCHANGED <<RsIdleVars, recs, data>>
RsPData ==
    /\ rs.pc = "pdata"
    /\ data' = IF S("resolver_keeps_data") THEN data ELSE [data EXCEPT ![tx[rs.u].prim] = @ \ {Start(rs.u)}]
    /\ rs' = [rs EXCEPT !.pc = "prec"]
    /\ UNCHANGED <<RsIdleVars, locks, recs>>
RsPRec ==
    /\ rs.pc = "prec"
    /\ recs' = WithRecord(tx[rs.u].prim, Rollback(Start(rs.u)))
    /\ rs' = IF rs.k = tx[rs.u].prim THEN NewRs ELSE [rs EXCEPT !.pc = "bdel"]
    /\ UNCHANGED <<RsIdleVars, locks, data>>
\* Forward: the record at the primary's commit_ts, then the lock.
RsFPut ==
    /\ rs.pc = "fput"
    /\ recs' = WithRecord(rs.k, Commit(rs.ts, Start(rs.u), tx[rs.u].buf[rs.k]))
    /\ rs' = [rs EXCEPT !.pc = "fdel"]
    /\ UNCHANGED <<RsIdleVars, locks, data>>
RsFDel ==
    /\ rs.pc = "fdel"
    /\ locks' = [locks EXCEPT ![rs.k] = NoLock]
    /\ rs' = NewRs
    /\ UNCHANGED <<RsIdleVars, recs, data>>
\* Back, a secondary.
RsBDel ==
    /\ rs.pc = "bdel"
    /\ locks' = [locks EXCEPT ![rs.k] = NoLock]
    /\ rs' = [rs EXCEPT !.pc = "bdata"]
    /\ UNCHANGED <<RsIdleVars, recs, data>>
RsBData ==
    /\ rs.pc = "bdata"
    /\ data' = IF S("resolver_keeps_data") THEN data ELSE [data EXCEPT ![rs.k] = @ \ {Start(rs.u)}]
    /\ rs' = [rs EXCEPT !.pc = "brec"]
    /\ UNCHANGED <<RsIdleVars, locks, recs>>
RsBRec ==
    /\ rs.pc = "brec"
    /\ recs' = WithRecord(rs.k, Rollback(Start(rs.u)))
    /\ rs' = NewRs
    /\ UNCHANGED <<RsIdleVars, locks, data>>

RsStep == RsPrim \/ RsPDel \/ RsPData \/ RsPRec \/ RsLook \/ RsFPut \/ RsFDel \/ RsBDel
          \/ RsBData \/ RsBRec
====
