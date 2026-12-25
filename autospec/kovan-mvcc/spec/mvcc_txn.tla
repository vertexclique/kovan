---- MODULE mvcc_txn ----
(***************************************************************************)
(* A transaction: begin, reads, buffered writes, commit (prewrite,          *)
(* validation, primary, secondaries), rollback, drop, and unwinding.        *)
(* One action per call of the oracle, the storage or a registry.            *)
(* Line references without a file are to percolator.rs.                     *)
(***************************************************************************)
EXTENDS mvcc_state

S(name) == name \in Seeded
F(name) == name \in Fixed

\* ---------------------------------------------------------------------------
\* Control flow. A stage is where the code's next block starts. Enter answers its program
\* counter and the keys its loop goes over, and passes over a loop with none.
\* ---------------------------------------------------------------------------

RECURSIVE Enter(_, _, _)
Enter(t, stage, r) ==
    LET wr == {k \in Keys : r.buf[k] /= "no"}
        pu == {k \in Keys : r.buf[k] = "put"}
        ser == r.lvl = "SER"
        at(l, ks) == <<l, [r EXCEPT !.todo = ks, !.k = 0]>>
        to(next) == Enter(t, next, r)
    IN CASE stage = "prewrite"  -> at(IF S("check_before_lock") THEN "pw_check" ELSE "pw_lock", wr)
         [] stage = "locked"    -> IF S("check_before_lock") THEN to("data") ELSE at("pw_check", wr)
         [] stage = "checked"   -> IF S("check_before_lock") THEN at("pw_lock", wr) ELSE to("data")
         [] stage = "data"      -> IF pu = {} THEN to("mutex") ELSE at("pw_data", pu)
         [] stage = "mutex"     -> IF ser /\ F("next") /\ S("next_looks_early") /\ r.rset /= {}
                                   THEN at("nx_lock", r.rset)
                                   ELSE IF ~ser \/ F("D-3") \/ F("next") THEN to("stamp")
                                   ELSE IF S("no_ssi_lock") THEN to("validate")
                                   ELSE at("ss_lock", {})
         [] stage = "validate"  -> IF r.rset = {} \/ S("validate_late") THEN to("stamp")
                                   ELSE at("ss_val", r.rset)
         [] stage = "stamp"     -> at("cm_ts", {})
         [] stage = "stamped"   -> IF ser /\ F("D-3") /\ r.rset /= {} THEN at("sv_lock", r.rset)
                                   ELSE IF ser /\ F("next") /\ r.rset /= {} /\ ~S("next_looks_early")
                                   THEN at(IF S("next_records_first") THEN "nx_first" ELSE "nx_lock", r.rset)
                                   ELSE IF S("secondaries_first") THEN to("seconds")
                                   ELSE to("primary")
         [] stage = "primary"   -> at("cp_get", {})
         [] stage = "decided"   -> IF S("secondaries_first") THEN to("inflight")
                                   ELSE IF S("validate_late") /\ ser /\ r.rset /= {}
                                   THEN at("ss_val", r.rset)
                                   ELSE to("seconds")
         [] stage = "seconds"   -> IF wr = {r.prim} THEN to("published")
                                   ELSE at("cs_put", wr \ {r.prim})
         [] stage = "published" -> IF S("secondaries_first") THEN to("primary") ELSE to("inflight")
         [] stage = "inflight"  -> at("cm_inflight", {})
         [] stage = "release"   -> IF r.acq = {} THEN to("rollback") ELSE at("pw_rel", r.acq)
         [] stage = "rollback"  -> at("rb_inflight", {})
         [] stage = "undo"      -> IF wr = {} THEN to("leave") ELSE at("rb_get", wr)
         [] stage = "leave"     -> at(IF ssi = t THEN "cm_sunlock" ELSE "cm_unreg", {})

Go(t, stage, r) ==
    LET e == Enter(t, stage, r) IN
    /\ pc' = [pc EXCEPT ![t] = e[1]]
    /\ tx' = [tx EXCEPT ![t] = e[2]]
\* A loop: on with what r.todo has left, else to the next stage.
Loop(t, here, next, r) ==
    IF r.todo = {} THEN Go(t, next, r)
    ELSE Goto(t, here) /\ tx' = [tx EXCEPT ![t] = [r EXCEPT !.k = 0]]

\* ---------------------------------------------------------------------------
\* Timestamps: take_timestamp, 12-16. The oracle's call and the raise of `issued` are two
\* steps. LocalTimestampOracle::get_timestamp is one fetch_add (timestamp_oracle.rs:41-44).
\* ---------------------------------------------------------------------------

DrawPcs == {"bg_ts", "rd_ts", "cm_ts"}
\* Seeded: the counter loaded and stored in two steps.
OrLoad(t) ==
    /\ S("oracle_load_store") /\ pc[t] \in DrawPcs /\ tx[t].old = NONE
    /\ tx' = [tx EXCEPT ![t].old = oracle]
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, pc, reads, sr>>
Drawn(t) == (IF S("oracle_load_store") THEN tx[t].old ELSE oracle) + 1
Draw(t) ==
    /\ S("oracle_load_store") => tx[t].old /= NONE
    /\ oracle' = Drawn(t)
    /\ badTs' = (badTs \/ Drawn(t) <= oracle)
Raise(ts) == issued' = Max({issued, ts})

\* ---------------------------------------------------------------------------
\* begin_with_isolation, 418-452
\* ---------------------------------------------------------------------------

\* 425: the bound is loaded.
OpBegin(t, lvl) ==
    /\ pc[t] = "off"
    /\ tx' = [tx EXCEPT ![t].lvl = lvl, ![t].tmp = issued]
    /\ Goto(t, IF S("begin_registers_late") THEN "bg_ts" ELSE "bg_reg1")
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>
\* 424, 34-36: registered under the bound.
BgReg1(t) ==
    /\ pc[t] = "bg_reg1"
    /\ active' = [active EXCEPT ![t] = tx[t].tmp]
    /\ Goto(t, "bg_ts")
    /\ UNCHANGED <<oraV, issued, storV, inflight, epoch, ssi, envV, tx, reads, sr>>
\* 426, 13
BgTs(t) ==
    /\ pc[t] = "bg_ts"
    /\ Draw(t)
    /\ tx' = [tx EXCEPT ![t].start = Drawn(t), ![t].tmp = 0, ![t].old = NONE]
    /\ Goto(t, "bg_max")
    /\ UNCHANGED <<issued, storV, regV, ssi, envV, reads, sr>>
\* 426, 14
BgMax(t) ==
    /\ pc[t] = "bg_max"
    /\ Raise(tx[t].start)
    /\ Goto(t, "bg_reg2")
    /\ UNCHANGED <<oraV, storV, regV, ssi, envV, tx, reads, sr>>
\* 427: registered under its start_ts.
BgReg2(t) ==
    /\ pc[t] = "bg_reg2"
    /\ active' = [active EXCEPT ![t] = tx[t].start]
    /\ Goto(t, "run")
    /\ UNCHANGED <<oraV, issued, storV, inflight, epoch, ssi, envV, tx, reads, sr>>

\* ---------------------------------------------------------------------------
\* write 633-642, delete 644-653: the transaction's own buffer. The first key is the primary.
\* ---------------------------------------------------------------------------

OpWrite(t, k, kind) ==
    /\ pc[t] = "run"
    /\ tx' = [tx EXCEPT ![t].buf[k] = kind, ![t].prim = IF @ = 0 THEN k ELSE @, ![t].err = ""]
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, pc, reads, sr>>

\* ---------------------------------------------------------------------------
\* read, 514-631. The branch at 551-557 (the lock is the reader's own) cannot be entered: a
\* transaction locks in commit, which consumes it (ReadHoldsNoLock).
\* ---------------------------------------------------------------------------

Track(r, k) == IF r.lvl = "SER" THEN [r EXCEPT !.rset = @ \cup {k}] ELSE r
\* A read's end: tracked for validation, its locals forgotten.
ReadEnds(t, err) ==
    /\ tx' = [tx EXCEPT ![t] = [Track(@, @.k) EXCEPT !.err = err, !.k = 0, !.tmp = 0, !.rec = NoRec]]
    /\ Goto(t, "run")
Answer(t, ver, val) ==
    reads' = [reads EXCEPT ![t] =
                @ \cup {[k |-> tx[t].k, ts |-> tx[t].tmp, ver |-> ver, val |-> val]}]

\* 515-542: the buffer first; then the read's timestamp, start_ts unless ReadCommitted.
OpRead(t, k) ==
    /\ pc[t] = "run"
    /\ IF tx[t].buf[k] /= "no"
       THEN /\ tx' = [tx EXCEPT ![t] = [Track(@, k) EXCEPT !.err = ""]]
            /\ UNCHANGED pc
       ELSE /\ tx' = [tx EXCEPT ![t].k = k, ![t].err = "",
                                ![t].tmp = IF tx[t].lvl = "RC" THEN 0 ELSE tx[t].start]
            /\ Goto(t, IF tx[t].lvl = "RC" THEN "rd_ts" ELSE "rd_lock")
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>
\* 540, 13
RdTs(t) ==
    /\ pc[t] = "rd_ts"
    /\ Draw(t)
    /\ tx' = [tx EXCEPT ![t].tmp = Drawn(t), ![t].old = NONE]
    /\ Goto(t, "rd_max")
    /\ UNCHANGED <<issued, storV, regV, ssi, envV, reads, sr>>
\* 540, 14
RdMax(t) ==
    /\ pc[t] = "rd_max"
    /\ Raise(tx[t].tmp)
    /\ Goto(t, "rd_lock")
    /\ UNCHANGED <<oraV, storV, regV, ssi, envV, tx, reads, sr>>

\* 547-549: a lock taken at or before the read's timestamp stands in the way.
Blocked(t) == locks[tx[t].k] /= NoLock /\ locks[tx[t].k].start <= tx[t].tmp
RdLock(t) ==
    /\ pc[t] = "rd_lock"
    /\ ~Blocked(t) \/ S("read_ignores_lock")
    /\ Goto(t, "rd_rec")
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, tx, reads, sr>>
\* 561-570: the backoff says look again. Nothing changes: only a trace has this as a step.
RdWait(t) == pc[t] = "rd_lock" /\ Blocked(t) /\ UNCHANGED vars
\* 571-585: the backoff says give up, at any look.
RdGiveUp(t) ==
    /\ pc[t] = "rd_lock" /\ Blocked(t)
    /\ ReadEnds(t, "LockConflict")
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>
\* Seeded: the value prewritten under the lock is the answer.
RdPrewritten(t) ==
    /\ S("read_prewritten") /\ pc[t] = "rd_lock" /\ Blocked(t)
    /\ Answer(t, 0, locks[tx[t].k].start)
    /\ ReadEnds(t, "")
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, sr>>

\* 590-617 and the miss, 619-629
RdRec(t) ==
    /\ pc[t] = "rd_rec"
    /\ LET r == LatestCommit(tx[t].k, tx[t].tmp) IN
       IF r.kind = "put"
       THEN /\ tx' = [tx EXCEPT ![t].rec = r]
            /\ Goto(t, "rd_data")
            /\ UNCHANGED reads
       ELSE Answer(t, r.ts, 0) /\ ReadEnds(t, "")
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, sr>>
\* 600-608: a record whose data is gone is a StorageError (val = NONE).
RdData(t) ==
    /\ pc[t] = "rd_data"
    /\ LET r == tx[t].rec there == r.start \in data[tx[t].k] IN
       /\ Answer(t, r.ts, IF there THEN r.start ELSE NONE)
       /\ ReadEnds(t, IF there THEN "" ELSE "StorageError")
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, sr>>

\* ---------------------------------------------------------------------------
\* commit 660-667, commit_registered 669-738
\* ---------------------------------------------------------------------------

\* 661: marked committed before anything is done; 670-672: nothing buffered, nothing to do.
OpCommit(t) ==
    /\ pc[t] = "run"
    /\ LET r == [tx[t] EXCEPT !.flag = ~F("D-1"), !.err = ""] IN
       IF Written(t) = {}
       THEN IF F("D-5") /\ ~External
            THEN Go(t, "inflight", r)
            ELSE Go(t, "leave", r)
       ELSE Go(t, "prewrite", r)
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>

LockOf(t, k) == [t |-> t, start |-> tx[t].start, kind |-> tx[t].buf[k]]
Younger(t, l) == l.start > tx[t].start

\* prewrite, pass 1, 771-780: put_lock (storage.rs:120-136) takes a free key or refuses.
PwLock(t) ==
    /\ pc[t] = "pw_lock"
    /\ LET k == Min(tx[t].todo) IN
       IF locks[k] /= NoLock
       THEN /\ F("age") => ~Younger(t, locks[k])
            /\ Go(t, "release", [tx[t] EXCEPT !.err = "LockConflict"]) /\ UNCHANGED <<locks, held>>
       ELSE IF S("lock_get_then_insert")
       THEN Goto(t, "pw_ins") /\ UNCHANGED <<locks, held, tx>>
       ELSE /\ locks' = [locks EXCEPT ![k] = LockOf(t, k)]
            /\ held' = [held EXCEPT ![t] = @ \cup {k}]
            /\ Loop(t, "pw_lock", "locked", [tx[t] EXCEPT !.todo = @ \ {k}, !.acq = @ \cup {k}])
    /\ UNCHANGED <<oraV, issued, recs, data, gone, regV, ssi, envV, reads, sr>>
\* Seeded: the lock was looked up free, and is written in a second step.
PwIns(t) ==
    /\ pc[t] = "pw_ins"
    /\ LET k == Min(tx[t].todo) IN
       /\ locks' = [locks EXCEPT ![k] = LockOf(t, k)]
       /\ held' = [held EXCEPT ![t] = @ \cup {k}]
       /\ Loop(t, "pw_lock", "locked", [tx[t] EXCEPT !.todo = @ \ {k}, !.acq = @ \cup {k}])
    /\ UNCHANGED <<oraV, issued, recs, data, gone, regV, ssi, envV, reads, sr>>

\* pass 2, 783-804: the latest record of any kind, at or after start_ts, refuses the key.
PwCheck(t) ==
    /\ pc[t] = "pw_check"
    /\ LET k == Min(tx[t].todo)
           r == LatestRecord(k)
       IN IF r.ts >= tx[t].start /\ ~S("no_newer_check")
          THEN Go(t, "release", [tx[t] EXCEPT !.err = IF r.kind = "rb" THEN "RollbackRecord"
                                                      ELSE "WriteConflict"])
          ELSE Loop(t, "pw_check", "checked", [tx[t] EXCEPT !.todo = @ \ {k}])
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>

\* 774-776, 788-790, 795-797: the locks taken are released in the order they were taken.
PwRel(t) ==
    /\ pc[t] = "pw_rel"
    /\ LET k == Min(tx[t].todo) IN
       /\ locks' = [locks EXCEPT ![k] = NoLock]
       /\ held' = [held EXCEPT ![t] = @ \ {k}]
       /\ Loop(t, "pw_rel", "rollback", [tx[t] EXCEPT !.todo = @ \ {k}, !.acq = @ \ {k}])
    /\ UNCHANGED <<oraV, issued, recs, data, gone, regV, ssi, envV, reads, sr>>

\* pass 3, 807-811
PwData(t) ==
    /\ pc[t] = "pw_data"
    /\ LET k == Min(tx[t].todo) IN
       /\ data' = [data EXCEPT ![k] = @ \cup {tx[t].start}]
       /\ Loop(t, "pw_data", "mutex", [tx[t] EXCEPT !.todo = @ \ {k}])
    /\ UNCHANGED <<oraV, issued, locks, recs, held, gone, regV, ssi, envV, reads, sr>>

\* 688-692: Serializable only.
SsLock(t) ==
    /\ pc[t] = "ss_lock" /\ ssi = NULL
    /\ ssi' = t
    /\ Go(t, "validate", tx[t])
    /\ UNCHANGED <<oraV, issued, storV, regV, envV, reads, sr>>
\* 698-710: each key read, in the map's order. A commit above start_ts fails the transaction.
Newer(t, k) == \E r \in recs[k] : IsCommit(r) /\ r.ts > tx[t].start
SsVal(t, k) ==
    /\ pc[t] = "ss_val" /\ k \in tx[t].todo
    /\ IF Newer(t, k)
       THEN Go(t, "rollback", [tx[t] EXCEPT !.err = "SerializationFailure"])
       ELSE Loop(t, "ss_val", IF tx[t].pt THEN "seconds" ELSE "stamp",
                 [tx[t] EXCEPT !.todo = @ \ {k}])
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>
\* Fixed D-3, instead of the two above: with commit_ts taken, a key read that another
\* transaction holds locked, or that has a commit above start_ts, fails the validation.
SvLock(t, k) ==
    /\ pc[t] = "sv_lock" /\ k \in tx[t].todo
    /\ IF locks[k] /= NoLock /\ locks[k].t /= t
       THEN Go(t, "rollback", [tx[t] EXCEPT !.err = "SerializationFailure"])
       ELSE Goto(t, "sv_rec") /\ tx' = [tx EXCEPT ![t].k = k]
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>
SvRec(t) ==
    /\ pc[t] = "sv_rec"
    /\ IF Newer(t, tx[t].k)
       THEN Go(t, "rollback", [tx[t] EXCEPT !.err = "SerializationFailure"])
       ELSE Loop(t, "sv_lock", "primary", [tx[t] EXCEPT !.todo = @ \ {tx[t].k}])
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>

\* ---------------------------------------------------------------------------
\* The commit planned in place of the mutex (Fixed "next"; not in the crate). A Serializable
\* commit takes commit_ts while it holds its prewrite locks. Then, for each key it read, it looks
\* at the key's lock, and after that at its records; then it writes its own. A lock whose
\* transaction began after commit_ts is passed over, a younger transaction is waited for, an older
\* one fails the commit at once. Fixed "age": prewrite waits for a younger transaction too.
\* ---------------------------------------------------------------------------

Bound(t) == IF tx[t].commit = 0 THEN oracle + 1 ELSE tx[t].commit
PassedOver(t, l) ==
    \/ l = NoLock
    \/ l.t = t /\ ~S("next_own_lock")
    \/ l.start > (IF S("next_passes_younger") THEN tx[t].start ELSE Bound(t))
\* A look at the key's lock: on to `then`, or the commit fails, or it waits at this key.
NxLook(t, k, then) ==
    \/ PassedOver(t, locks[k]) /\ then
    \/ /\ ~PassedOver(t, locks[k]) /\ ~Younger(t, locks[k])
       /\ ~S("next_waits_older")
       /\ Go(t, "rollback", [tx[t] EXCEPT !.err = "LockConflict"])
NxAt(t, k, l) == Goto(t, l) /\ tx' = [tx EXCEPT ![t].k = k]
NxLock(t, k) ==
    /\ pc[t] = "nx_lock" /\ k \in tx[t].todo
    /\ \/ NxLook(t, k, NxAt(t, k, "nx_rec"))
       \/ /\ ~PassedOver(t, locks[k]) /\ (Younger(t, locks[k]) \/ S("next_waits_older"))
          /\ NxAt(t, k, "nx_wait")
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>
NxWait(t) ==
    /\ pc[t] = "nx_wait"
    /\ NxLook(t, tx[t].k, NxAt(t, tx[t].k, "nx_rec"))
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>
\* The sketch looks at the latest commit at or before commit_ts. Fixed "any_newer": at the latest
\* of all, as the crate does.
Stale(t, k) ==
    \E r \in recs[k] : IsCommit(r) /\ r.ts > tx[t].start /\ (F("any_newer") \/ r.ts < Bound(t))
NxRec(t) ==
    /\ pc[t] = "nx_rec"
    /\ IF Stale(t, tx[t].k)
       THEN Go(t, "rollback", [tx[t] EXCEPT !.err = "SerializationFailure"])
       ELSE Loop(t, "nx_lock", IF tx[t].commit = 0 THEN "stamp" ELSE "primary",
                 [tx[t] EXCEPT !.todo = @ \ {tx[t].k}])
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>
\* Seeded: a key's records first, its lock after them.
NxFirst(t, k) ==
    /\ pc[t] = "nx_first" /\ k \in tx[t].todo
    /\ IF Stale(t, k)
       THEN Go(t, "rollback", [tx[t] EXCEPT !.err = "SerializationFailure"])
       ELSE NxAt(t, k, "nx_late")
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>
NxLate(t) ==
    /\ pc[t] = "nx_late"
    /\ LET k == tx[t].k IN
       NxLook(t, k, Loop(t, "nx_first", "primary", [tx[t] EXCEPT !.todo = @ \ {k}]))
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>
\* The backoff runs out while a younger transaction holds the lock: in the validation, and with
\* "age" in prewrite.
LockGiveUp(t) ==
    /\ LET k == IF pc[t] = "pw_lock" THEN Min(tx[t].todo) ELSE tx[t].k IN
       /\ pc[t] \in {"nx_wait", "nx_late"} \/ (pc[t] = "pw_lock" /\ F("age"))
       /\ locks[k] /= NoLock /\ Younger(t, locks[k])
       /\ pc[t] = "pw_lock" \/ ~PassedOver(t, locks[k])
    /\ Go(t, IF pc[t] = "pw_lock" THEN "release" ELSE "rollback", [tx[t] EXCEPT !.err = "LockConflict"])
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>

\* 718, 13
CmTs(t) ==
    /\ pc[t] = "cm_ts"
    /\ Draw(t)
    /\ tx' = [tx EXCEPT ![t].commit = Drawn(t), ![t].old = NONE]
    /\ Goto(t, "cm_max")
    /\ UNCHANGED <<issued, storV, regV, ssi, envV, reads, sr>>
\* 718, 14
CmMax(t) ==
    /\ pc[t] = "cm_max"
    /\ Raise(tx[t].commit)
    /\ Go(t, "stamped", tx[t])
    /\ UNCHANGED <<oraV, storV, regV, ssi, envV, reads, sr>>

\* commit_primary, 817-826: its lock must be there and its own. The failure path removes the
\* in-flight entry (723) and then rolls back, whose first step is the same removal (878).
CpGet(t) ==
    /\ pc[t] = "cp_get"
    /\ LET l == locks[tx[t].prim] IN
       IF l = NoLock THEN Go(t, "rollback", [tx[t] EXCEPT !.err = "PrimaryLockMissing"])
       ELSE IF l.t /= t THEN Go(t, "rollback", [tx[t] EXCEPT !.err = "PrimaryLockMismatch"])
       ELSE Goto(t, "cp_put") /\ UNCHANGED tx
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>
\* 829-839: the primary's record, the commit point.
CpPut(t) ==
    /\ pc[t] = "cp_put"
    /\ LET k == tx[t].prim IN
       recs' = WithRecord(k, Commit(tx[t].commit, tx[t].start, tx[t].buf[k]))
    /\ tx' = [tx EXCEPT ![t].pt = TRUE, ![t].flag = TRUE]
    /\ Goto(t, "cp_del")
    /\ UNCHANGED <<oraV, issued, locks, data, held, gone, regV, ssi, envV, reads, sr>>
\* 842: whatever lock is there goes.
CpDel(t) ==
    /\ pc[t] = "cp_del"
    /\ LET k == tx[t].prim IN
       /\ locks' = [locks EXCEPT ![k] = NoLock]
       /\ held' = [held EXCEPT ![t] = @ \ {k}]
    /\ Go(t, "decided", tx[t])
    /\ UNCHANGED <<oraV, issued, recs, data, gone, regV, ssi, envV, reads, sr>>

\* commit_secondaries, 847-874: in the map's order; 865 the record, whoever holds the lock.
NextSecond(t) == Loop(t, "cs_put", "published", tx[t])
CsPut(t, k) ==
    /\ pc[t] = "cs_put" /\ k \in tx[t].todo
    /\ LET r == [tx[t] EXCEPT !.todo = @ \ {k}, !.k = k] IN
       IF S("unlock_before_record")
       THEN /\ locks' = [locks EXCEPT ![k] = NoLock]
            /\ held' = [held EXCEPT ![t] = @ \ {k}]
            /\ tx' = [tx EXCEPT ![t] = r] /\ Goto(t, "cs_late")
            /\ UNCHANGED recs
       ELSE /\ recs' = WithRecord(k, Commit(r.commit, r.start, r.buf[k]))
            /\ tx' = [tx EXCEPT ![t] = r] /\ Goto(t, "cs_get")
            /\ UNCHANGED <<locks, held>>
    /\ UNCHANGED <<oraV, issued, data, gone, regV, ssi, envV, reads, sr>>
\* Seeded: the record after the lock is gone.
CsLate(t) ==
    /\ pc[t] = "cs_late"
    /\ recs' = WithRecord(tx[t].k, Commit(tx[t].commit, tx[t].start, tx[t].buf[tx[t].k]))
    /\ NextSecond(t)
    /\ UNCHANGED <<oraV, issued, locks, held, data, gone, regV, ssi, envV, reads, sr>>
\* 868-870
CsGet(t) ==
    /\ pc[t] = "cs_get"
    /\ IF locks[tx[t].k].t = t THEN Goto(t, "cs_del") /\ UNCHANGED tx
       ELSE NextSecond(t)
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>
\* 871
CsDel(t) ==
    /\ pc[t] = "cs_del"
    /\ locks' = [locks EXCEPT ![tx[t].k] = NoLock]
    /\ held' = [held EXCEPT ![t] = @ \ {tx[t].k}]
    /\ NextSecond(t)
    /\ UNCHANGED <<oraV, issued, recs, data, gone, regV, ssi, envV, reads, sr>>

\* 733-735
CmInflight(t) ==
    /\ pc[t] = "cm_inflight"
    /\ inflight' = IF External THEN inflight ELSE [inflight EXCEPT ![t] = NONE]
    /\ Go(t, "leave", tx[t])
    /\ UNCHANGED <<oraV, issued, storV, active, epoch, ssi, envV, reads, sr>>
\* The guard of 688 is dropped when commit_registered returns, on every path.
CmSunlock(t) ==
    /\ pc[t] = "cm_sunlock"
    /\ ssi' = IF S("fail_keeps_mutex") /\ tx[t].err /= "" THEN ssi ELSE NULL
    /\ Goto(t, "cm_unreg")
    /\ UNCHANGED <<oraV, issued, storV, regV, envV, tx, reads, sr>>
\* 665, 905. In external-apply mode the embedder then applies a commit and marks it.
CmUnreg(t) ==
    /\ pc[t] = "cm_unreg"
    /\ LET ext == External /\ tx[t].err = "" /\ inflight[t] /= NONE IN
       /\ active' = IF ext /\ F("D-4") THEN active ELSE [active EXCEPT ![t] = NONE]
       /\ tx' = [tx EXCEPT ![t] = Rest(@)]
       /\ Goto(t, IF ext THEN "ap_apply" ELSE "done")
    /\ UNCHANGED <<oraV, issued, storV, inflight, epoch, ssi, envV, reads, sr>>

\* ---------------------------------------------------------------------------
\* rollback, 876-897, and Drop, 900-908
\* ---------------------------------------------------------------------------

OpDrop(t) ==
    /\ pc[t] = "run"
    /\ Go(t, "rollback", [tx[t] EXCEPT !.err = "dropped"])
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>
\* 878
RbInflight(t) ==
    /\ pc[t] = "rb_inflight"
    /\ inflight' = [inflight EXCEPT ![t] = NONE]
    /\ Go(t, "undo", tx[t])
    /\ UNCHANGED <<oraV, issued, storV, active, epoch, ssi, envV, reads, sr>>
\* 879-885: each key written, in the map's order; only a key it holds is undone.
RbGet(t, k) ==
    /\ pc[t] = "rb_get" /\ k \in tx[t].todo
    /\ LET r == [tx[t] EXCEPT !.todo = @ \ {k}] IN
       IF locks[k].t = t
       THEN /\ tx' = [tx EXCEPT ![t] = [r EXCEPT !.k = k]]
            /\ Goto(t, IF F("undo_first") THEN "rb_ddata" ELSE "rb_dlock")
       ELSE Loop(t, "rb_get", "leave", r)
    /\ UNCHANGED <<oraV, issued, storV, regV, ssi, envV, reads, sr>>
\* 886. Fixed "undo_first": a key's lock goes last. Fixed "no_rb": no Rollback record is written.
UndoNext(t) == Loop(t, "rb_get", "leave", tx[t])
RbDLock(t) ==
    /\ pc[t] = "rb_dlock"
    /\ locks' = IF S("rollback_keeps_lock") THEN locks ELSE [locks EXCEPT ![tx[t].k] = NoLock]
    /\ held' = [held EXCEPT ![t] = @ \ {tx[t].k}]
    /\ IF F("undo_first") THEN UndoNext(t) ELSE Goto(t, "rb_ddata") /\ UNCHANGED tx
    /\ UNCHANGED <<oraV, issued, recs, data, gone, regV, ssi, envV, reads, sr>>
\* 887
RbDData(t) ==
    /\ pc[t] = "rb_ddata"
    /\ data' = IF S("rollback_keeps_data") THEN data
               ELSE [data EXCEPT ![tx[t].k] = @ \ {tx[t].start}]
    /\ IF ~F("no_rb") THEN Goto(t, "rb_rec") /\ UNCHANGED tx
       ELSE IF F("undo_first") THEN Goto(t, "rb_dlock") /\ UNCHANGED tx
       ELSE UndoNext(t)
    /\ UNCHANGED <<oraV, issued, locks, recs, held, gone, regV, ssi, envV, reads, sr>>
\* 890-894
RbRec(t) ==
    /\ pc[t] = "rb_rec"
    /\ recs' = WithRecord(tx[t].k, Rollback(tx[t].start))
    /\ IF F("undo_first") THEN Goto(t, "rb_dlock") /\ UNCHANGED tx ELSE UndoNext(t)
    /\ UNCHANGED <<oraV, issued, locks, data, held, gone, regV, ssi, envV, reads, sr>>

\* ---------------------------------------------------------------------------
\* Unwinding. A call panics before it does anything (after it did is before the next one).
\* The mutex's guard is dropped; then Drop runs if there is a Txn, and rolls back unless the
\* transaction is marked committed (902). A panic in Drop's own rollback ends it there.
\* ---------------------------------------------------------------------------

BeginPcs == {"bg_reg1", "bg_ts", "bg_max", "bg_reg2"}
ReadPcs  == {"rd_ts", "rd_max", "rd_lock", "rd_rec", "rd_data"}
UndoPcs  == {"rb_inflight", "rb_get", "rb_dlock", "rb_ddata", "rb_rec", "cm_sunlock", "cm_unreg"}
Unwind(t) ==
    /\ ssi' = IF ssi = t THEN NULL ELSE ssi
    /\ LET r == [tx[t] EXCEPT !.err = "panic", !.k = 0, !.todo = {}]
           \* Seeded: a flag set once the primary's put_write is back. That call can panic when it
           \* has written the record, which is here the step after it.
           past == r.flag /\ ~(S("undo_by_flag") /\ pc[t] = "cp_del")
       IN
       IF pc[t] \in BeginPcs /\ F("D-2")
       THEN Goto(t, "cm_unreg") /\ tx' = [tx EXCEPT ![t] = Rest(r)]
       \* Fixed D-1: Drop of one that nobody committed. It holds no lock; its registrations go.
       ELSE IF tx[t].err = "dropped" /\ F("D-1")
       THEN Goto(t, "rb_inflight") /\ tx' = [tx EXCEPT ![t] = [r EXCEPT !.buf = [k \in Keys |-> "no"]]]
       ELSE IF \/ pc[t] \in BeginPcs \/ (r.flag /\ ~F("D-1"))
               \/ pc[t] \in UndoPcs /\ tx[t].err \in {"dropped", "panic"}
       THEN Goto(t, "dead") /\ tx' = [tx EXCEPT ![t] = Rest(r)]
       ELSE IF ~past
       THEN Goto(t, "rb_inflight") /\ tx' = [tx EXCEPT ![t] = r]
       \* Fixed D-1: past the commit point the keys still locked are finished, never undone.
       ELSE Goto(t, IF held[t] = {} THEN "cm_inflight" ELSE "cs_put")
            /\ tx' = [tx EXCEPT ![t] = [r EXCEPT !.todo = held[t]]]
    /\ UNCHANGED <<oraV, issued, storV, regV, envV, reads, sr>>

\* ---------------------------------------------------------------------------

TxnStep(t) ==
    \/ OrLoad(t)
    \/ BgReg1(t) \/ BgTs(t) \/ BgMax(t) \/ BgReg2(t)
    \/ RdTs(t) \/ RdMax(t) \/ RdLock(t) \/ RdPrewritten(t) \/ RdRec(t) \/ RdData(t)
    \/ PwLock(t) \/ PwIns(t) \/ PwCheck(t) \/ PwRel(t) \/ PwData(t)
    \/ SsLock(t) \/ SvRec(t) \/ (\E k \in tx[t].todo : SsVal(t, k) \/ SvLock(t, k))
    \/ NxWait(t) \/ NxRec(t) \/ NxLate(t) \/ (\E k \in tx[t].todo : NxLock(t, k) \/ NxFirst(t, k))
    \/ CmTs(t) \/ CmMax(t) \/ CpGet(t) \/ CpPut(t) \/ CpDel(t)
    \/ (\E k \in tx[t].todo : CsPut(t, k)) \/ CsLate(t) \/ CsGet(t) \/ CsDel(t)
    \/ CmInflight(t) \/ CmSunlock(t) \/ CmUnreg(t)
    \/ RbInflight(t) \/ (\E k \in tx[t].todo : RbGet(t, k)) \/ RbDLock(t) \/ RbDData(t) \/ RbRec(t)
====
