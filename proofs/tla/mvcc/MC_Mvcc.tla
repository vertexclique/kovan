------------------------------- MODULE MC_Mvcc -------------------------------
(***************************************************************************)
(* The properties checked of Mvcc.tla, the fair specification, the          *)
(* witnesses, and the configurations' programs: each transaction's          *)
(* isolation level, its operations in order, and its end.                   *)
(***************************************************************************)
EXTENDS Mvcc

AllDone == \A p \in ProcSet : pc[p] = "Done"
HasCommitRec(k, w) == \E r \in wr[k] : r.st = startTs[w]

\* Every timestamp the oracle hands out is greater than every one it handed out before: unique,
\* and increasing in the order they are handed out.
TsIncreasing == "ts" \notin errs
\* A read that answers from the version chain answers the value of the latest version committed
\* at or before its read timestamp (start_ts, or ReadCommitted's fresh one); None when that
\* version is a Delete or there is none. A transaction counts as committed at its commit_ts from
\* the moment it takes it, unless its validation refuses it.
SnapshotRead == "stale" \notin errs
\* No read answers a value whose transaction had not taken a commit_ts at or before its
\* timestamp, or was refused after it.
NoDirtyRead == "dirty" \notin errs
\* The version a read finds still has its data.
VersionData == "lost" \notin errs
\* No read is answered that its versions were collected under a watermark that waits for it
\* ("registry" and "sound"; under "any" a read below a watermark is, in place of a wrong None).
SoundReadsAnswered == "told" \notin errs
\* A read that gives up after backing off answers no value: Err(LockConflict), never a None the
\* snapshot may contradict.
GiveUpSound == "giveup" \notin errs
\* A Serializable transaction that commits read no key that another transaction, of any level,
\* committed between its start_ts and its commit_ts.
SerialReads ==
    \A t \in cdone : Iso(t) = "SER" =>
        \A w \in cdone \ {t} : (startTs[t] < commitTs[w] /\ commitTs[w] < commitTs[t])
                                  => RSet[t] \cap WSet[w] = {}
\* A Serializable commit answers SerializationFailure only when another transaction has a
\* commit_ts after its start_ts, was not refused before, and wrote a key it read.
RefusedForCause == "cause" \notin errs
\* Where no collection passes a transaction that validates, a refusal by a key's records is of a
\* key that another transaction committed after the start_ts and at or below the commit_ts.
RefusedExactly == "exact" \notin errs
\* A garbage collector's watermark from gc_watermark is at or below every timestamp a live
\* transaction reads at.
WatermarkSound == "watermark" \notin errs
\* safe_read_ts never answers a horizon at or above the commit_ts of a writer whose external
\* apply has not finished.
SafeReadTs == "horizon" \notin errs
\* A transaction that asked Txn::safe_read_ts reads, at every answer it was given and until it
\* ends, the snapshot's value: no collection at gc_watermark takes a version such a read needs.
PinnedRead == "pin" \notin errs

\* commit_primary always finds the primary's lock its own: PrimaryLockMissing and
\* PrimaryLockMismatch are never answered.
PrimaryHeld == "primary" \notin errs

\* Two transactions that overlap in time ([start_ts, commit_ts]) and write a common key do not
\* both commit.
FirstCommitterWins ==
    \A w1, w2 \in Txns :
        (w1 # w2 /\ w1 \in cdone /\ w2 \in cdone /\ WSet[w1] \cap WSet[w2] # {})
            => commitTs[w1] < startTs[w2] \/ commitTs[w2] < startTs[w1]
\* A secondary's commit record exists only once its primary's does.
PrimaryDecides ==
    \A w \in Txns : \A k \in WSet[w] \ {Primary[w]} :
        HasCommitRec(k, w) => HasCommitRec(Primary[w], w)
\* A finished transaction committed every key it wrote, or none, and it committed exactly when
\* it has a commit_ts and was not refused after it.
AllOrNothing ==
    \A w \in Txns : pc[w] = "Done" =>
        IF Commits(w) THEN \A k \in WSet[w] : HasCommitRec(k, w)
        ELSE \A k \in WSet[w] : ~HasCommitRec(k, w)
\* When every thread is done: no lock, no data of a transaction that did not commit, both
\* registries empty.
NoLeak ==
    AllDone =>
        /\ \A k \in Keys : lock[k] = 0
        /\ \A k \in Keys : \A d \in data[k] : d.val = 0 \/ HasCommitRec(k, d.val)
        /\ active = {} /\ inflight = {} /\ hzWord = NONE
\* Of transactions that try to commit something, one commits: no set of them fails for one
\* another's sake alone.
OneCommits ==
    (AllDone /\ \E t \in Txns : WSet[t] # {} /\ Plan[t].fin = "commit") => cdone # {}
\* Every record, and every data version, of a key is put or deleted by the transaction that holds
\* the key's lock.
HolderWrites == "holder" \notin errs
\* A record or a data version put is newer than every one its key has, and a data version deleted is
\* the newest.
AddsNewest == "older" \notin errs

\* Every lock is released eventually. (Termination, every process ending, is the translation's.)
LocksReleased == \A k \in Keys : lock[k] # 0 ~> lock[k] = 0

\* The read-only transactions and the safe_read_ts caller.
Readers == {t \in Txns : WSet[t] = {}} \cup Hz
\* They end even when every writer stops anywhere: a read backs off and gives up, and
\* safe_read_ts pins below a writer past its spin cap; neither waits for a writer.
ReadersEnd == \A x \in Readers : <>(pc[x] = "Done")

\* Every thread's steps taken fairly.
FairSpec ==
    /\ Spec
    /\ \A t \in Txns : WF_vars(Tx(t))
    /\ \A x \in Hz : WF_vars(Horizon(x))
    /\ \A g \in Gc : WF_vars(Collector(g))

\* A commit ends even when every other transaction stops anywhere, holding its locks and in the
\* middle of taking its commit_ts: it waits for none.
CommitEnds == pc[1] = "PL" ~> pc[1] = "Done"
\* Only the first transaction's steps taken fairly.
CommitSpec == Spec /\ WF_vars(Tx(1))

\* A panic unwinds out of t's commit, once, before any of its steps from the first lock to the last:
\* an oracle's or a storage's own code. Drop runs then (PX).
CommitSteps == {"PL", "PC", "PD", "PF", "ST", "CT", "SW", "SK", "SH", "SG", "GT", "GW", "SR", "SF",
                "CP1", "CP2", "CP3", "CS1", "CS2", "CS3", "RB1", "RB2", "RB4"}
Unwind(t) ==
    /\ t \in MayPanic \ unwound /\ pc[t] \in CommitSteps
    /\ pc' = [pc EXCEPT ![t] = "PX"]
    /\ unwound' = unwound \cup {t}
    /\ UNCHANGED <<clock, hiTs, lock, wr, data, startTs, commitTs, readTs, cdone, issued, regTs,
                   active, gThru, gEver, inflight, epoch, hThru, hEver, fThru, fEver, hzWord, gSaw,
                   stamp, taken, failed, flo, errs, i, todo, acq, left, rc, ck, ld, ho, fz, now, att,
                   scans, cons, bef, mn, h, rd, held, hs, wm, gk, gr, bnd, ep, wa, fm>>
PanicSpec == Init /\ [][Next \/ \E t \in Txns : Unwind(t)]_vars

\* A read that has to wait for a lock whose holder's word it looked at gives up: the backoff's bound,
\* whose count is folded.
GivesUp(t) == RH(t) /\ pc'[t] = "OP"
\* Only the readers' steps taken fairly: a writer may stop anywhere, holding its locks or its
\* registration. A read that comes to give up again and again does (to look again is two steps that
\* change the state, and weak fairness alone would let them go on for good).
ReadersSpec ==
    /\ Spec
    /\ \A t \in Txns : WSet[t] = {} => WF_vars(Tx(t)) /\ SF_vars(GivesUp(t))
    /\ \A x \in Hz : WF_vars(Horizon(x))

\* Witnesses: each says a case never happens, so a counterexample proves the passing
\* configurations reach it.
Holder(t) == lock[OpK(t, i[t])]
\* A read finds the lock of a transaction that started at or before its timestamp (and may back
\* off, or give up).
NoSightW ==
    \A t \in Txns : ~(pc[t] = "RL" /\ Holder(t) \notin {0, t} /\ startTs[Holder(t)] <= readTs[t])
\* A read finds the lock of a transaction whose primary already committed: a commit half done.
NoHalfReadW ==
    \A t \in Txns : ~(pc[t] = "RL" /\ Holder(t) \in cdone)
\* A read finds the lock of a transaction that started at or before its timestamp and has not asked
\* for its commit_ts yet, and answers from under it.
NoReadPassW ==
    \A t \in Txns : ~(pc[t] = "RH" /\ Registered(ho[t]) /\ commitTs[ho[t]] = 0 /\ stamp[ho[t]] = 0)
\* It finds the lock of one that has a commit_ts above its timestamp, and answers from under it.
NoReadAboveW ==
    \A t \in Txns : ~(pc[t] = "RH" /\ Registered(ho[t]) /\ commitTs[ho[t]] > readTs[t]
                      /\ stamp[ho[t]] = commitTs[ho[t]])
\* A read finds no commit under a floor above 0: records of the key were collected.
NoToldW ==
    \A t \in Txns : ~(pc[t] = "RW" /\ LatestCommit(wr[OpK(t, i[t])], readTs[t]) = NoRec
                      /\ flo[OpK(t, i[t])] # 0)
\* A read meets an older version than the key's latest commit.
NoOldVersionW ==
    \A t \in Txns : ~(pc[t] = "RW" /\ LatestCommit(wr[OpK(t, i[t])], readTs[t])
                                      # LatestCommit(wr[OpK(t, i[t])], INF))
\* A ReadCommitted read meets a version committed after its transaction's start.
NoFreshRcW ==
    \A t \in Txns : ~(pc[t] = "RW" /\ Iso(t) = "RC"
                      /\ LatestCommit(wr[OpK(t, i[t])], readTs[t]).ts > startTs[t])
\* A prewrite finds another transaction's lock.
NoLockConflictW == \A t \in Txns : ~(pc[t] = "PL" /\ lock[Head(todo[t])] \notin {0, t})
\* A prewrite finds a commit at or after its start_ts.
NoWriteConflictW ==
    \A t \in Txns : ~(pc[t] = "PC" /\ LatestWrite(wr[Head(todo[t])], INF).ts >= startTs[t])
\* A validation finds a key of its read set committed between its start_ts and its commit_ts, by
\* the key's records.
NoSsiFailW ==
    \A t \in Txns : ~(pc[t] = "SR" /\ ld[t] = 0
                      /\ LET r == LatestCommit(wr[ck[t]], INF)
                         IN r.ts > startTs[t] /\ r.ts < commitTs[t])
\* It finds every commit of a key above its commit_ts and the key's floor at 0: a key committed
\* for the first time while it validated.
NoFirstCommitW == \A t \in Txns : ~(pc[t] = "SF" /\ flo[ck[t]] = 0)
\* It finds none under a floor: a collection past its commit_ts.
NoFloorRefusalW == \A t \in Txns : ~(pc[t] = "SF" /\ flo[ck[t]] # 0)
\* It finds a lock whose holder has not asked for its commit_ts yet, and passes over it.
NoPassW == \A t \in Txns : ~(pc[t] = "SH" /\ commitTs[ho[t]] = 0 /\ stamp[ho[t]] = 0)
\* It finds a lock whose holder is taking its commit_ts, and gives it one. (A read, which does the
\* same, has a read_ts.)
NoGiveW == \A t \in Txns : ~(pc[t] = "GW" /\ readTs[t] = 0 /\ stamp[ho[t]] = STAMPING)
\* It takes one for the holder, which has stored its own meanwhile.
NoLateGiveW == \A t \in Txns : ~(pc[t] = "GW" /\ readTs[t] = 0 /\ stamp[ho[t]] # STAMPING)
\* It finds a lock whose holder ended before it looked for the word.
NoGoneW == \A t \in Txns : pc[t] # "SG"
\* It finds a lock whose holder took a smaller commit_ts, and fails on it before any record is there.
NoLockFailW ==
    \A t \in Txns : ~(pc[t] = "SH" /\ Registered(ho[t]) /\ stamp[ho[t]] \in startTs[t] .. commitTs[t]
                      /\ ho[t] \notin cdone)
\* It finds the lock of a transaction that failed its own validation, and passes over it.
NoFailedHolderW == \A t \in Txns : ~(pc[t] = "SH" /\ ho[t] \in failed)
\* A transaction fails for the lock of one that fails after it: all is done, and no transaction
\* that committed after its start_ts wrote a key it read.
NoVainFailW ==
    ~(AllDone /\ \E t \in failed : \A w \in cdone :
        commitTs[w] > startTs[t] => RSet[t] \cap WSet[w] = {})
\* It finds a commit after its commit_ts, and looks under it.
NoSecondLookW == \A t \in Txns : ~(pc[t] = "SR" /\ ld[t] # 0)
\* A transaction's primary committed while a secondary is still locked.
NoHalfCommitW == \A w \in Txns : ~(w \in cdone /\ \E k \in WSet[w] \ {Primary[w]} : lock[k] = w)
\* safe_read_ts answers a horizon below oracle_now.
NoPinW == \A x \in Hz : ~(h[x] # 0 /\ h[x] < now[x])
\* safe_read_ts answers oracle_now after spinning (the writers drained).
NoDrainW == \A x \in Hz : ~(pc[x] = "HZ0" /\ att[x] > 0 /\ h[x] # 0 /\ h[x] = now[x])
\* A min_ts pass is unstable (a register bumped the epoch during it).
NoUnstableW == \A x \in Hz : ~(pc[x] = "HZ4" /\ epoch # bef[x])
\* A collection takes its watermark from the word of a transaction that holds it below its
\* start_ts.
NoHeldW ==
    \A g \in Gc : ~(pc[g] = "GC2" /\ wm[g] # 0 /\ hzWord # NONE /\ wm[g] = hzWord
                     /\ \E x \in Hz : hzWord < now[x])
\* A walk of the active registry reads the 0 a transaction put in its word before it asked.
NoZeroSeenW == \A g \in Gc : ~(pc[g] = "GC2" /\ wm[g] = 0 /\ gr[g] > 0)
\* gc_watermark finds insert_epoch at 0 where writers are registered in flight later, and
\* answers its first walk.
NoEpochZeroW == \A g \in Gc : ~(pc[g] = "GE" /\ epoch = 0)
\* A transaction reads below its start_ts at an answer of its safe_read_ts, after a collection.
NoPinnedReadW ==
    \A x \in Hz : ~(pc[x] = "HR" /\ (\E a \in hs[x] : a < now[x]) /\ \E g \in Gc : gr[g] > 0)

\* TRUE, for a configuration to put in the place of HzTxn or InflAlways.
Yes == TRUE

\* ---------------------------------------------------------------- programs
R(k) == [op |-> "r", key |-> k]
W(k) == [op |-> "w", key |-> k]
D(k) == [op |-> "d", key |-> k]
T(iso, ops, fin) == [iso |-> iso, ops |-> ops, fin |-> fin]

\* A writer of key 1.
P_pin == [t \in 1 .. 1 |-> T("RR", <<W(1)>>, "commit")]
\* A writer of key 1 that drops its transaction, and one that commits.
P_pin2 == [t \in 1 .. 2 |-> CASE t = 1 -> T("RR", <<W(1)>>, "drop")
                              [] t = 2 -> T("RR", <<W(1)>>, "commit")]

\* Two writers of keys 1 and 2 with different primaries, and a reader of both.
P_si == [t \in 1 .. 3 |-> CASE t = 1 -> T("RR", <<W(1), W(2)>>, "commit")
                            [] t = 2 -> T("RR", <<W(2), W(1)>>, "commit")
                            [] t = 3 -> T("RR", <<R(1), R(2)>>, "commit")]

\* The same and a second reader, of the keys in the other order.
P_si4 == [t \in 1 .. 4 |-> CASE t = 1 -> T("RR", <<W(1), W(2)>>, "commit")
                             [] t = 2 -> T("RR", <<W(2), W(1)>>, "commit")
                             [] t = 3 -> T("RR", <<R(1), R(2)>>, "commit")
                             [] t = 4 -> T("RR", <<R(2), R(1)>>, "commit")]

\* A writer of keys 1 and 2, a ReadCommitted reader that reads key 1 twice, and a transaction
\* that deletes key 1 (a Delete as its primary) and writes key 2, then deletes it.
P_rc == [t \in 1 .. 3 |-> CASE t = 1 -> T("RR", <<W(1), W(2)>>, "commit")
                            [] t = 2 -> T("RC", <<R(1), R(2), R(1)>>, "commit")
                            [] t = 3 -> T("RR", <<D(1), W(2), D(2)>>, "commit")]

\* Two read-modify-writes of key 1 (the lost update), one reading its own write back, a writer
\* that drops its transaction, and a ReadCommitted read-modify-write of key 2 from key 1.
P_rw == [t \in 1 .. 4 |-> CASE t = 1 -> T("RR", <<R(1), W(1), R(1)>>, "commit")
                            [] t = 2 -> T("RR", <<R(1), W(1)>>, "commit")
                            [] t = 3 -> T("RR", <<W(2), W(1)>>, "drop")
                            [] t = 4 -> T("RC", <<R(1), R(2), W(2)>>, "commit")]

\* The write skew: two Serializable transactions each read the key the other writes; a reader of
\* both that then writes key 1, as the second does.
P_ser == [t \in 1 .. 3 |-> CASE t = 1 -> T("SER", <<R(1), W(2)>>, "commit")
                             [] t = 2 -> T("SER", <<R(2), W(1)>>, "commit")
                             [] t = 3 -> T("RR", <<R(1), R(2), W(1)>>, "commit")]

\* A Serializable transaction writing keys 2 and 3 after reading key 1, which a second writes.
P_late == [t \in 1 .. 2 |-> CASE t = 1 -> T("SER", <<R(1), W(2), W(3)>>, "commit")
                              [] t = 2 -> T("RR", <<W(1)>>, "commit")]

\* The levels mixed: a Serializable transaction that reads the key a ReadCommitted one writes, and
\* a read-only Serializable reader of what both write.
P_mixed == [t \in 1 .. 3 |-> CASE t = 1 -> T("SER", <<R(1), W(2)>>, "commit")
                               [] t = 2 -> T("RC", <<W(1)>>, "commit")
                               [] t = 3 -> T("SER", <<R(1), R(2)>>, "commit")]

\* The write skew alone.
P_skew == [t \in 1 .. 2 |-> CASE t = 1 -> T("SER", <<R(1), W(2)>>, "commit")
                              [] t = 2 -> T("SER", <<R(2), W(1)>>, "commit")]

\* The write skew of three: each reads the key the next one writes.
P_ring == [t \in 1 .. 3 |-> CASE t = 1 -> T("SER", <<R(1), W(2)>>, "commit")
                              [] t = 2 -> T("SER", <<R(2), W(3)>>, "commit")
                              [] t = 3 -> T("SER", <<R(3), W(1)>>, "commit")]

\* A writer of keys 1 and 2, and a Serializable transaction that reads the first and writes the
\* second: they conflict on both.
P_tangled == [t \in 1 .. 2 |-> CASE t = 1 -> T("RR", <<W(1), W(2)>>, "commit")
                                 [] t = 2 -> T("SER", <<R(1), W(2)>>, "commit")]

\* The same between two Serializable transactions, and a third that writes the key both read.
P_tangled3 == [t \in 1 .. 3 |-> CASE t = 1 -> T("SER", <<R(3), W(1), W(2)>>, "commit")
                                  [] t = 2 -> T("SER", <<R(1), R(3), W(2)>>, "commit")
                                  [] t = 3 -> T("RC", <<W(3)>>, "commit")]

\* One Serializable transaction that reads and writes one key.
P_own == [t \in 1 .. 1 |-> T("SER", <<R(1), W(1)>>, "commit")]

\* Two of them (the lost update), and a Serializable transaction that only writes.
P_own3 == [t \in 1 .. 3 |-> CASE t = 1 -> T("SER", <<R(1), W(1)>>, "commit")
                              [] t = 2 -> T("SER", <<R(1), W(1), W(2)>>, "commit")
                              [] t = 3 -> T("SER", <<W(2), W(1)>>, "commit")]

\* A Serializable transaction that reads key 1 and writes key 2, and two writers of key 1, one after
\* the other: a commit of the first of them is under what the second leaves there.
P_behind == [t \in 1 .. 3 |-> CASE t = 1 -> T("SER", <<R(1), W(2)>>, "commit")
                                [] t = 2 -> T("RR", <<W(1)>>, "commit")
                                [] t = 3 -> T("RR", <<W(1)>>, "commit")]

\* A Serializable transaction that reads key 1 and writes key 2, and one writer of key 1.
P_first == [t \in 1 .. 2 |-> CASE t = 1 -> T("SER", <<R(1), W(2)>>, "commit")
                               [] t = 2 -> T("RR", <<W(1)>>, "commit")]

\* A chain of failures: the first reads what the second writes, the second what the third writes.
P_chain == [t \in 1 .. 3 |-> CASE t = 1 -> T("SER", <<R(1), W(3)>>, "commit")
                               [] t = 2 -> T("SER", <<R(2), W(1)>>, "commit")
                               [] t = 3 -> T("RR", <<W(2)>>, "commit")]

\* A writer of keys 1 and 2 (key 2 its secondary), and a reader of key 2.
P_keep == [t \in 1 .. 2 |-> CASE t = 1 -> T("RR", <<W(1), W(2)>>, "commit")
                              [] t = 2 -> T("RR", <<R(2)>>, "commit")]

\* A collection beside a rollback: a Serializable writer of key 1 that fails its validation over
\* key 2, the writer of key 2, and a reader of key 1.
P_gc_rb == [t \in 1 .. 3 |-> CASE t = 1 -> T("SER", <<R(2), W(1)>>, "commit")
                               [] t = 2 -> T("RR", <<W(2)>>, "commit")
                               [] t = 3 -> T("RR", <<R(1)>>, "commit")]

\* gc_data and a prewrite in flight: a writer of key 1 and a reader of it.
P_gc_data == [t \in 1 .. 2 |-> CASE t = 1 -> T("RR", <<W(1)>>, "commit")
                                 [] t = 2 -> T("RR", <<R(1)>>, "commit")]

\* min_active_ts and begin: two readers of key 1.
P_wm == [t \in 1 .. 2 |-> CASE t = 1 -> T("RR", <<R(1)>>, "commit")
                            [] t = 2 -> T("RR", <<R(1)>>, "commit")]

\* The same and a writer of key 1: the version a reader needs collected under it.
P_wm_read == [t \in 1 .. 3 |-> CASE t = 1 -> T("RR", <<R(1)>>, "commit")
                                 [] t = 2 -> T("RR", <<R(1)>>, "commit")
                                 [] t = 3 -> T("RR", <<W(1)>>, "commit")]

\* Two writers in external-apply mode, the embedder registering them, and a safe_read_ts caller.
P_ext == [t \in 1 .. 2 |-> CASE t = 1 -> T("RR", <<W(1)>>, "commit")
                             [] t = 2 -> T("RR", <<W(2), W(1)>>, "commit")]

\* The write skew in external-apply mode.
P_ext_ser == [t \in 1 .. 2 |-> CASE t = 1 -> T("SER", <<R(1), W(2)>>, "commit")
                                 [] t = 2 -> T("SER", <<R(2), W(1)>>, "commit")]

\* The writers of P_ext and one the embedder registers that then drops its transaction.
P_ext3 == [t \in 1 .. 3 |-> CASE t = 1 -> T("RR", <<W(1)>>, "commit")
                              [] t = 2 -> T("RR", <<W(2), W(1)>>, "commit")
                              [] t = 3 -> T("RR", <<W(2)>>, "drop")]

\* A registered writer of keys 2 and 1, a reader of both keys, and the safe_read_ts caller.
P_readers == [t \in 1 .. 2 |-> CASE t = 1 -> T("RR", <<W(2), W(1)>>, "commit")
                                 [] t = 2 -> T("RR", <<R(1), R(2)>>, "commit")]

\* Fairness: a writer of keys 1 and 2, a Serializable reader-writer, a ReadCommitted reader.
P_live == [t \in 1 .. 3 |-> CASE t = 1 -> T("RR", <<W(1), W(2)>>, "commit")
                              [] t = 2 -> T("SER", <<R(1), W(2)>>, "commit")
                              [] t = 3 -> T("RC", <<R(2)>>, "commit")]
=============================================================================
