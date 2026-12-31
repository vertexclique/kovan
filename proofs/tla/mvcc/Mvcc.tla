-------------------------------- MODULE Mvcc --------------------------------
(***************************************************************************)
(* kovan-mvcc (kovan-mvcc/src/percolator.rs and percolator/, storage.rs,    *)
(* timestamp_oracle.rs) at the grain of its atomic steps.                   *)
(*                                                                          *)
(* Each process is one transaction running a fixed program (MC_Mvcc.tla):   *)
(* its isolation level, its reads, writes and deletes, and its end (commit  *)
(* or drop). A transaction takes its start_ts from the oracle (one          *)
(* fetch-add), buffers its writes, and reads a key by loading the key's     *)
(* lock, then its latest Put or Delete record at or before the read's       *)
(* timestamp, then the data that record names. At a lock of a transaction   *)
(* that started at or before the read's timestamp the read looks at that    *)
(* transaction's word (below). A holder that commits after the read's       *)
(* timestamp, if it commits at all, changes nothing the read sees, and the  *)
(* read answers from under its lock; at any other the read backs off and    *)
(* looks again, or gives up and answers Err(LockConflict). Commit takes the *)
(* locks of the written keys in sorted order (insert_if_absent), checks     *)
(* each key's latest record against start_ts, writes the data, takes the    *)
(* commit_ts, validates a Serializable read set, writes the primary's       *)
(* record and drops its lock, then each secondary's. A commit that is       *)
(* refused rolls its keys back, the data, then the lock, and writes no      *)
(* record. Nothing in the crate resolves another transaction's lock.        *)
(*                                                                          *)
(* No commit takes a lock of the database, and none waits for another: a    *)
(* validation runs beside every other commit. Each transaction has a word   *)
(* the others find by the id in its lock (the active registry's entry):     *)
(* OPEN until it commits, STAMPING stored before it asks the oracle for its *)
(* commit_ts, then that commit_ts, and OPEN again when it fails. A          *)
(* validation that finds another transaction's lock on a key it read passes *)
(* over one whose word is OPEN or above its own commit_ts and fails on one  *)
(* below it. Where it finds STAMPING it asks the oracle itself and gives    *)
(* the holder that timestamp, which is above its own; the holder takes the  *)
(* one its word holds. A read does the same with its own timestamp, and     *)
(* waits where a validation fails.                                          *)
(*                                                                          *)
(* The embedder's parts of the crate are processes of their own: a caller   *)
(* of safe_read_ts (the in-flight writer registry, external-apply mode),    *)
(* and a garbage collector calling gc_writes and gc_data with a watermark   *)
(* from gc_watermark or one it computes soundly.                            *)
(*                                                                          *)
(* Every call into a kovan_map map is one step, as the hopscotch family     *)
(* proves it linearizable (proofs/tla/hopscotch); a walk of a map is two    *)
(* steps, its start and its end, and yields every entry present for its     *)
(* whole length and any of the entries present at some moment of it (that   *)
(* family's WalkExact). Each version-chain call (put_write,                 *)
(* get_latest_write, get_latest_commit, put_data, get_data, delete_data,    *)
(* gc_writes, gc_data) is one step, as Versions.tla checks of the lists     *)
(* they walk, the outer map's entry for the key being created once and      *)
(* never removed. A thread's own work between two shared steps is one step. *)
(* Values are the writing transaction's id; the setup transaction 0         *)
(* committed the keys in Seeded (start 1, commit 2).                        *)
(*                                                                          *)
(* `Mutation` puts back one wrong rule at a time; see README.md.            *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Keys,         \* the keys, integers in the order the code sorts their bytes
    Plan,         \* each transaction's [iso, ops, fin]: isolation, operations, commit or drop
    Seeded,       \* the keys transaction 0 committed before the others began
    ExtApply,     \* external-apply mode: the embedder registers each writer in flight
    Hz,           \* {} or the id of the embedder's safe_read_ts caller
    HzRounds,     \* the calls it makes
    SpinCap,      \* SPIN_CAP (40 in the code)
    ScanRetries,  \* SCAN_RETRIES (64 in the code)
    Gc,           \* {} or the id of the embedder's garbage collector
    GcRounds,     \* the passes it makes
    Watermark,    \* "registry": gc_watermark; "sound": any watermark no live reader is below;
                  \* "any": any watermark at all (min_active_ts_bounded, or the embedder's own)
    Foreign,      \* the transactions of another database instance over the same storage and oracle
    MayPanic,     \* the transactions a panic may unwind out of commit (PanicSpec)
    Mutation      \* "none", or one wrong rule put back

NONE == -1
\* u64::MAX, the bound of the records get_latest_write(key, u64::MAX) reads.
INF == 1000
\* The word of a transaction that has asked the oracle for its commit_ts and not stored it yet.
STAMPING == 999
NoRec == [ts |-> 0, st |-> 0, kind |-> "none"]
NoData == [st |-> 0, val |-> NONE]
Txns == DOMAIN Plan
AllTx == Txns \cup {0}
Iso(t) == Plan[t].iso
NOps(t) == Len(Plan[t].ops)
OpOf(t, j) == Plan[t].ops[j].op
OpK(t, j) == Plan[t].ops[j].key
Min2(a, b) == IF a < b THEN a ELSE b
Max2(a, b) == IF a > b THEN a ELSE b
MinOf(S) == CHOOSE x \in S : \A y \in S : x <= y
RECURSIVE Ascending(_)
Ascending(S) == IF S = {} THEN <<>> ELSE <<MinOf(S)>> \o Ascending(S \ {MinOf(S)})

\* The buffer `writes` before operation j: each key's last write or delete.
RECURSIVE Buf(_, _)
Buf(t, j) ==
    IF j = 1 THEN [k \in Keys |-> "none"]
    ELSE IF OpOf(t, j - 1) = "w" THEN [Buf(t, j - 1) EXCEPT ![OpK(t, j - 1)] = "put"]
    ELSE IF OpOf(t, j - 1) = "d" THEN [Buf(t, j - 1) EXCEPT ![OpK(t, j - 1)] = "del"]
    ELSE Buf(t, j - 1)
BufT == [t \in Txns |-> [j \in 1 .. NOps(t) + 1 |-> Buf(t, j)]]
FinalBuf == [t \in AllTx |->
                IF t = 0 THEN [k \in Keys |-> IF k \in Seeded THEN "put" ELSE "none"]
                ELSE BufT[t][NOps(t) + 1]]
WSet == [t \in AllTx |-> {k \in Keys : FinalBuf[t][k] # "none"}]
PutKeys(t) == {k \in Keys : FinalBuf[t][k] = "put"}
WIdx(t) == {j \in 1 .. NOps(t) : OpOf(t, j) \in {"w", "d"}}
\* primary_key: the first key written or deleted.
Primary == [t \in Txns |-> IF WIdx(t) = {} THEN 0 ELSE OpK(t, MinOf(WIdx(t)))]
FirstW == [t \in Txns |-> IF WIdx(t) = {} THEN 0 ELSE MinOf(WIdx(t))]
\* read_set (Serializable): every key read, from the buffer or not.
RSet == [t \in Txns |-> {OpK(t, j) : j \in {j \in 1 .. NOps(t) : OpOf(t, j) = "r"}}]
\* The transactions that validate.
Validators == {t \in Txns : Iso(t) = "SER" /\ WSet[t] # {} /\ RSet[t] # {}
                            /\ Plan[t].fin = "commit"}
\* The next operation that needs a shared step: a read of a key not in the buffer.
RECURSIVE NextS(_, _)
NextS(t, j) ==
    IF j > NOps(t) THEN j
    ELSE IF OpOf(t, j) = "r" /\ BufT[t][j][OpK(t, j)] = "none" THEN j
    ELSE NextS(t, j + 1)
NextT == [t \in Txns |-> [j \in 1 .. NOps(t) + 1 |-> NextS(t, j)]]

\* A key's records and its data, by timestamp: one put where there is one already takes its place.
Below(S, ts) == {r \in S : r.ts <= ts}
LatestWrite(S, ts) ==
    IF Below(S, ts) = {} THEN NoRec
    ELSE CHOOSE r \in Below(S, ts) : \A q \in Below(S, ts) : q.ts <= r.ts
\* get_latest_commit passes over Rollback records, which get_latest_write answers too. The crate
\* writes none, so the two answer alike here; what they do with one a storage still holds is
\* Versions.tla's.
LatestCommit(S, ts) == LatestWrite(S, ts)
PutRec(S, r) == {q \in S : q.ts # r.ts} \cup {r}
PutData(D, s, v) == {d \in D : d.st # s} \cup {[st |-> s, val |-> v]}
DataAt(D, s) == IF \E d \in D : d.st = s THEN (CHOOSE d \in D : d.st = s).val ELSE NONE
LatestData(D, ts) ==
    IF {d \in D : d.st <= ts} = {} THEN NoData
    ELSE CHOOSE d \in D : d.st <= ts /\ \A e \in D : e.st <= ts => e.st <= d.st
\* giveup_answers_none: the code before this fix: a read whose backoff gives up answers None, as
\* for a key that holds no value (GiveUpSound).
MutGiveUpNone == Mutation = "giveup_answers_none"
\* gc_keeps_latest_data: gc_data keeps the latest data at or below the watermark, a prewrite's
\* too, and drops the committed data under it (VersionData).
MutGcData == Mutation = "gc_keeps_latest_data"
\* read_ignores_floor: the code before this fix: a read that finds no commit at or below its
\* timestamp answers None, whatever a collection took (SnapshotRead).
MutReadNoFloor == Mutation = "read_ignores_floor"
\* register_after_ts: begin takes start_ts, then registers it (WatermarkSound).
MutRegAfter == Mutation = "register_after_ts"
\* walk_only: the watermark is min_active_ts's walk alone, with no bound taken before it, and no
\* pass on an empty registry (WatermarkSound).
MutWalkOnly == Mutation = "walk_only"
\* unregister_first: commit unregisters at its start and Drop before its rollback: a lock's holder
\* has no word while its lock is there, and a validation takes the lock for one of another database
\* (OneCommits). The GC passes alone do not tell it apart (MV_inert_unregister_first).
MutUnregFirst == Mutation = "unregister_first"

\* gc_writes and gc_data keep the latest commit at or below the watermark, and every record and
\* every data version at or above it.
GcWrites(S, w) ==
    LET keep == LatestCommit(S, w) IN IF keep = NoRec THEN S ELSE {r \in S : r.ts >= keep.ts}
GcData(D, S, w) ==
    IF MutGcData
    THEN LET keep == LatestData(D, w) IN IF keep = NoData THEN D ELSE {d \in D : d.st >= keep.st}
    ELSE LET keep == LatestCommit(S, w) IN IF keep = NoRec THEN D ELSE {d \in D : d.st >= keep.st}
MinOpt(a, b) == IF a = NONE THEN b ELSE IF b = NONE THEN a ELSE Min2(a, b)

\* oracle_load_store: get_timestamp as a load and a store instead of a fetch-add, at begin
\* (TsIncreasing).
MutOracle == Mutation = "oracle_load_store"
\* read_ignores_lock: a read goes to the write column without looking at the key's lock
\* (SnapshotRead).
MutIgnoreLock == Mutation = "read_ignores_lock"
\* read_records_first: read_at looks at the write column and only then at the key's lock, so a
\* commit that writes its record and lets its lock go between the two looks is missed
\* (SnapshotRead). What follows a wait is in its order: ho stays set from the wait on.
MutReadRecFirst == Mutation = "read_records_first"
\* read_data_column: a read answers the latest data at or below its timestamp, without the
\* write column (NoDirtyRead).
MutDataColumn == Mutation = "read_data_column"
\* skip_newer_commit: pass 2 passes over a record at or after start_ts (FirstCommitterWins).
MutSkipNewer == Mutation = "skip_newer_commit"
\* check_before_lock: pass 2 (the conflict check) runs before pass 1 (the locks)
\* (FirstCommitterWins).
MutCheckFirst == Mutation = "check_before_lock"
\* lock_get_then_insert: put_lock as a get, then an insert (FirstCommitterWins, PrimaryHeld).
MutLockSplit == Mutation = "lock_get_then_insert"
\* secondaries_first: commit writes the secondaries' records before the primary's
\* (PrimaryDecides).
MutSecFirst == Mutation = "secondaries_first"
\* validate_after_primary: the SSI validation runs after the primary committed (AllOrNothing).
MutLateCheck == Mutation = "validate_after_primary"
\* lock_not_looked_at: the validation looks at each key's records and not at its lock (SerialReads).
MutNoLockLook == Mutation = "lock_not_looked_at"
\* records_before_lock: it looks at a key's records first, then at its lock (SerialReads).
MutRecordsFirst == Mutation = "records_before_lock"
\* looks_before_ts: the validation runs before commit_ts is taken (SerialReads).
MutLooksFirst == Mutation = "looks_before_ts"
\* stamp_after_ts: no STAMPING before the oracle is asked, the word goes from OPEN to the commit_ts
\* after it was taken (SerialReads, and SnapshotRead: a read goes by the word too).
MutStampLate == Mutation = "stamp_after_ts"
\* stamping_passed_over: a validation passes over a holder that is taking its commit_ts and leaves
\* its word as it is (SerialReads).
MutPassStamping == Mutation = "stamping_passed_over"
\* given_ts_ignored: a transaction that was given a commit_ts uses the one it took itself
\* (SerialReads, SnapshotRead).
MutGivenIgnored == Mutation = "given_ts_ignored"
\* lost_race_passed_over: a validation whose compare-exchange on the holder's word fails passes
\* over it, without a look at the commit_ts that is there now (SerialReads).
MutLostRace == Mutation = "lost_race_passed_over"
\* undecided_passed_over: a validation passes over a lock whose holder has a smaller commit_ts and
\* has not written its primary's record yet (SerialReads).
MutPassUndecided == Mutation = "undecided_passed_over"
\* failed_word_kept: a transaction that fails its validation leaves its commit_ts in its word until
\* its locks are gone (RefusedForCause).
MutFailedKept == Mutation = "failed_word_kept"
\* undecided_waited_for: a validation looks again and again at the lock of a Serializable
\* transaction with a smaller commit_ts until that one is decided (CommitEnds; safe, and it ends when
\* every thread runs: MV_inert_undecided_waited_for).
MutWaitUndecided == Mutation = "undecided_waited_for"
\* wait_any_lock: it waits for the lock of any transaction that started before its commit_ts, with
\* no order between the two (Termination).
MutWaitAny == Mutation = "wait_any_lock"
\* age_rule: it waits for a younger transaction's lock and fails at once on an older one's
\* (OneCommits).
MutAgeRule == Mutation = "age_rule"
\* refuse_any_lock: it fails at once on any such lock (OneCommits).
MutRefuseAny == Mutation = "refuse_any_lock"
\* stamping_refused: it fails at once on a holder that is taking its commit_ts (OneCommits).
MutRefuseStamping == Mutation = "stamping_refused"
\* foreign_passed_over: it passes over a lock whose holder has no word, one of another database
\* instance over the same storage (SerialReads).
MutForeignPass == Mutation = "foreign_passed_over"
\* read_passes_stamping: a read passes over a holder that is taking its commit_ts and leaves its
\* word as it is (SnapshotRead).
MutReadPassStamping == Mutation = "read_passes_stamping"
\* own_lock_refused: it takes its own lock, on a key it read and wrote, for another's (OneCommits).
MutOwnLock == Mutation = "own_lock_refused"
\* one_look_at_records: it looks at the latest commit at or below its commit_ts only, which a
\* collection past that commit_ts may have dropped (SerialReads).
MutOneLook == Mutation = "one_look_at_records"
\* floor_ignored: where its second look finds no commit it passes the key, whatever the key's
\* floor says (SerialReads).
MutFloorIgnored == Mutation = "floor_ignored"
\* floor_before_look: it reads the key's floor before its second look (SerialReads).
MutFloorEarly == Mutation = "floor_before_look"
\* none_refused: it refuses a key whose second look finds no commit, whatever the floor, as it did
\* before the floor was asked (RefusedExactly).
MutNoneRefused == Mutation = "none_refused"
\* rollback_unlocks_first: rollback deletes the lock, then the data (HolderWrites, AddsNewest).
MutUnlockFirst == Mutation = "rollback_unlocks_first"
\* panic_leaves_locks: a panic inside commit leaves the transaction as it is (NoLeak).
MutPanicLeaves == Mutation = "panic_leaves_locks"
\* panic_rolls_back: Drop rolls back a transaction whose primary's record is there (AllOrNothing).
MutPanicBack == Mutation = "panic_rolls_back"
\* rollback_keeps_data: rollback leaves the key's data at start_ts (NoLeak).
MutKeepData == Mutation = "rollback_keeps_data"
\* rollback_deletes_range: rollback's delete_data drops every version at or below its start_ts
\* (VersionData).
MutRange == Mutation = "rollback_deletes_range"
\* secondary_keeps_lock: commit_secondaries writes a secondary's record and leaves its lock
\* (LocksReleased).
MutSecKeepsLock == Mutation = "secondary_keeps_lock"
\* ext_commit_unregisters: commit unregisters the writer in external-apply mode (SafeReadTs).
MutExtUnreg == Mutation = "ext_commit_unregisters"
\* cap_returns_now: past the spin cap safe_read_ts answers oracle_now (SafeReadTs).
MutCapNow == Mutation = "cap_returns_now"
\* read_waits: a read that meets a lock looks again until it is gone, never giving up
\* (ReadersEnd).
MutReadWaits == Mutation = "read_waits"
\* spin_unbounded: safe_read_ts spins while a writer is at or below oracle_now, with no cap
\* (ReadersEnd).
MutSpinForever == Mutation = "spin_unbounded"
\* epoch_ignored, a rule put back that no property tells apart (MV_inert_epoch_ignored, expected
\* to pass): register bumps the epoch before its insert, and min_ts trusts every pass without its
\* second epoch load.
MutNoEpoch == Mutation = "epoch_ignored"

(* --algorithm Mvcc
variables
    \* the oracle's counter; hiTs, the greatest timestamp it handed out
    clock = IF Seeded = {} THEN 0 ELSE 2,
    hiTs = IF Seeded = {} THEN 0 ELSE 2,
    \* CF_LOCK: the holder of each key's lock (0: none)
    lock = [k \in Keys |-> 0],
    \* CF_WRITE: each key's records [ts, st (the start_ts it names), kind]
    wr = [k \in Keys |-> IF k \in Seeded THEN {[ts |-> 2, st |-> 1, kind |-> "put"]} ELSE {}],
    \* CF_DATA: each key's data [st, val]
    data = [k \in Keys |-> IF k \in Seeded THEN {[st |-> 1, val |-> 0]} ELSE {}],
    startTs = [t \in AllTx |-> IF t = 0 THEN 1 ELSE 0],
    commitTs = [t \in AllTx |-> IF t = 0 /\ Seeded # {} THEN 2 ELSE 0],
    \* the read timestamp of a read in progress
    readTs = [t \in Txns |-> 0],
    \* the transactions whose primary record was written
    cdone = {},
    \* the instance's greatest timestamp taken (KovanMVCC::issued: begin, a ReadCommitted read,
    \* commit), and the value the registry holds for each transaction
    issued = IF Seeded = {} THEN 0 ELSE 2,
    regTs = [t \in Txns |-> 0],
    \* ActiveTxnRegistry, and the GC's walk of it: present throughout, present at some moment
    active = {}, gThru = {}, gEver = {},
    \* InflightWriteRegistry and its insert_epoch, and the safe_read_ts caller's walk of it
    inflight = {}, epoch = 0, hThru = {}, hEver = {},
    \* each transaction's word: 0 (OPEN), STAMPING, or its commit_ts (commitTs: the same once it is
    \* there, and kept when the word is OPEN again)
    stamp = [t \in Txns |-> 0],
    \* the timestamp a thread took for its word, or for another's, and has not stored yet
    taken = [t \in Txns |-> 0],
    \* the transactions refused after they took a commit_ts
    failed = {},
    \* the transactions a panic unwound
    unwound = {},
    \* each key's floor: the greatest commit_ts a collection kept with records under it to take
    flo = [k \in Keys |-> 0],
    \* the checks that failed
    errs = {};

define
    GcOn == Gc # {}
    GcWalking == \E g \in Gc : pc[g] = "GC1"
    HzWalking == \E x \in Hz : pc[x] = "HZ3"
    TsErr(v) == IF v <= hiTs THEN {"ts"} ELSE {}
    \* w's commit_ts: the one its word was given, or the one it has taken and not stored yet.
    CTs(w) == IF commitTs[w] # 0 THEN commitTs[w]
              ELSE IF w # 0 /\ pc[w] = "SW" THEN taken[w] ELSE 0
    \* A transaction that has a commit_ts and was not refused after it.
    Commits(w) == CTs(w) # 0 /\ w \notin failed
    \* The snapshot at r of key k: the value of the transaction with the greatest commit_ts at or
    \* before r among those that wrote k and were not refused (none: NONE); a Delete is NONE.
    CommittedIn(k, r) ==
        {w \in AllTx : Commits(w) /\ CTs(w) <= r /\ FinalBuf[w][k] # "none"}
    SnapVal(k, r) ==
        IF CommittedIn(k, r) = {} THEN NONE
        ELSE LET w == CHOOSE w \in CommittedIn(k, r) :
                          \A v \in CommittedIn(k, r) : CTs(v) <= CTs(w)
             IN IF FinalBuf[w][k] = "put" THEN w ELSE NONE
    \* SnapshotRead and NoDirtyRead at a read's answer.
    ReadErr(k, r, a) ==
        (IF a # SnapVal(k, r) THEN {"stale"} ELSE {})
            \cup (IF a # NONE /\ ~(Commits(a) /\ CTs(a) <= r) THEN {"dirty"} ELSE {})
    \* The bound of a validation: its commit_ts (looks_before_ts: none taken yet).
    Bound(t) == IF commitTs[t] = 0 THEN INF ELSE commitTs[t]
    \* The keys a validation looks at. It holds the lock of a key it wrote too, and its prewrite
    \* checked that key's records under the lock: the look finds its own lock and passes on, which
    \* changes nothing (own_lock_refused: it does not).
    LookAt(t) == IF MutOwnLock THEN RSet[t] ELSE RSet[t] \ WSet[t]
    \* The active registry holds w's word until w's commit or rollback is done (never, for a
    \* transaction of another database instance).
    Registered(w) ==
        w \notin Foreign /\ (IF GcOn THEN w \in active ELSE pc[w] \notin {"Done", "XA"})
    \* What the lock of w, which started before t's commit_ts, on a key t read means to t.
    Verdict(t, w) ==
        IF MutWaitAny THEN "again"
        ELSE IF MutRefuseAny \/ w = t THEN "refuse"
        ELSE IF MutAgeRule THEN (IF startTs[w] > startTs[t] THEN "again" ELSE "refuse")
        ELSE IF ~Registered(w) THEN "gone"
        ELSE IF stamp[w] = 0 \/ (taken[t] # 0 /\ MutLostRace) THEN "pass"
        ELSE IF stamp[w] = STAMPING
             THEN (IF MutRefuseStamping THEN "refuse"
                   ELSE IF MutPassStamping THEN "pass" ELSE "give")
        ELSE IF stamp[w] > Bound(t) \/ stamp[w] < startTs[t] THEN "pass"
        ELSE IF w \in Validators \ cdone /\ MutPassUndecided THEN "pass"
        ELSE IF w \in Validators \ cdone /\ MutWaitUndecided THEN "again"
        ELSE "fail"
    \* RefusedForCause at a SerializationFailure: another transaction has a commit_ts after t's
    \* start, was not refused so far, and writes a key t read.
    CauseErr(t) ==
        IF \E w \in Txns \ {t} : /\ Commits(w) /\ CTs(w) > startTs[t]
                                 /\ RSet[t] \cap WSet[w] # {}
        THEN {} ELSE {"cause"}
    \* RefusedExactly at a refusal by the records of key k: another transaction committed k after
    \* t's start_ts and at or below its commit_ts. Checked where no collection passes a transaction
    \* that validates: no collector, or the watermark of gc_watermark.
    ExactErr(t, k) ==
        IF GcOn /\ Watermark # "registry" THEN {}
        ELSE IF \E w \in AllTx \ {t} : /\ Commits(w) /\ CTs(w) > startTs[t]
                                        /\ CTs(w) <= Bound(t) /\ FinalBuf[w][k] # "none"
        THEN {} ELSE {"exact"}
    \* HolderWrites and AddsNewest at a change of key k's records or data by t: t holds the key's
    \* lock, and what it puts there at timestamp ts is newer than everything there.
    HoldErr(t, k) == IF lock[k] # t THEN {"holder"} ELSE {}
    RecErr(t, k, ts) ==
        HoldErr(t, k) \cup (IF \E r \in wr[k] : r.ts >= ts THEN {"older"} ELSE {})
    DataErr(t, k) ==
        HoldErr(t, k) \cup (IF \E d \in data[k] : d.st > startTs[t] THEN {"older"} ELSE {})
    \* A transaction that may still read, and the timestamp its reads need versions at. (GT and GW
    \* serve a validation too, which has no read_ts.)
    ReadPhase == {"BG2", "OP", "XR1", "XR2", "RO", "RL", "RH", "RW", "RD"}
    Live(t) == startTs[t] # 0
               /\ (pc[t] \in ReadPhase \/ (pc[t] \in {"GT", "GW"} /\ readTs[t] # 0))
    NeedTs(t) ==
        IF Iso(t) = "RC" THEN (IF readTs[t] # 0 THEN readTs[t] ELSE clock + 1) ELSE startTs[t]
    SoundMax == MinOf({NeedTs(t) : t \in {u \in Txns : Live(u)}} \cup {clock + 1})
    \* WatermarkSound at the GC's watermark.
    WmErr(w) == IF \E t \in Txns : Live(t) /\ w > NeedTs(t) THEN {"watermark"} ELSE {}
    MinStart(Y) == IF Y = {} THEN NONE ELSE MinOf({startTs[t] : t \in Y})
    MinReg(Y) == IF Y = {} THEN NONE ELSE MinOf({regTs[t] : t \in Y})
    \* SafeReadTs at safe_read_ts's answer: no writer with a commit_ts at or below it is still
    \* being applied (it has not returned from mark_txn_applied).
    HzErr(hv) ==
        IF \E w \in Txns : Commits(w) /\ CTs(w) <= hv /\ pc[w] # "Done"
        THEN {"horizon"} ELSE {}
end define;

\* ---------------------------------------------------------------- a transaction
process Tx \in Txns
variables i = 1, todo = <<>>, acq = <<>>, left = {}, rc = NoRec, ck = 0, ld = 0, ho = 0, fz = 0;
begin
BG0: \* begin_with_isolation: active_txns.enter(txn_id, its word), begun at issued, before start_ts
    \* is taken (register_after_ts: no such step)
    if GcOn /\ ~MutRegAfter then
        active := active \cup {self} || regTs[self] := issued
            || gEver := IF GcWalking THEN gEver \cup {self} ELSE gEver;
    end if;
BG1: \* start_ts = ts_oracle.get_timestamp(), the counter's fetch-add, and issued's fetch_max
    if MutOracle then
        ld := clock;
        goto BG1b;
    else
        startTs[self] := clock + 1 || clock := clock + 1 || hiTs := Max2(hiTs, clock + 1)
            || issued := Max2(issued, clock + 1) || errs := errs \cup TsErr(clock + 1);
        if GcOn then goto BG2; else goto OP; end if;
    end if;
BG1b: \* (oracle_load_store) the store of the value loaded, plus one
    startTs[self] := ld + 1 || clock := ld + 1 || hiTs := Max2(hiTs, ld + 1)
        || issued := Max2(issued, ld + 1) || errs := errs \cup TsErr(ld + 1);
    ld := 0;
    if GcOn then goto BG2; else goto OP; end if;
BG2: \* the word's begun: start_ts in the place of issued (register_after_ts: the entry inserted)
    active := active \cup {self} || regTs[self] := startTs[self]
        || gEver := IF GcWalking THEN gEver \cup {self} ELSE gEver;
OP: \* the thread's own work up to its next shared step: the buffered writes and deletes, the
    \* reads of keys in the buffer (writes.get); then the next read, or the end
    with j = NextT[self][i] do
        i := j;
        if ExtApply /\ FirstW[self] # 0 /\ FirstW[self] < j /\ self \notin inflight then
            goto XR1;
        elsif j <= NOps(self) then
            if Iso(self) = "RC" then
                goto RO;
            else
                readTs[self] := startTs[self];
                goto RL;
            end if;
        elsif Plan[self].fin = "drop" then
            if GcOn /\ MutUnregFirst then goto DR1;
            elsif self \in inflight then goto DR2;
            elsif GcOn then goto DR1;
            else goto Done;
            end if;
        elsif GcOn then
            goto CM0;
        elsif WSet[self] = {} then
            goto Done;
        elsif MutCheckFirst then
            todo := Ascending(WSet[self]);
            goto PC;
        else
            todo := Ascending(WSet[self]);
            goto PL;
        end if;
    end with;
XR1: \* the embedder registers the writer at its first write: inflight_writes.register's insert
    if MutNoEpoch then
        epoch := epoch + 1;
    else
        inflight := inflight \cup {self} || hEver := IF HzWalking THEN hEver \cup {self} ELSE hEver;
    end if;
XR2: \* register's insert_epoch.fetch_add(1), after the insert
    if MutNoEpoch then
        inflight := inflight \cup {self} || hEver := IF HzWalking THEN hEver \cup {self} ELSE hEver;
    else
        epoch := epoch + 1;
    end if;
    goto OP;

\* ---------------------------------------------------------------- read
RO: \* ReadCommitted: read_ts = ts_oracle.get_timestamp()
    readTs[self] := clock + 1 || clock := clock + 1 || hiTs := Max2(hiTs, clock + 1)
        || issued := Max2(issued, clock + 1) || errs := errs \cup TsErr(clock + 1);
RL: \* storage.read_at's look at the key's lock, and after each wait wait_for's get_lock: a
    \* lock of a transaction that started at or before read_ts (read_records_first: the records
    \* first, RK)
    with hd = lock[OpK(self, i)] do
        if hd # 0 /\ startTs[hd] <= readTs[self] /\ ~MutIgnoreLock
           /\ ~(MutReadRecFirst /\ ho = 0) then
            ho := hd;
            goto RH;
        else
            goto RW;
        end if;
    end with;
RH: \* active_txns.stamp_of(lock.txn_id), the holder's word: a transaction that has not asked for
    \* its commit_ts once read_ts was taken commits above it, if it commits; one that is asking is
    \* given one. One with a commit_ts at or below read_ts, or with no word, is waited for
    if Registered(ho) /\ stamp[ho] = STAMPING /\ ~MutReadPassStamping then
        goto GT;
    elsif Registered(ho) /\ (stamp[ho] = 0 \/ stamp[ho] > readTs[self]) then
        ho := IF MutReadRecFirst THEN ho ELSE 0;
        goto RW;
    else
        either
            \* BackoffAction::Yield or Retry: look again
            ho := IF MutReadRecFirst THEN ho ELSE 0;
            goto RL;
        or
            await ~MutReadWaits;
            \* BackoffAction::Abort: Err(LockConflict), no answer (giveup_answers_none: None, the
            \* answer for a key that holds no value)
            errs := errs \cup (IF MutGiveUpNone /\ SnapVal(OpK(self, i), readTs[self]) # NONE
                               THEN {"giveup"} ELSE {});
            ho := 0;
            i := i + 1;
            readTs[self] := 0;
            goto OP;
        end either;
    end if;
RW: \* read_at's, and after a wait read_committed's, walk of the key's chain: the latest Put or
    \* Delete record at or before read_ts
    with k = OpK(self, i), r = LatestCommit(wr[k], readTs[self]) do
        if MutReadRecFirst /\ ho = 0 then
            rc := r;
            goto RK;
        elsif MutDataColumn then
            errs := errs \cup ReadErr(k, readTs[self], LatestData(data[k], readTs[self]).val);
            i := i + 1;
            readTs[self] := 0;
            goto OP;
        elsif r.kind = "put" then
            rc := r;
            goto RD;
        elsif r = NoRec /\ flo[k] # 0 /\ ~MutReadNoFloor then
            \* no commit there and the key's floor above 0, loaded after the walk: a collection
            \* took records of the key. The read answers Err(StorageError), which no collection
            \* at a watermark that waits for it brings about
            errs := errs \cup (IF Watermark = "any" THEN {} ELSE {"told"});
            i := i + 1;
            readTs[self] := 0;
            ho := 0;
            goto OP;
        else
            errs := errs \cup ReadErr(k, readTs[self], NONE);
            i := i + 1;
            readTs[self] := 0;
            ho := 0;
            goto OP;
        end if;
    end with;
RK: \* read_records_first only: the key's lock, looked at after the records. With one the read
    \* waits and looks at both again; without one it answers what it found before
    with k = OpK(self, i), hd = lock[OpK(self, i)] do
        if hd # 0 /\ startTs[hd] <= readTs[self] then
            ho := hd;
            rc := NoRec;
            goto RH;
        elsif rc.kind = "put" then
            goto RD;
        else
            errs := errs \cup ReadErr(k, readTs[self], NONE);
            i := i + 1;
            readTs[self] := 0;
            rc := NoRec;
            goto OP;
        end if;
    end with;
RD: \* the value beside the record, in the same walk: the data at the record's start_ts
    with k = OpK(self, i), v = DataAt(data[k], rc.st) do
        if v = NONE then
            \* the data is gone: the read answers Err(StorageError). A collection that does not
            \* wait for the read brings that about too: gc_data keeps the data of the commit it
            \* finds, which can be a newer one than gc_writes kept, put between the two
            errs := errs \cup (IF SnapVal(k, readTs[self]) # NONE /\ Watermark # "any"
                               THEN {"lost"} ELSE {});
        else
            errs := errs \cup ReadErr(k, readTs[self], v);
        end if;
        i := i + 1;
        readTs[self] := 0;
        rc := NoRec;
        ho := 0;
        goto OP;
    end with;

\* ---------------------------------------------------------------- end: drop
DR1: \* Drop of a Txn whose commit never ran: active_txns.unregister(txn_id), after DR2
     \* (unregister_first: before it)
    active := active \ {self} || gThru := gThru \ {self};
    if MutUnregFirst /\ self \in inflight then goto DR2; else goto Done; end if;
DR2: \* its inflight_writes.unregister (it holds no lock and has put no data)
    inflight := inflight \ {self} || hThru := hThru \ {self};
    if GcOn /\ ~MutUnregFirst then goto DR1; else goto Done; end if;

\* ---------------------------------------------------------------- end: commit
CM0: \* commit(): end = Committing (unregister_first: active_txns.unregister(txn_id) here, not at
     \* the commit's end, UR)
    if MutUnregFirst then active := active \ {self} || gThru := gThru \ {self}; end if;
    if WSet[self] = {} then
        goto UR;
    elsif MutCheckFirst then
        todo := Ascending(WSet[self]);
        goto PC;
    else
        todo := Ascending(WSet[self]);
        goto PL;
    end if;
PL: \* prewrite pass 1: storage.put_lock(key), locks.insert_if_absent, keys sorted
    with k = Head(todo) do
        if lock[k] # 0 /\ lock[k] # self then
            \* LockConflict: release the locks taken so far
            todo := <<>>;
            if acq # <<>> then
                goto PF;
            else
                acq := <<>>;
                if self \in inflight then goto RBP; else goto UR; end if;
            end if;
        elsif MutLockSplit then
            goto PL2;
        else
            \* acquired (a lock of its own is overwritten: unreachable, a key is locked once)
            lock[k] := self;
            if Len(todo) > 1 then
                acq := Append(acq, k);
                todo := Tail(todo);
                goto PL;
            elsif ~MutCheckFirst then
                acq := Append(acq, k);
                todo := Ascending(WSet[self]);
                goto PC;
            elsif PutKeys(self) # {} then
                todo := Ascending(PutKeys(self));
                acq := <<>>;
                goto PD;
            else
                todo := <<>>;
                acq := <<>>;
                goto ST;
            end if;
        end if;
    end with;
PL2: \* (lock_get_then_insert) the insert, after the get found no other lock
    with k = Head(todo) do
        lock[k] := self;
        acq := Append(acq, k);
        if Len(todo) > 1 then
            todo := Tail(todo);
            goto PL;
        else
            todo := Ascending(WSet[self]);
            goto PC;
        end if;
    end with;
PF: \* the failed prewrite's storage.delete_lock of each lock taken, in the order taken
    lock[Head(acq)] := 0;
    if Len(acq) > 1 then
        acq := Tail(acq);
        goto PF;
    else
        acq := <<>>;
        if self \in inflight then goto RBP; else goto UR; end if;
    end if;
RBP: \* a failed prewrite's inflight_writes.unregister (its locks are gone, and it put no data)
    inflight := inflight \ {self} || hThru := hThru \ {self};
    goto UR;
PC: \* prewrite pass 2: storage.get_latest_write(key, u64::MAX) against start_ts
    with k = Head(todo), r = LatestWrite(wr[k], INF) do
        if r.ts >= startTs[self] /\ ~MutSkipNewer then
            \* WriteConflict (RollbackRecord, for a Rollback record): release the locks taken
            todo := <<>>;
            if acq # <<>> then
                goto PF;
            else
                acq := <<>>;
                if self \in inflight then goto RBP; else goto UR; end if;
            end if;
        elsif Len(todo) > 1 then
            todo := Tail(todo);
            goto PC;
        elsif MutCheckFirst then
            todo := Ascending(WSet[self]);
            goto PL;
        elsif PutKeys(self) # {} then
            todo := Ascending(PutKeys(self));
            acq := <<>>;
            goto PD;
        elsif MutLooksFirst /\ self \in Validators /\ LookAt(self) # {} then
            todo := <<>>;
            acq := <<>>;
            left := LookAt(self);
            goto SK;
        else
            todo := <<>>;
            acq := <<>>;
            goto ST;
        end if;
    end with;
PD: \* prewrite pass 3: storage.put_data(key, start_ts, value) for each Put
    with k = Head(todo) do
        errs := errs \cup DataErr(self, k);
        data[k] := PutData(data[k], startTs[self], self);
        if Len(todo) > 1 then
            todo := Tail(todo);
            goto PD;
        elsif MutLooksFirst /\ self \in Validators /\ LookAt(self) # {} then
            todo := <<>>;
            left := LookAt(self);
            goto SK;
        else
            todo := <<>>;
            goto ST;
        end if;
    end with;
ST: \* the word: STAMPING, before the oracle is asked (stamp_after_ts: no such store)
    if ~MutStampLate then stamp[self] := STAMPING; end if;
CT: \* take_timestamp(): the oracle's fetch-add and issued's fetch_max
    taken[self] := clock + 1 || clock := clock + 1 || hiTs := Max2(hiTs, clock + 1)
        || issued := Max2(issued, clock + 1) || errs := errs \cup TsErr(clock + 1);
SW: \* the word's compare-exchange from STAMPING to that timestamp; where it fails, a validation (or
    \* a read) gave the word a commit_ts, and that one is taken (given_ts_ignored: it is not)
    if stamp[self] = STAMPING \/ MutStampLate \/ MutGivenIgnored then
        stamp[self] := taken[self] || commitTs[self] := taken[self];
    end if;
    taken[self] := 0;
    if self \in Validators /\ LookAt(self) # {} /\ ~MutLateCheck /\ ~MutLooksFirst then
        left := LookAt(self);
        goto SK;
    elsif MutSecFirst /\ WSet[self] \ {Primary[self]} # {} then
        left := WSet[self] \ {Primary[self]};
        goto CS1;
    else
        goto CP1;
    end if;

\* ---------------------------------------------------------------- the validation of a read set
SK: \* storage.get_lock(key), for each key of the read set in its order (records_before_lock: the
    \* records first; lock_not_looked_at: the records alone)
    with k \in IF ck # 0 THEN {ck} ELSE left, hd = lock[k] do
        if MutRecordsFirst /\ ck = 0 then
            ck := k;
            goto SR;
        elsif hd = 0 \/ startTs[hd] > Bound(self) \/ MutNoLockLook then
            \* no lock, or one of a transaction that began after commit_ts was taken: the records
            if ~MutRecordsFirst then
                ck := k;
                goto SR;
            elsif left # {k} then
                left := left \ {k};
                ck := 0;
                goto SK;
            else
                left := {};
                ck := 0;
                goto CP1;
            end if;
        else
            ck := k;
            ho := hd;
        end if;
    end with;
SH: \* active_txns.stamp_of(lock.txn_id): the word of the lock's holder, and what it means (Verdict)
    with v = Verdict(self, ho) do
        if v = "give" then
            goto GT;
        elsif v = "gone" then
            goto SG;
        elsif v = "again" then
            ho := 0;
            goto SK;
        elsif v = "pass" then
            ho := 0;
            taken[self] := 0;
            if ~MutRecordsFirst then
                goto SR;
            elsif left # {ck} then
                left := left \ {ck};
                ck := 0;
                goto SK;
            else
                left := {};
                ck := 0;
                goto CP1;
            end if;
        else
            \* SerializationFailure: the holder's commit_ts is between start_ts and commit_ts
            if v = "fail" then errs := errs \cup CauseErr(self); end if;
            ho := 0;
            goto SA;
        end if;
    end with;
SG: \* storage.get_lock(key) again: the holder has no word. One of this database ended, its locks
    \* released before its word went, and whoever locked the key since commits after commit_ts; a lock
    \* still there is not this database's: LockConflict
    if lock[ck] = ho /\ ~MutForeignPass then
        ho := 0;
        goto SA;
    else
        ho := 0;
        if ~MutRecordsFirst then
            goto SR;
        elsif left # {ck} then
            left := left \ {ck};
            ck := 0;
            goto SK;
        else
            left := {};
            ck := 0;
            goto CP1;
        end if;
    end if;
GT: \* the holder is asking for its commit_ts: take_timestamp() in its place, above this
    \* transaction's commit_ts (or read_ts)
    taken[self] := clock + 1 || clock := clock + 1 || hiTs := Max2(hiTs, clock + 1)
        || issued := Max2(issued, clock + 1) || errs := errs \cup TsErr(clock + 1);
GW: \* the compare-exchange of the holder's word from STAMPING to it; then the word again, which
    \* holds a commit_ts now, or OPEN if its transaction failed since (the code goes by what the
    \* compare-exchange answered: this look, made at once)
    if stamp[ho] = STAMPING then
        stamp[ho] := taken[self] || commitTs[ho] := taken[self];
        taken[self] := 0;
    elsif ~MutLostRace then
        taken[self] := 0;
    end if;
    if readTs[self] # 0 then goto RH; else goto SH; end if;
SR: \* storage.get_latest_commit(key, u64::MAX): a commit after start_ts and before commit_ts fails
    \* the validation. Under a commit after commit_ts it looks again, at get_latest_commit(key,
    \* commit_ts) (ld 1): one after start_ts fails it, and none at all sends it to the key's floor
    \* (SF), which a floor of 0 comes back from with the key good (ld 2). (one_look_at_records: the
    \* second look alone, none taken for no commit; floor_before_look: the floor read here, at the
    \* first look)
    with b = IF ld # 0 \/ MutOneLook THEN Bound(self) ELSE INF,
         r = IF ld = 2 THEN NoRec ELSE LatestCommit(wr[ck], b) do
        if r.ts > Bound(self) then
            ld := 1;
            fz := IF MutFloorEarly THEN flo[ck] ELSE 0;
            goto SR;
        elsif ld = 1 /\ r = NoRec then
            goto SF;
        elsif r.ts > startTs[self] then
            \* SerializationFailure
            errs := errs \cup CauseErr(self) \cup ExactErr(self, ck);
            ld := 0;
            fz := 0;
            goto SA;
        elsif MutRecordsFirst then
            ld := 0;
            fz := 0;
            goto SK;
        elsif left # {ck} then
            left := left \ {ck};
            ck := 0;
            ld := 0;
            fz := 0;
            goto SK;
        else
            ck := 0;
            ld := 0;
            fz := 0;
            if MutLooksFirst then
                left := {};
                goto ST;
            elsif ~MutLateCheck then
                left := {};
                goto CP1;
            elsif WSet[self] \ {Primary[self]} # {} then
                left := WSet[self] \ {Primary[self]};
                goto CS1;
            else
                left := {};
                goto UR;
            end if;
        end if;
    end with;
SF: \* storage.gc_floor(key), after the second look found no commit at or below commit_ts: 0 while
    \* no collection took a record of the key, which then had none there, and the key is good.
    \* Under another floor the records do not say, and the validation fails. (floor_ignored: it
    \* passes; none_refused: it fails whatever the floor)
    if ((IF MutFloorEarly THEN fz ELSE flo[ck]) # 0 \/ MutNoneRefused) /\ ~MutFloorIgnored then
        \* SerializationFailure
        errs := errs \cup CauseErr(self) \cup ExactErr(self, ck);
        ld := 0;
        fz := 0;
        goto SA;
    else
        ld := 2;
        goto SR;
    end if;
SA: \* the commit is refused: its word is OPEN again (failed_word_kept: it is not), then the
    \* rollback
    failed := failed \cup {self};
    if ~MutFailedKept then stamp[self] := 0; end if;
    ck := 0;
    if ExtApply then left := {}; goto RB0; else left := WSet[self]; goto RB1; end if;

\* ---------------------------------------------------------------- the commit itself
CP1: \* commit_primary: storage.get_lock(primary), which must be this transaction's
    if lock[Primary[self]] # self then
        \* PrimaryLockMissing or PrimaryLockMismatch: the commit is refused
        errs := errs \cup {"primary"};
        goto SA;
    end if;
CP2: \* storage.put_write(primary, commit_ts, its start_ts and kind): the transaction commits
    errs := errs \cup RecErr(self, Primary[self], commitTs[self]);
    wr[Primary[self]] := PutRec(wr[Primary[self]],
                                [ts |-> commitTs[self], st |-> startTs[self],
                                 kind |-> FinalBuf[self][Primary[self]]])
        || cdone := cdone \cup {self};
CP3: \* storage.delete_lock(primary)
    lock[Primary[self]] := 0;
    if MutLateCheck /\ self \in Validators /\ LookAt(self) # {} then
        left := LookAt(self);
        goto SK;
    elsif ~MutSecFirst /\ WSet[self] \ {Primary[self]} # {} then
        left := WSet[self] \ {Primary[self]};
        goto CS1;
    elsif MutExtUnreg /\ self \in inflight then
        goto CE;
    elsif ExtApply then
        goto URX;
    else
        goto UR;
    end if;
CS1: \* commit_secondaries, in the buffer's order: storage.put_write(key, commit_ts, ...)
    with k \in left do
        errs := errs \cup RecErr(self, k, commitTs[self]);
        wr[k] := PutRec(wr[k], [ts |-> commitTs[self], st |-> startTs[self],
                                kind |-> FinalBuf[self][k]]);
        ck := k;
    end with;
CS2: \* storage.get_lock(key): the lock is cleaned up if it is still this transaction's
    if lock[ck] = self /\ ~MutSecKeepsLock then
        goto CS3;
    else
        left := left \ {ck};
        ck := 0;
        if left # {} then goto CS1;
        elsif MutSecFirst then goto CP1;
        elsif MutExtUnreg /\ self \in inflight then goto CE;
        elsif ExtApply then goto URX;
        else goto UR;
        end if;
    end if;
CS3: \* storage.delete_lock(key)
    lock[ck] := 0;
    left := left \ {ck};
    ck := 0;
    if left # {} then goto CS1;
    elsif MutSecFirst then goto CP1;
    elsif MutExtUnreg /\ self \in inflight then goto CE;
    elsif ExtApply then goto URX;
    else goto UR;
    end if;
CE: \* commit's end: inflight_writes.unregister when not external-apply (only
    \* ext_commit_unregisters reaches it with a writer registered)
    inflight := inflight \ {self} || hThru := hThru \ {self};
    if ExtApply then goto URX; else goto UR; end if;
XA: \* the embedder applies the writes, then mark_txn_applied(txn_id): inflight_writes.unregister
    inflight := inflight \ {self} || hThru := hThru \ {self};
    goto Done;

\* ---------------------------------------------------------------- rollback
UR: \* commit's end, or its rollback's: active_txns.unregister(txn_id), once its data is committed or
    \* rolled back (unregister_first: done at CM0)
    if ~MutUnregFirst then active := active \ {self} || gThru := gThru \ {self}; end if;
    goto Done;
URX: \* the same, then the embedder's apply
    if ~MutUnregFirst then active := active \ {self} || gThru := gThru \ {self}; end if;
    goto XA;

RB0: \* the refused commit's inflight_writes.unregister (a step only in external-apply mode: no
     \* other writer is registered)
    inflight := inflight \ {self} || hThru := hThru \ {self};
    left := WSet[self];
RB1: \* storage.get_lock(key), for each key of the buffer in its order
    with k \in left do
        if lock[k] = self then
            ck := k;
            if MutUnlockFirst \/ MutKeepData then goto RB4; end if;
        else
            left := left \ {k};
            if left # {} then goto RB1; else goto UR; end if;
        end if;
    end with;
RB2: \* storage.delete_data(key, start_ts) of a Put, under the lock (a key it deletes has no data of
     \* its own, and the step changes nothing)
    errs := errs \cup DataErr(self, ck);
    data[ck] := IF MutRange THEN {d \in data[ck] : d.st > startTs[self]}
                ELSE {d \in data[ck] : d.st # startTs[self]};
    if MutUnlockFirst then
        left := left \ {ck};
        ck := 0;
        if left # {} then goto RB1; else goto UR; end if;
    end if;
RB4: \* storage.delete_lock(key), last: the changes of a key's versions are all its lock holder's
    lock[ck] := 0;
    if MutUnlockFirst then
        goto RB2;
    else
        left := left \ {ck};
        ck := 0;
        if left # {} then goto RB1; else goto UR; end if;
    end if;

\* ---------------------------------------------------------------- a panic inside commit (PanicSpec)
PX: \* Drop, as the panic unwinds: the primary's record decides. With it the rest of the commit is
    \* done; without it the transaction is rolled back
    todo := <<>> || acq := <<>> || ho := 0 || ck := 0 || ld := 0 || fz := 0 || taken[self] := 0;
    if MutPanicLeaves then
        left := {};
        goto Done;
    elsif (\E r \in wr[Primary[self]] : r.ts = commitTs[self] /\ r.st = startTs[self])
          /\ ~MutPanicBack then
        left := WSet[self];
        goto FW1;
    else
        goto SA;
    end if;
FW1: \* storage.get_lock(key), for each key of the buffer: one whose lock is gone is done
    with k \in left do
        if lock[k] = self then
            ck := k;
        else
            left := left \ {k};
            if left # {} then goto FW1; else goto UR; end if;
        end if;
    end with;
FW2: \* storage.put_write(key, commit_ts, ...), unless the record is there
    if ~\E r \in wr[ck] : r.ts = commitTs[self] then
        errs := errs \cup RecErr(self, ck, commitTs[self]);
        wr[ck] := PutRec(wr[ck], [ts |-> commitTs[self], st |-> startTs[self],
                                  kind |-> FinalBuf[self][ck]]);
    end if;
FW3: \* storage.delete_lock(key)
    lock[ck] := 0;
    left := left \ {ck};
    ck := 0;
    if left # {} then goto FW1; else goto UR; end if;
end process;

\* ---------------------------------------------------------------- the embedder's safe_read_ts
process Horizon \in Hz
variables now = 0, att = 0, scans = 0, cons = NONE, bef = 0, mn = NONE, h = 0, rd = 0;
begin
HZ0: \* oracle_now = ts_oracle.get_timestamp(), then safe_read_ts(oracle_now)
    if rd >= HzRounds then
        now := 0;
        att := 0;
        h := 0;
        goto Done;
    else
        now := clock + 1 || clock := clock + 1 || hiTs := Max2(hiTs, clock + 1)
            || errs := errs \cup TsErr(clock + 1);
        att := 0;
        h := 0;
        rd := rd + 1;
    end if;
HZ1: \* min_ts: a pass loads insert_epoch
    bef := epoch;
HZ2: \* the pass's walk of the writers begins
    hThru := inflight || hEver := inflight;
HZ3: \* the walk ends: the least start_ts among the writers it yielded
    with Y \in {Y \in SUBSET hEver : hThru \subseteq Y} do
        mn := MinStart(Y);
    end with;
    hThru := {} || hEver := {};
HZ4: \* insert_epoch loaded again: a stable pass answers; an unstable one is merged into the
     \* least value seen, and after SCAN_RETRIES passes that answers
    if epoch # bef /\ ~MutNoEpoch /\ scans + 1 < ScanRetries then
        cons := MinOpt(cons, mn) || scans := scans + 1 || mn := NONE || bef := 0;
        goto HZ1;
    else
        with m = IF epoch = bef \/ MutNoEpoch THEN mn ELSE MinOpt(cons, mn) do
            cons := NONE || scans := 0 || mn := NONE || bef := 0;
            if m = NONE \/ m > now then
                \* no writer at or below oracle_now: the horizon is oracle_now
                h := now || errs := errs \cup HzErr(now);
                goto HZ0;
            elsif att >= SpinCap /\ ~MutSpinForever then
                \* past the spin cap: strictly below the oldest writer (saturating_sub)
                with hv = IF MutCapNow THEN now ELSE Min2(now, Max2(m - 1, 0)) do
                    h := hv || errs := errs \cup HzErr(hv);
                end with;
                goto HZ0;
            else
                \* the TTAS spin: the PAUSE loop, then min_ts again
                att := IF MutSpinForever THEN att ELSE att + 1;
                goto HZ1;
            end if;
        end with;
    end if;
end process;

\* ---------------------------------------------------------------- the embedder's GC
process Collector \in Gc
variables wm = 0, gk = <<>>, gr = 0, bnd = 0;
begin
GC0: \* a pass: gc_watermark(): issued loaded as the bound, then min_active_ts's walk of the
     \* registry; or a watermark the embedder computes soundly
    if gr >= GcRounds then
        goto Done;
    elsif Watermark \in {"sound", "any"} then
        with w \in 1 .. (IF Watermark = "any" THEN clock + 1 ELSE SoundMax) do wm := w; end with;
        gk := Ascending(Keys);
        gr := gr + 1;
        goto GC2;
    else
        bnd := issued || gThru := active || gEver := active;
    end if;
GC1: \* the walk ends: the watermark is the least value among the transactions it yielded, at
     \* most the bound (walk_only: the least alone, and no pass on an empty registry)
    with Y \in {Y \in SUBSET gEver : gThru \subseteq Y},
         w = IF MutWalkOnly THEN MinReg(Y) ELSE MinOpt(MinReg(Y), bnd) do
        gThru := {} || gEver := {} || bnd := 0;
        gr := gr + 1;
        if w = NONE then
            goto GC0;
        else
            wm := w || errs := errs \cup WmErr(w);
            gk := Ascending(Keys);
            goto GC2;
        end if;
    end with;
GC2: \* storage.gc_writes(key, watermark), or the key passed over
    with k = Head(gk) do
        either
            \* the floor before the cut, where there is anything to cut
            wr[k] := GcWrites(wr[k], wm)
                || flo[k] := IF GcWrites(wr[k], wm) = wr[k] THEN flo[k]
                             ELSE Max2(flo[k], LatestCommit(wr[k], wm).ts);
            goto GC3;
        or
            if Len(gk) > 1 then gk := Tail(gk); goto GC2;
            else gk := <<>>; wm := 0; goto GC0;
            end if;
        end either;
    end with;
GC3: \* storage.gc_data(key, watermark)
    with k = Head(gk) do
        data[k] := GcData(data[k], wr[k], wm);
        if Len(gk) > 1 then gk := Tail(gk); goto GC2;
        else gk := <<>>; wm := 0; goto GC0;
        end if;
    end with;
end process;
end algorithm; *)
\* BEGIN TRANSLATION (chksum(pcal) = "972c0454" /\ chksum(tla) = "c510de68")
VARIABLES clock, hiTs, lock, wr, data, startTs, commitTs, readTs, cdone, 
          issued, regTs, active, gThru, gEver, inflight, epoch, hThru, hEver, 
          stamp, taken, failed, unwound, flo, errs, pc

(* define statement *)
GcOn == Gc # {}
GcWalking == \E g \in Gc : pc[g] = "GC1"
HzWalking == \E x \in Hz : pc[x] = "HZ3"
TsErr(v) == IF v <= hiTs THEN {"ts"} ELSE {}

CTs(w) == IF commitTs[w] # 0 THEN commitTs[w]
          ELSE IF w # 0 /\ pc[w] = "SW" THEN taken[w] ELSE 0

Commits(w) == CTs(w) # 0 /\ w \notin failed


CommittedIn(k, r) ==
    {w \in AllTx : Commits(w) /\ CTs(w) <= r /\ FinalBuf[w][k] # "none"}
SnapVal(k, r) ==
    IF CommittedIn(k, r) = {} THEN NONE
    ELSE LET w == CHOOSE w \in CommittedIn(k, r) :
                      \A v \in CommittedIn(k, r) : CTs(v) <= CTs(w)
         IN IF FinalBuf[w][k] = "put" THEN w ELSE NONE

ReadErr(k, r, a) ==
    (IF a # SnapVal(k, r) THEN {"stale"} ELSE {})
        \cup (IF a # NONE /\ ~(Commits(a) /\ CTs(a) <= r) THEN {"dirty"} ELSE {})

Bound(t) == IF commitTs[t] = 0 THEN INF ELSE commitTs[t]



LookAt(t) == IF MutOwnLock THEN RSet[t] ELSE RSet[t] \ WSet[t]


Registered(w) ==
    w \notin Foreign /\ (IF GcOn THEN w \in active ELSE pc[w] \notin {"Done", "XA"})

Verdict(t, w) ==
    IF MutWaitAny THEN "again"
    ELSE IF MutRefuseAny \/ w = t THEN "refuse"
    ELSE IF MutAgeRule THEN (IF startTs[w] > startTs[t] THEN "again" ELSE "refuse")
    ELSE IF ~Registered(w) THEN "gone"
    ELSE IF stamp[w] = 0 \/ (taken[t] # 0 /\ MutLostRace) THEN "pass"
    ELSE IF stamp[w] = STAMPING
         THEN (IF MutRefuseStamping THEN "refuse"
               ELSE IF MutPassStamping THEN "pass" ELSE "give")
    ELSE IF stamp[w] > Bound(t) \/ stamp[w] < startTs[t] THEN "pass"
    ELSE IF w \in Validators \ cdone /\ MutPassUndecided THEN "pass"
    ELSE IF w \in Validators \ cdone /\ MutWaitUndecided THEN "again"
    ELSE "fail"


CauseErr(t) ==
    IF \E w \in Txns \ {t} : /\ Commits(w) /\ CTs(w) > startTs[t]
                             /\ RSet[t] \cap WSet[w] # {}
    THEN {} ELSE {"cause"}



ExactErr(t, k) ==
    IF GcOn /\ Watermark # "registry" THEN {}
    ELSE IF \E w \in AllTx \ {t} : /\ Commits(w) /\ CTs(w) > startTs[t]
                                    /\ CTs(w) <= Bound(t) /\ FinalBuf[w][k] # "none"
    THEN {} ELSE {"exact"}


HoldErr(t, k) == IF lock[k] # t THEN {"holder"} ELSE {}
RecErr(t, k, ts) ==
    HoldErr(t, k) \cup (IF \E r \in wr[k] : r.ts >= ts THEN {"older"} ELSE {})
DataErr(t, k) ==
    HoldErr(t, k) \cup (IF \E d \in data[k] : d.st > startTs[t] THEN {"older"} ELSE {})


ReadPhase == {"BG2", "OP", "XR1", "XR2", "RO", "RL", "RH", "RW", "RD"}
Live(t) == startTs[t] # 0
           /\ (pc[t] \in ReadPhase \/ (pc[t] \in {"GT", "GW"} /\ readTs[t] # 0))
NeedTs(t) ==
    IF Iso(t) = "RC" THEN (IF readTs[t] # 0 THEN readTs[t] ELSE clock + 1) ELSE startTs[t]
SoundMax == MinOf({NeedTs(t) : t \in {u \in Txns : Live(u)}} \cup {clock + 1})

WmErr(w) == IF \E t \in Txns : Live(t) /\ w > NeedTs(t) THEN {"watermark"} ELSE {}
MinStart(Y) == IF Y = {} THEN NONE ELSE MinOf({startTs[t] : t \in Y})
MinReg(Y) == IF Y = {} THEN NONE ELSE MinOf({regTs[t] : t \in Y})


HzErr(hv) ==
    IF \E w \in Txns : Commits(w) /\ CTs(w) <= hv /\ pc[w] # "Done"
    THEN {"horizon"} ELSE {}

VARIABLES i, todo, acq, left, rc, ck, ld, ho, fz, now, att, scans, cons, bef, 
          mn, h, rd, wm, gk, gr, bnd

vars == << clock, hiTs, lock, wr, data, startTs, commitTs, readTs, cdone, 
           issued, regTs, active, gThru, gEver, inflight, epoch, hThru, hEver, 
           stamp, taken, failed, unwound, flo, errs, pc, i, todo, acq, left, 
           rc, ck, ld, ho, fz, now, att, scans, cons, bef, mn, h, rd, wm, gk, 
           gr, bnd >>

ProcSet == (Txns) \cup (Hz) \cup (Gc)

Init == (* Global variables *)
        /\ clock = (IF Seeded = {} THEN 0 ELSE 2)
        /\ hiTs = (IF Seeded = {} THEN 0 ELSE 2)
        /\ lock = [k \in Keys |-> 0]
        /\ wr = [k \in Keys |-> IF k \in Seeded THEN {[ts |-> 2, st |-> 1, kind |-> "put"]} ELSE {}]
        /\ data = [k \in Keys |-> IF k \in Seeded THEN {[st |-> 1, val |-> 0]} ELSE {}]
        /\ startTs = [t \in AllTx |-> IF t = 0 THEN 1 ELSE 0]
        /\ commitTs = [t \in AllTx |-> IF t = 0 /\ Seeded # {} THEN 2 ELSE 0]
        /\ readTs = [t \in Txns |-> 0]
        /\ cdone = {}
        /\ issued = (IF Seeded = {} THEN 0 ELSE 2)
        /\ regTs = [t \in Txns |-> 0]
        /\ active = {}
        /\ gThru = {}
        /\ gEver = {}
        /\ inflight = {}
        /\ epoch = 0
        /\ hThru = {}
        /\ hEver = {}
        /\ stamp = [t \in Txns |-> 0]
        /\ taken = [t \in Txns |-> 0]
        /\ failed = {}
        /\ unwound = {}
        /\ flo = [k \in Keys |-> 0]
        /\ errs = {}
        (* Process Tx *)
        /\ i = [self \in Txns |-> 1]
        /\ todo = [self \in Txns |-> <<>>]
        /\ acq = [self \in Txns |-> <<>>]
        /\ left = [self \in Txns |-> {}]
        /\ rc = [self \in Txns |-> NoRec]
        /\ ck = [self \in Txns |-> 0]
        /\ ld = [self \in Txns |-> 0]
        /\ ho = [self \in Txns |-> 0]
        /\ fz = [self \in Txns |-> 0]
        (* Process Horizon *)
        /\ now = [self \in Hz |-> 0]
        /\ att = [self \in Hz |-> 0]
        /\ scans = [self \in Hz |-> 0]
        /\ cons = [self \in Hz |-> NONE]
        /\ bef = [self \in Hz |-> 0]
        /\ mn = [self \in Hz |-> NONE]
        /\ h = [self \in Hz |-> 0]
        /\ rd = [self \in Hz |-> 0]
        (* Process Collector *)
        /\ wm = [self \in Gc |-> 0]
        /\ gk = [self \in Gc |-> <<>>]
        /\ gr = [self \in Gc |-> 0]
        /\ bnd = [self \in Gc |-> 0]
        /\ pc = [self \in ProcSet |-> CASE self \in Txns -> "BG0"
                                        [] self \in Hz -> "HZ0"
                                        [] self \in Gc -> "GC0"]

BG0(self) == /\ pc[self] = "BG0"
             /\ IF GcOn /\ ~MutRegAfter
                   THEN /\ /\ active' = (active \cup {self})
                           /\ gEver' = (IF GcWalking THEN gEver \cup {self} ELSE gEver)
                           /\ regTs' = [regTs EXCEPT ![self] = issued]
                   ELSE /\ TRUE
                        /\ UNCHANGED << regTs, active, gEver >>
             /\ pc' = [pc EXCEPT ![self] = "BG1"]
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, gThru, inflight, epoch, 
                             hThru, hEver, stamp, taken, failed, unwound, flo, 
                             errs, i, todo, acq, left, rc, ck, ld, ho, fz, now, 
                             att, scans, cons, bef, mn, h, rd, wm, gk, gr, bnd >>

BG1(self) == /\ pc[self] = "BG1"
             /\ IF MutOracle
                   THEN /\ ld' = [ld EXCEPT ![self] = clock]
                        /\ pc' = [pc EXCEPT ![self] = "BG1b"]
                        /\ UNCHANGED << clock, hiTs, startTs, issued, errs >>
                   ELSE /\ /\ clock' = clock + 1
                           /\ errs' = (errs \cup TsErr(clock + 1))
                           /\ hiTs' = Max2(hiTs, clock + 1)
                           /\ issued' = Max2(issued, clock + 1)
                           /\ startTs' = [startTs EXCEPT ![self] = clock + 1]
                        /\ IF GcOn
                              THEN /\ pc' = [pc EXCEPT ![self] = "BG2"]
                              ELSE /\ pc' = [pc EXCEPT ![self] = "OP"]
                        /\ ld' = ld
             /\ UNCHANGED << lock, wr, data, commitTs, readTs, cdone, regTs, 
                             active, gThru, gEver, inflight, epoch, hThru, 
                             hEver, stamp, taken, failed, unwound, flo, i, 
                             todo, acq, left, rc, ck, ho, fz, now, att, scans, 
                             cons, bef, mn, h, rd, wm, gk, gr, bnd >>

BG1b(self) == /\ pc[self] = "BG1b"
              /\ /\ clock' = ld[self] + 1
                 /\ errs' = (errs \cup TsErr(ld[self] + 1))
                 /\ hiTs' = Max2(hiTs, ld[self] + 1)
                 /\ issued' = Max2(issued, ld[self] + 1)
                 /\ startTs' = [startTs EXCEPT ![self] = ld[self] + 1]
              /\ ld' = [ld EXCEPT ![self] = 0]
              /\ IF GcOn
                    THEN /\ pc' = [pc EXCEPT ![self] = "BG2"]
                    ELSE /\ pc' = [pc EXCEPT ![self] = "OP"]
              /\ UNCHANGED << lock, wr, data, commitTs, readTs, cdone, regTs, 
                              active, gThru, gEver, inflight, epoch, hThru, 
                              hEver, stamp, taken, failed, unwound, flo, i, 
                              todo, acq, left, rc, ck, ho, fz, now, att, scans, 
                              cons, bef, mn, h, rd, wm, gk, gr, bnd >>

BG2(self) == /\ pc[self] = "BG2"
             /\ /\ active' = (active \cup {self})
                /\ gEver' = (IF GcWalking THEN gEver \cup {self} ELSE gEver)
                /\ regTs' = [regTs EXCEPT ![self] = startTs[self]]
             /\ pc' = [pc EXCEPT ![self] = "OP"]
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, gThru, inflight, epoch, 
                             hThru, hEver, stamp, taken, failed, unwound, flo, 
                             errs, i, todo, acq, left, rc, ck, ld, ho, fz, now, 
                             att, scans, cons, bef, mn, h, rd, wm, gk, gr, bnd >>

OP(self) == /\ pc[self] = "OP"
            /\ LET j == NextT[self][i[self]] IN
                 /\ i' = [i EXCEPT ![self] = j]
                 /\ IF ExtApply /\ FirstW[self] # 0 /\ FirstW[self] < j /\ self \notin inflight
                       THEN /\ pc' = [pc EXCEPT ![self] = "XR1"]
                            /\ UNCHANGED << readTs, todo >>
                       ELSE /\ IF j <= NOps(self)
                                  THEN /\ IF Iso(self) = "RC"
                                             THEN /\ pc' = [pc EXCEPT ![self] = "RO"]
                                                  /\ UNCHANGED readTs
                                             ELSE /\ readTs' = [readTs EXCEPT ![self] = startTs[self]]
                                                  /\ pc' = [pc EXCEPT ![self] = "RL"]
                                       /\ todo' = todo
                                  ELSE /\ IF Plan[self].fin = "drop"
                                             THEN /\ IF GcOn /\ MutUnregFirst
                                                        THEN /\ pc' = [pc EXCEPT ![self] = "DR1"]
                                                        ELSE /\ IF self \in inflight
                                                                   THEN /\ pc' = [pc EXCEPT ![self] = "DR2"]
                                                                   ELSE /\ IF GcOn
                                                                              THEN /\ pc' = [pc EXCEPT ![self] = "DR1"]
                                                                              ELSE /\ pc' = [pc EXCEPT ![self] = "Done"]
                                                  /\ todo' = todo
                                             ELSE /\ IF GcOn
                                                        THEN /\ pc' = [pc EXCEPT ![self] = "CM0"]
                                                             /\ todo' = todo
                                                        ELSE /\ IF WSet[self] = {}
                                                                   THEN /\ pc' = [pc EXCEPT ![self] = "Done"]
                                                                        /\ todo' = todo
                                                                   ELSE /\ IF MutCheckFirst
                                                                              THEN /\ todo' = [todo EXCEPT ![self] = Ascending(WSet[self])]
                                                                                   /\ pc' = [pc EXCEPT ![self] = "PC"]
                                                                              ELSE /\ todo' = [todo EXCEPT ![self] = Ascending(WSet[self])]
                                                                                   /\ pc' = [pc EXCEPT ![self] = "PL"]
                                       /\ UNCHANGED readTs
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, taken, 
                            failed, unwound, flo, errs, acq, left, rc, ck, ld, 
                            ho, fz, now, att, scans, cons, bef, mn, h, rd, wm, 
                            gk, gr, bnd >>

XR1(self) == /\ pc[self] = "XR1"
             /\ IF MutNoEpoch
                   THEN /\ epoch' = epoch + 1
                        /\ UNCHANGED << inflight, hEver >>
                   ELSE /\ /\ hEver' = (IF HzWalking THEN hEver \cup {self} ELSE hEver)
                           /\ inflight' = (inflight \cup {self})
                        /\ epoch' = epoch
             /\ pc' = [pc EXCEPT ![self] = "XR2"]
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, hThru, stamp, taken, failed, unwound, flo, 
                             errs, i, todo, acq, left, rc, ck, ld, ho, fz, now, 
                             att, scans, cons, bef, mn, h, rd, wm, gk, gr, bnd >>

XR2(self) == /\ pc[self] = "XR2"
             /\ IF MutNoEpoch
                   THEN /\ /\ hEver' = (IF HzWalking THEN hEver \cup {self} ELSE hEver)
                           /\ inflight' = (inflight \cup {self})
                        /\ epoch' = epoch
                   ELSE /\ epoch' = epoch + 1
                        /\ UNCHANGED << inflight, hEver >>
             /\ pc' = [pc EXCEPT ![self] = "OP"]
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, hThru, stamp, taken, failed, unwound, flo, 
                             errs, i, todo, acq, left, rc, ck, ld, ho, fz, now, 
                             att, scans, cons, bef, mn, h, rd, wm, gk, gr, bnd >>

RO(self) == /\ pc[self] = "RO"
            /\ /\ clock' = clock + 1
               /\ errs' = (errs \cup TsErr(clock + 1))
               /\ hiTs' = Max2(hiTs, clock + 1)
               /\ issued' = Max2(issued, clock + 1)
               /\ readTs' = [readTs EXCEPT ![self] = clock + 1]
            /\ pc' = [pc EXCEPT ![self] = "RL"]
            /\ UNCHANGED << lock, wr, data, startTs, commitTs, cdone, regTs, 
                            active, gThru, gEver, inflight, epoch, hThru, 
                            hEver, stamp, taken, failed, unwound, flo, i, todo, 
                            acq, left, rc, ck, ld, ho, fz, now, att, scans, 
                            cons, bef, mn, h, rd, wm, gk, gr, bnd >>

RL(self) == /\ pc[self] = "RL"
            /\ LET hd == lock[OpK(self, i[self])] IN
                 IF hd # 0 /\ startTs[hd] <= readTs[self] /\ ~MutIgnoreLock
                    /\ ~(MutReadRecFirst /\ ho[self] = 0)
                    THEN /\ ho' = [ho EXCEPT ![self] = hd]
                         /\ pc' = [pc EXCEPT ![self] = "RH"]
                    ELSE /\ pc' = [pc EXCEPT ![self] = "RW"]
                         /\ ho' = ho
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            readTs, cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, taken, 
                            failed, unwound, flo, errs, i, todo, acq, left, rc, 
                            ck, ld, fz, now, att, scans, cons, bef, mn, h, rd, 
                            wm, gk, gr, bnd >>

RH(self) == /\ pc[self] = "RH"
            /\ IF Registered(ho[self]) /\ stamp[ho[self]] = STAMPING /\ ~MutReadPassStamping
                  THEN /\ pc' = [pc EXCEPT ![self] = "GT"]
                       /\ UNCHANGED << readTs, errs, i, ho >>
                  ELSE /\ IF Registered(ho[self]) /\ (stamp[ho[self]] = 0 \/ stamp[ho[self]] > readTs[self])
                             THEN /\ ho' = [ho EXCEPT ![self] = IF MutReadRecFirst THEN ho[self] ELSE 0]
                                  /\ pc' = [pc EXCEPT ![self] = "RW"]
                                  /\ UNCHANGED << readTs, errs, i >>
                             ELSE /\ \/ /\ ho' = [ho EXCEPT ![self] = IF MutReadRecFirst THEN ho[self] ELSE 0]
                                        /\ pc' = [pc EXCEPT ![self] = "RL"]
                                        /\ UNCHANGED <<readTs, errs, i>>
                                     \/ /\ ~MutReadWaits
                                        /\ errs' = (errs \cup (IF MutGiveUpNone /\ SnapVal(OpK(self, i[self]), readTs[self]) # NONE
                                                               THEN {"giveup"} ELSE {}))
                                        /\ ho' = [ho EXCEPT ![self] = 0]
                                        /\ i' = [i EXCEPT ![self] = i[self] + 1]
                                        /\ readTs' = [readTs EXCEPT ![self] = 0]
                                        /\ pc' = [pc EXCEPT ![self] = "OP"]
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, taken, 
                            failed, unwound, flo, todo, acq, left, rc, ck, ld, 
                            fz, now, att, scans, cons, bef, mn, h, rd, wm, gk, 
                            gr, bnd >>

RW(self) == /\ pc[self] = "RW"
            /\ LET k == OpK(self, i[self]) IN
                 LET r == LatestCommit(wr[k], readTs[self]) IN
                   IF MutReadRecFirst /\ ho[self] = 0
                      THEN /\ rc' = [rc EXCEPT ![self] = r]
                           /\ pc' = [pc EXCEPT ![self] = "RK"]
                           /\ UNCHANGED << readTs, errs, i, ho >>
                      ELSE /\ IF MutDataColumn
                                 THEN /\ errs' = (errs \cup ReadErr(k, readTs[self], LatestData(data[k], readTs[self]).val))
                                      /\ i' = [i EXCEPT ![self] = i[self] + 1]
                                      /\ readTs' = [readTs EXCEPT ![self] = 0]
                                      /\ pc' = [pc EXCEPT ![self] = "OP"]
                                      /\ UNCHANGED << rc, ho >>
                                 ELSE /\ IF r.kind = "put"
                                            THEN /\ rc' = [rc EXCEPT ![self] = r]
                                                 /\ pc' = [pc EXCEPT ![self] = "RD"]
                                                 /\ UNCHANGED << readTs, errs, 
                                                                 i, ho >>
                                            ELSE /\ IF r = NoRec /\ flo[k] # 0 /\ ~MutReadNoFloor
                                                       THEN /\ errs' = (errs \cup (IF Watermark = "any" THEN {} ELSE {"told"}))
                                                            /\ i' = [i EXCEPT ![self] = i[self] + 1]
                                                            /\ readTs' = [readTs EXCEPT ![self] = 0]
                                                            /\ ho' = [ho EXCEPT ![self] = 0]
                                                            /\ pc' = [pc EXCEPT ![self] = "OP"]
                                                       ELSE /\ errs' = (errs \cup ReadErr(k, readTs[self], NONE))
                                                            /\ i' = [i EXCEPT ![self] = i[self] + 1]
                                                            /\ readTs' = [readTs EXCEPT ![self] = 0]
                                                            /\ ho' = [ho EXCEPT ![self] = 0]
                                                            /\ pc' = [pc EXCEPT ![self] = "OP"]
                                                 /\ rc' = rc
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, taken, 
                            failed, unwound, flo, todo, acq, left, ck, ld, fz, 
                            now, att, scans, cons, bef, mn, h, rd, wm, gk, gr, 
                            bnd >>

RK(self) == /\ pc[self] = "RK"
            /\ LET k == OpK(self, i[self]) IN
                 LET hd == lock[OpK(self, i[self])] IN
                   IF hd # 0 /\ startTs[hd] <= readTs[self]
                      THEN /\ ho' = [ho EXCEPT ![self] = hd]
                           /\ rc' = [rc EXCEPT ![self] = NoRec]
                           /\ pc' = [pc EXCEPT ![self] = "RH"]
                           /\ UNCHANGED << readTs, errs, i >>
                      ELSE /\ IF rc[self].kind = "put"
                                 THEN /\ pc' = [pc EXCEPT ![self] = "RD"]
                                      /\ UNCHANGED << readTs, errs, i, rc >>
                                 ELSE /\ errs' = (errs \cup ReadErr(k, readTs[self], NONE))
                                      /\ i' = [i EXCEPT ![self] = i[self] + 1]
                                      /\ readTs' = [readTs EXCEPT ![self] = 0]
                                      /\ rc' = [rc EXCEPT ![self] = NoRec]
                                      /\ pc' = [pc EXCEPT ![self] = "OP"]
                           /\ ho' = ho
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, taken, 
                            failed, unwound, flo, todo, acq, left, ck, ld, fz, 
                            now, att, scans, cons, bef, mn, h, rd, wm, gk, gr, 
                            bnd >>

RD(self) == /\ pc[self] = "RD"
            /\ LET k == OpK(self, i[self]) IN
                 LET v == DataAt(data[k], rc[self].st) IN
                   /\ IF v = NONE
                         THEN /\ errs' = (errs \cup (IF SnapVal(k, readTs[self]) # NONE /\ Watermark # "any"
                                                     THEN {"lost"} ELSE {}))
                         ELSE /\ errs' = (errs \cup ReadErr(k, readTs[self], v))
                   /\ i' = [i EXCEPT ![self] = i[self] + 1]
                   /\ readTs' = [readTs EXCEPT ![self] = 0]
                   /\ rc' = [rc EXCEPT ![self] = NoRec]
                   /\ ho' = [ho EXCEPT ![self] = 0]
                   /\ pc' = [pc EXCEPT ![self] = "OP"]
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, taken, 
                            failed, unwound, flo, todo, acq, left, ck, ld, fz, 
                            now, att, scans, cons, bef, mn, h, rd, wm, gk, gr, 
                            bnd >>

DR1(self) == /\ pc[self] = "DR1"
             /\ /\ active' = active \ {self}
                /\ gThru' = gThru \ {self}
             /\ IF MutUnregFirst /\ self \in inflight
                   THEN /\ pc' = [pc EXCEPT ![self] = "DR2"]
                   ELSE /\ pc' = [pc EXCEPT ![self] = "Done"]
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, gEver, inflight, 
                             epoch, hThru, hEver, stamp, taken, failed, 
                             unwound, flo, errs, i, todo, acq, left, rc, ck, 
                             ld, ho, fz, now, att, scans, cons, bef, mn, h, rd, 
                             wm, gk, gr, bnd >>

DR2(self) == /\ pc[self] = "DR2"
             /\ /\ hThru' = hThru \ {self}
                /\ inflight' = inflight \ {self}
             /\ IF GcOn /\ ~MutUnregFirst
                   THEN /\ pc' = [pc EXCEPT ![self] = "DR1"]
                   ELSE /\ pc' = [pc EXCEPT ![self] = "Done"]
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, epoch, hEver, stamp, taken, failed, 
                             unwound, flo, errs, i, todo, acq, left, rc, ck, 
                             ld, ho, fz, now, att, scans, cons, bef, mn, h, rd, 
                             wm, gk, gr, bnd >>

CM0(self) == /\ pc[self] = "CM0"
             /\ IF MutUnregFirst
                   THEN /\ /\ active' = active \ {self}
                           /\ gThru' = gThru \ {self}
                   ELSE /\ TRUE
                        /\ UNCHANGED << active, gThru >>
             /\ IF WSet[self] = {}
                   THEN /\ pc' = [pc EXCEPT ![self] = "UR"]
                        /\ todo' = todo
                   ELSE /\ IF MutCheckFirst
                              THEN /\ todo' = [todo EXCEPT ![self] = Ascending(WSet[self])]
                                   /\ pc' = [pc EXCEPT ![self] = "PC"]
                              ELSE /\ todo' = [todo EXCEPT ![self] = Ascending(WSet[self])]
                                   /\ pc' = [pc EXCEPT ![self] = "PL"]
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, gEver, inflight, 
                             epoch, hThru, hEver, stamp, taken, failed, 
                             unwound, flo, errs, i, acq, left, rc, ck, ld, ho, 
                             fz, now, att, scans, cons, bef, mn, h, rd, wm, gk, 
                             gr, bnd >>

PL(self) == /\ pc[self] = "PL"
            /\ LET k == Head(todo[self]) IN
                 IF lock[k] # 0 /\ lock[k] # self
                    THEN /\ todo' = [todo EXCEPT ![self] = <<>>]
                         /\ IF acq[self] # <<>>
                               THEN /\ pc' = [pc EXCEPT ![self] = "PF"]
                                    /\ acq' = acq
                               ELSE /\ acq' = [acq EXCEPT ![self] = <<>>]
                                    /\ IF self \in inflight
                                          THEN /\ pc' = [pc EXCEPT ![self] = "RBP"]
                                          ELSE /\ pc' = [pc EXCEPT ![self] = "UR"]
                         /\ lock' = lock
                    ELSE /\ IF MutLockSplit
                               THEN /\ pc' = [pc EXCEPT ![self] = "PL2"]
                                    /\ UNCHANGED << lock, todo, acq >>
                               ELSE /\ lock' = [lock EXCEPT ![k] = self]
                                    /\ IF Len(todo[self]) > 1
                                          THEN /\ acq' = [acq EXCEPT ![self] = Append(acq[self], k)]
                                               /\ todo' = [todo EXCEPT ![self] = Tail(todo[self])]
                                               /\ pc' = [pc EXCEPT ![self] = "PL"]
                                          ELSE /\ IF ~MutCheckFirst
                                                     THEN /\ acq' = [acq EXCEPT ![self] = Append(acq[self], k)]
                                                          /\ todo' = [todo EXCEPT ![self] = Ascending(WSet[self])]
                                                          /\ pc' = [pc EXCEPT ![self] = "PC"]
                                                     ELSE /\ IF PutKeys(self) # {}
                                                                THEN /\ todo' = [todo EXCEPT ![self] = Ascending(PutKeys(self))]
                                                                     /\ acq' = [acq EXCEPT ![self] = <<>>]
                                                                     /\ pc' = [pc EXCEPT ![self] = "PD"]
                                                                ELSE /\ todo' = [todo EXCEPT ![self] = <<>>]
                                                                     /\ acq' = [acq EXCEPT ![self] = <<>>]
                                                                     /\ pc' = [pc EXCEPT ![self] = "ST"]
            /\ UNCHANGED << clock, hiTs, wr, data, startTs, commitTs, readTs, 
                            cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, taken, 
                            failed, unwound, flo, errs, i, left, rc, ck, ld, 
                            ho, fz, now, att, scans, cons, bef, mn, h, rd, wm, 
                            gk, gr, bnd >>

PL2(self) == /\ pc[self] = "PL2"
             /\ LET k == Head(todo[self]) IN
                  /\ lock' = [lock EXCEPT ![k] = self]
                  /\ acq' = [acq EXCEPT ![self] = Append(acq[self], k)]
                  /\ IF Len(todo[self]) > 1
                        THEN /\ todo' = [todo EXCEPT ![self] = Tail(todo[self])]
                             /\ pc' = [pc EXCEPT ![self] = "PL"]
                        ELSE /\ todo' = [todo EXCEPT ![self] = Ascending(WSet[self])]
                             /\ pc' = [pc EXCEPT ![self] = "PC"]
             /\ UNCHANGED << clock, hiTs, wr, data, startTs, commitTs, readTs, 
                             cdone, issued, regTs, active, gThru, gEver, 
                             inflight, epoch, hThru, hEver, stamp, taken, 
                             failed, unwound, flo, errs, i, left, rc, ck, ld, 
                             ho, fz, now, att, scans, cons, bef, mn, h, rd, wm, 
                             gk, gr, bnd >>

PF(self) == /\ pc[self] = "PF"
            /\ lock' = [lock EXCEPT ![Head(acq[self])] = 0]
            /\ IF Len(acq[self]) > 1
                  THEN /\ acq' = [acq EXCEPT ![self] = Tail(acq[self])]
                       /\ pc' = [pc EXCEPT ![self] = "PF"]
                  ELSE /\ acq' = [acq EXCEPT ![self] = <<>>]
                       /\ IF self \in inflight
                             THEN /\ pc' = [pc EXCEPT ![self] = "RBP"]
                             ELSE /\ pc' = [pc EXCEPT ![self] = "UR"]
            /\ UNCHANGED << clock, hiTs, wr, data, startTs, commitTs, readTs, 
                            cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, taken, 
                            failed, unwound, flo, errs, i, todo, left, rc, ck, 
                            ld, ho, fz, now, att, scans, cons, bef, mn, h, rd, 
                            wm, gk, gr, bnd >>

RBP(self) == /\ pc[self] = "RBP"
             /\ /\ hThru' = hThru \ {self}
                /\ inflight' = inflight \ {self}
             /\ pc' = [pc EXCEPT ![self] = "UR"]
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, epoch, hEver, stamp, taken, failed, 
                             unwound, flo, errs, i, todo, acq, left, rc, ck, 
                             ld, ho, fz, now, att, scans, cons, bef, mn, h, rd, 
                             wm, gk, gr, bnd >>

PC(self) == /\ pc[self] = "PC"
            /\ LET k == Head(todo[self]) IN
                 LET r == LatestWrite(wr[k], INF) IN
                   IF r.ts >= startTs[self] /\ ~MutSkipNewer
                      THEN /\ todo' = [todo EXCEPT ![self] = <<>>]
                           /\ IF acq[self] # <<>>
                                 THEN /\ pc' = [pc EXCEPT ![self] = "PF"]
                                      /\ acq' = acq
                                 ELSE /\ acq' = [acq EXCEPT ![self] = <<>>]
                                      /\ IF self \in inflight
                                            THEN /\ pc' = [pc EXCEPT ![self] = "RBP"]
                                            ELSE /\ pc' = [pc EXCEPT ![self] = "UR"]
                           /\ left' = left
                      ELSE /\ IF Len(todo[self]) > 1
                                 THEN /\ todo' = [todo EXCEPT ![self] = Tail(todo[self])]
                                      /\ pc' = [pc EXCEPT ![self] = "PC"]
                                      /\ UNCHANGED << acq, left >>
                                 ELSE /\ IF MutCheckFirst
                                            THEN /\ todo' = [todo EXCEPT ![self] = Ascending(WSet[self])]
                                                 /\ pc' = [pc EXCEPT ![self] = "PL"]
                                                 /\ UNCHANGED << acq, left >>
                                            ELSE /\ IF PutKeys(self) # {}
                                                       THEN /\ todo' = [todo EXCEPT ![self] = Ascending(PutKeys(self))]
                                                            /\ acq' = [acq EXCEPT ![self] = <<>>]
                                                            /\ pc' = [pc EXCEPT ![self] = "PD"]
                                                            /\ left' = left
                                                       ELSE /\ IF MutLooksFirst /\ self \in Validators /\ LookAt(self) # {}
                                                                  THEN /\ todo' = [todo EXCEPT ![self] = <<>>]
                                                                       /\ acq' = [acq EXCEPT ![self] = <<>>]
                                                                       /\ left' = [left EXCEPT ![self] = LookAt(self)]
                                                                       /\ pc' = [pc EXCEPT ![self] = "SK"]
                                                                  ELSE /\ todo' = [todo EXCEPT ![self] = <<>>]
                                                                       /\ acq' = [acq EXCEPT ![self] = <<>>]
                                                                       /\ pc' = [pc EXCEPT ![self] = "ST"]
                                                                       /\ left' = left
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            readTs, cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, taken, 
                            failed, unwound, flo, errs, i, rc, ck, ld, ho, fz, 
                            now, att, scans, cons, bef, mn, h, rd, wm, gk, gr, 
                            bnd >>

PD(self) == /\ pc[self] = "PD"
            /\ LET k == Head(todo[self]) IN
                 /\ errs' = (errs \cup DataErr(self, k))
                 /\ data' = [data EXCEPT ![k] = PutData(data[k], startTs[self], self)]
                 /\ IF Len(todo[self]) > 1
                       THEN /\ todo' = [todo EXCEPT ![self] = Tail(todo[self])]
                            /\ pc' = [pc EXCEPT ![self] = "PD"]
                            /\ left' = left
                       ELSE /\ IF MutLooksFirst /\ self \in Validators /\ LookAt(self) # {}
                                  THEN /\ todo' = [todo EXCEPT ![self] = <<>>]
                                       /\ left' = [left EXCEPT ![self] = LookAt(self)]
                                       /\ pc' = [pc EXCEPT ![self] = "SK"]
                                  ELSE /\ todo' = [todo EXCEPT ![self] = <<>>]
                                       /\ pc' = [pc EXCEPT ![self] = "ST"]
                                       /\ left' = left
            /\ UNCHANGED << clock, hiTs, lock, wr, startTs, commitTs, readTs, 
                            cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, taken, 
                            failed, unwound, flo, i, acq, rc, ck, ld, ho, fz, 
                            now, att, scans, cons, bef, mn, h, rd, wm, gk, gr, 
                            bnd >>

ST(self) == /\ pc[self] = "ST"
            /\ IF ~MutStampLate
                  THEN /\ stamp' = [stamp EXCEPT ![self] = STAMPING]
                  ELSE /\ TRUE
                       /\ stamp' = stamp
            /\ pc' = [pc EXCEPT ![self] = "CT"]
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            readTs, cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, taken, failed, 
                            unwound, flo, errs, i, todo, acq, left, rc, ck, ld, 
                            ho, fz, now, att, scans, cons, bef, mn, h, rd, wm, 
                            gk, gr, bnd >>

CT(self) == /\ pc[self] = "CT"
            /\ /\ clock' = clock + 1
               /\ errs' = (errs \cup TsErr(clock + 1))
               /\ hiTs' = Max2(hiTs, clock + 1)
               /\ issued' = Max2(issued, clock + 1)
               /\ taken' = [taken EXCEPT ![self] = clock + 1]
            /\ pc' = [pc EXCEPT ![self] = "SW"]
            /\ UNCHANGED << lock, wr, data, startTs, commitTs, readTs, cdone, 
                            regTs, active, gThru, gEver, inflight, epoch, 
                            hThru, hEver, stamp, failed, unwound, flo, i, todo, 
                            acq, left, rc, ck, ld, ho, fz, now, att, scans, 
                            cons, bef, mn, h, rd, wm, gk, gr, bnd >>

SW(self) == /\ pc[self] = "SW"
            /\ IF stamp[self] = STAMPING \/ MutStampLate \/ MutGivenIgnored
                  THEN /\ /\ commitTs' = [commitTs EXCEPT ![self] = taken[self]]
                          /\ stamp' = [stamp EXCEPT ![self] = taken[self]]
                  ELSE /\ TRUE
                       /\ UNCHANGED << commitTs, stamp >>
            /\ taken' = [taken EXCEPT ![self] = 0]
            /\ IF self \in Validators /\ LookAt(self) # {} /\ ~MutLateCheck /\ ~MutLooksFirst
                  THEN /\ left' = [left EXCEPT ![self] = LookAt(self)]
                       /\ pc' = [pc EXCEPT ![self] = "SK"]
                  ELSE /\ IF MutSecFirst /\ WSet[self] \ {Primary[self]} # {}
                             THEN /\ left' = [left EXCEPT ![self] = WSet[self] \ {Primary[self]}]
                                  /\ pc' = [pc EXCEPT ![self] = "CS1"]
                             ELSE /\ pc' = [pc EXCEPT ![self] = "CP1"]
                                  /\ left' = left
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, readTs, 
                            cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, failed, unwound, 
                            flo, errs, i, todo, acq, rc, ck, ld, ho, fz, now, 
                            att, scans, cons, bef, mn, h, rd, wm, gk, gr, bnd >>

SK(self) == /\ pc[self] = "SK"
            /\ \E k \in IF ck[self] # 0 THEN {ck[self]} ELSE left[self]:
                 LET hd == lock[k] IN
                   IF MutRecordsFirst /\ ck[self] = 0
                      THEN /\ ck' = [ck EXCEPT ![self] = k]
                           /\ pc' = [pc EXCEPT ![self] = "SR"]
                           /\ UNCHANGED << left, ho >>
                      ELSE /\ IF hd = 0 \/ startTs[hd] > Bound(self) \/ MutNoLockLook
                                 THEN /\ IF ~MutRecordsFirst
                                            THEN /\ ck' = [ck EXCEPT ![self] = k]
                                                 /\ pc' = [pc EXCEPT ![self] = "SR"]
                                                 /\ left' = left
                                            ELSE /\ IF left[self] # {k}
                                                       THEN /\ left' = [left EXCEPT ![self] = left[self] \ {k}]
                                                            /\ ck' = [ck EXCEPT ![self] = 0]
                                                            /\ pc' = [pc EXCEPT ![self] = "SK"]
                                                       ELSE /\ left' = [left EXCEPT ![self] = {}]
                                                            /\ ck' = [ck EXCEPT ![self] = 0]
                                                            /\ pc' = [pc EXCEPT ![self] = "CP1"]
                                      /\ ho' = ho
                                 ELSE /\ ck' = [ck EXCEPT ![self] = k]
                                      /\ ho' = [ho EXCEPT ![self] = hd]
                                      /\ pc' = [pc EXCEPT ![self] = "SH"]
                                      /\ left' = left
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            readTs, cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, taken, 
                            failed, unwound, flo, errs, i, todo, acq, rc, ld, 
                            fz, now, att, scans, cons, bef, mn, h, rd, wm, gk, 
                            gr, bnd >>

SH(self) == /\ pc[self] = "SH"
            /\ LET v == Verdict(self, ho[self]) IN
                 IF v = "give"
                    THEN /\ pc' = [pc EXCEPT ![self] = "GT"]
                         /\ UNCHANGED << taken, errs, left, ck, ho >>
                    ELSE /\ IF v = "gone"
                               THEN /\ pc' = [pc EXCEPT ![self] = "SG"]
                                    /\ UNCHANGED << taken, errs, left, ck, ho >>
                               ELSE /\ IF v = "again"
                                          THEN /\ ho' = [ho EXCEPT ![self] = 0]
                                               /\ pc' = [pc EXCEPT ![self] = "SK"]
                                               /\ UNCHANGED << taken, errs, 
                                                               left, ck >>
                                          ELSE /\ IF v = "pass"
                                                     THEN /\ ho' = [ho EXCEPT ![self] = 0]
                                                          /\ taken' = [taken EXCEPT ![self] = 0]
                                                          /\ IF ~MutRecordsFirst
                                                                THEN /\ pc' = [pc EXCEPT ![self] = "SR"]
                                                                     /\ UNCHANGED << left, 
                                                                                     ck >>
                                                                ELSE /\ IF left[self] # {ck[self]}
                                                                           THEN /\ left' = [left EXCEPT ![self] = left[self] \ {ck[self]}]
                                                                                /\ ck' = [ck EXCEPT ![self] = 0]
                                                                                /\ pc' = [pc EXCEPT ![self] = "SK"]
                                                                           ELSE /\ left' = [left EXCEPT ![self] = {}]
                                                                                /\ ck' = [ck EXCEPT ![self] = 0]
                                                                                /\ pc' = [pc EXCEPT ![self] = "CP1"]
                                                          /\ errs' = errs
                                                     ELSE /\ IF v = "fail"
                                                                THEN /\ errs' = (errs \cup CauseErr(self))
                                                                ELSE /\ TRUE
                                                                     /\ errs' = errs
                                                          /\ ho' = [ho EXCEPT ![self] = 0]
                                                          /\ pc' = [pc EXCEPT ![self] = "SA"]
                                                          /\ UNCHANGED << taken, 
                                                                          left, 
                                                                          ck >>
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            readTs, cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, failed, 
                            unwound, flo, i, todo, acq, rc, ld, fz, now, att, 
                            scans, cons, bef, mn, h, rd, wm, gk, gr, bnd >>

SG(self) == /\ pc[self] = "SG"
            /\ IF lock[ck[self]] = ho[self] /\ ~MutForeignPass
                  THEN /\ ho' = [ho EXCEPT ![self] = 0]
                       /\ pc' = [pc EXCEPT ![self] = "SA"]
                       /\ UNCHANGED << left, ck >>
                  ELSE /\ ho' = [ho EXCEPT ![self] = 0]
                       /\ IF ~MutRecordsFirst
                             THEN /\ pc' = [pc EXCEPT ![self] = "SR"]
                                  /\ UNCHANGED << left, ck >>
                             ELSE /\ IF left[self] # {ck[self]}
                                        THEN /\ left' = [left EXCEPT ![self] = left[self] \ {ck[self]}]
                                             /\ ck' = [ck EXCEPT ![self] = 0]
                                             /\ pc' = [pc EXCEPT ![self] = "SK"]
                                        ELSE /\ left' = [left EXCEPT ![self] = {}]
                                             /\ ck' = [ck EXCEPT ![self] = 0]
                                             /\ pc' = [pc EXCEPT ![self] = "CP1"]
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            readTs, cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, taken, 
                            failed, unwound, flo, errs, i, todo, acq, rc, ld, 
                            fz, now, att, scans, cons, bef, mn, h, rd, wm, gk, 
                            gr, bnd >>

GT(self) == /\ pc[self] = "GT"
            /\ /\ clock' = clock + 1
               /\ errs' = (errs \cup TsErr(clock + 1))
               /\ hiTs' = Max2(hiTs, clock + 1)
               /\ issued' = Max2(issued, clock + 1)
               /\ taken' = [taken EXCEPT ![self] = clock + 1]
            /\ pc' = [pc EXCEPT ![self] = "GW"]
            /\ UNCHANGED << lock, wr, data, startTs, commitTs, readTs, cdone, 
                            regTs, active, gThru, gEver, inflight, epoch, 
                            hThru, hEver, stamp, failed, unwound, flo, i, todo, 
                            acq, left, rc, ck, ld, ho, fz, now, att, scans, 
                            cons, bef, mn, h, rd, wm, gk, gr, bnd >>

GW(self) == /\ pc[self] = "GW"
            /\ IF stamp[ho[self]] = STAMPING
                  THEN /\ /\ commitTs' = [commitTs EXCEPT ![ho[self]] = taken[self]]
                          /\ stamp' = [stamp EXCEPT ![ho[self]] = taken[self]]
                       /\ taken' = [taken EXCEPT ![self] = 0]
                  ELSE /\ IF ~MutLostRace
                             THEN /\ taken' = [taken EXCEPT ![self] = 0]
                             ELSE /\ TRUE
                                  /\ taken' = taken
                       /\ UNCHANGED << commitTs, stamp >>
            /\ IF readTs[self] # 0
                  THEN /\ pc' = [pc EXCEPT ![self] = "RH"]
                  ELSE /\ pc' = [pc EXCEPT ![self] = "SH"]
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, readTs, 
                            cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, failed, unwound, 
                            flo, errs, i, todo, acq, left, rc, ck, ld, ho, fz, 
                            now, att, scans, cons, bef, mn, h, rd, wm, gk, gr, 
                            bnd >>

SR(self) == /\ pc[self] = "SR"
            /\ LET b == IF ld[self] # 0 \/ MutOneLook THEN Bound(self) ELSE INF IN
                 LET r == IF ld[self] = 2 THEN NoRec ELSE LatestCommit(wr[ck[self]], b) IN
                   IF r.ts > Bound(self)
                      THEN /\ ld' = [ld EXCEPT ![self] = 1]
                           /\ fz' = [fz EXCEPT ![self] = IF MutFloorEarly THEN flo[ck[self]] ELSE 0]
                           /\ pc' = [pc EXCEPT ![self] = "SR"]
                           /\ UNCHANGED << errs, left, ck >>
                      ELSE /\ IF ld[self] = 1 /\ r = NoRec
                                 THEN /\ pc' = [pc EXCEPT ![self] = "SF"]
                                      /\ UNCHANGED << errs, left, ck, ld, fz >>
                                 ELSE /\ IF r.ts > startTs[self]
                                            THEN /\ errs' = (errs \cup CauseErr(self) \cup ExactErr(self, ck[self]))
                                                 /\ ld' = [ld EXCEPT ![self] = 0]
                                                 /\ fz' = [fz EXCEPT ![self] = 0]
                                                 /\ pc' = [pc EXCEPT ![self] = "SA"]
                                                 /\ UNCHANGED << left, ck >>
                                            ELSE /\ IF MutRecordsFirst
                                                       THEN /\ ld' = [ld EXCEPT ![self] = 0]
                                                            /\ fz' = [fz EXCEPT ![self] = 0]
                                                            /\ pc' = [pc EXCEPT ![self] = "SK"]
                                                            /\ UNCHANGED << left, 
                                                                            ck >>
                                                       ELSE /\ IF left[self] # {ck[self]}
                                                                  THEN /\ left' = [left EXCEPT ![self] = left[self] \ {ck[self]}]
                                                                       /\ ck' = [ck EXCEPT ![self] = 0]
                                                                       /\ ld' = [ld EXCEPT ![self] = 0]
                                                                       /\ fz' = [fz EXCEPT ![self] = 0]
                                                                       /\ pc' = [pc EXCEPT ![self] = "SK"]
                                                                  ELSE /\ ck' = [ck EXCEPT ![self] = 0]
                                                                       /\ ld' = [ld EXCEPT ![self] = 0]
                                                                       /\ fz' = [fz EXCEPT ![self] = 0]
                                                                       /\ IF MutLooksFirst
                                                                             THEN /\ left' = [left EXCEPT ![self] = {}]
                                                                                  /\ pc' = [pc EXCEPT ![self] = "ST"]
                                                                             ELSE /\ IF ~MutLateCheck
                                                                                        THEN /\ left' = [left EXCEPT ![self] = {}]
                                                                                             /\ pc' = [pc EXCEPT ![self] = "CP1"]
                                                                                        ELSE /\ IF WSet[self] \ {Primary[self]} # {}
                                                                                                   THEN /\ left' = [left EXCEPT ![self] = WSet[self] \ {Primary[self]}]
                                                                                                        /\ pc' = [pc EXCEPT ![self] = "CS1"]
                                                                                                   ELSE /\ left' = [left EXCEPT ![self] = {}]
                                                                                                        /\ pc' = [pc EXCEPT ![self] = "UR"]
                                                 /\ errs' = errs
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            readTs, cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, taken, 
                            failed, unwound, flo, i, todo, acq, rc, ho, now, 
                            att, scans, cons, bef, mn, h, rd, wm, gk, gr, bnd >>

SF(self) == /\ pc[self] = "SF"
            /\ IF ((IF MutFloorEarly THEN fz[self] ELSE flo[ck[self]]) # 0 \/ MutNoneRefused) /\ ~MutFloorIgnored
                  THEN /\ errs' = (errs \cup CauseErr(self) \cup ExactErr(self, ck[self]))
                       /\ ld' = [ld EXCEPT ![self] = 0]
                       /\ fz' = [fz EXCEPT ![self] = 0]
                       /\ pc' = [pc EXCEPT ![self] = "SA"]
                  ELSE /\ ld' = [ld EXCEPT ![self] = 2]
                       /\ pc' = [pc EXCEPT ![self] = "SR"]
                       /\ UNCHANGED << errs, fz >>
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            readTs, cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, taken, 
                            failed, unwound, flo, i, todo, acq, left, rc, ck, 
                            ho, now, att, scans, cons, bef, mn, h, rd, wm, gk, 
                            gr, bnd >>

SA(self) == /\ pc[self] = "SA"
            /\ failed' = (failed \cup {self})
            /\ IF ~MutFailedKept
                  THEN /\ stamp' = [stamp EXCEPT ![self] = 0]
                  ELSE /\ TRUE
                       /\ stamp' = stamp
            /\ ck' = [ck EXCEPT ![self] = 0]
            /\ IF ExtApply
                  THEN /\ left' = [left EXCEPT ![self] = {}]
                       /\ pc' = [pc EXCEPT ![self] = "RB0"]
                  ELSE /\ left' = [left EXCEPT ![self] = WSet[self]]
                       /\ pc' = [pc EXCEPT ![self] = "RB1"]
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            readTs, cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, taken, unwound, flo, 
                            errs, i, todo, acq, rc, ld, ho, fz, now, att, 
                            scans, cons, bef, mn, h, rd, wm, gk, gr, bnd >>

CP1(self) == /\ pc[self] = "CP1"
             /\ IF lock[Primary[self]] # self
                   THEN /\ errs' = (errs \cup {"primary"})
                        /\ pc' = [pc EXCEPT ![self] = "SA"]
                   ELSE /\ pc' = [pc EXCEPT ![self] = "CP2"]
                        /\ errs' = errs
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, inflight, epoch, hThru, hEver, stamp, 
                             taken, failed, unwound, flo, i, todo, acq, left, 
                             rc, ck, ld, ho, fz, now, att, scans, cons, bef, 
                             mn, h, rd, wm, gk, gr, bnd >>

CP2(self) == /\ pc[self] = "CP2"
             /\ errs' = (errs \cup RecErr(self, Primary[self], commitTs[self]))
             /\ /\ cdone' = (cdone \cup {self})
                /\ wr' = [wr EXCEPT ![Primary[self]] = PutRec(wr[Primary[self]],
                                                              [ts |-> commitTs[self], st |-> startTs[self],
                                                               kind |-> FinalBuf[self][Primary[self]]])]
             /\ pc' = [pc EXCEPT ![self] = "CP3"]
             /\ UNCHANGED << clock, hiTs, lock, data, startTs, commitTs, 
                             readTs, issued, regTs, active, gThru, gEver, 
                             inflight, epoch, hThru, hEver, stamp, taken, 
                             failed, unwound, flo, i, todo, acq, left, rc, ck, 
                             ld, ho, fz, now, att, scans, cons, bef, mn, h, rd, 
                             wm, gk, gr, bnd >>

CP3(self) == /\ pc[self] = "CP3"
             /\ lock' = [lock EXCEPT ![Primary[self]] = 0]
             /\ IF MutLateCheck /\ self \in Validators /\ LookAt(self) # {}
                   THEN /\ left' = [left EXCEPT ![self] = LookAt(self)]
                        /\ pc' = [pc EXCEPT ![self] = "SK"]
                   ELSE /\ IF ~MutSecFirst /\ WSet[self] \ {Primary[self]} # {}
                              THEN /\ left' = [left EXCEPT ![self] = WSet[self] \ {Primary[self]}]
                                   /\ pc' = [pc EXCEPT ![self] = "CS1"]
                              ELSE /\ IF MutExtUnreg /\ self \in inflight
                                         THEN /\ pc' = [pc EXCEPT ![self] = "CE"]
                                         ELSE /\ IF ExtApply
                                                    THEN /\ pc' = [pc EXCEPT ![self] = "URX"]
                                                    ELSE /\ pc' = [pc EXCEPT ![self] = "UR"]
                                   /\ left' = left
             /\ UNCHANGED << clock, hiTs, wr, data, startTs, commitTs, readTs, 
                             cdone, issued, regTs, active, gThru, gEver, 
                             inflight, epoch, hThru, hEver, stamp, taken, 
                             failed, unwound, flo, errs, i, todo, acq, rc, ck, 
                             ld, ho, fz, now, att, scans, cons, bef, mn, h, rd, 
                             wm, gk, gr, bnd >>

CS1(self) == /\ pc[self] = "CS1"
             /\ \E k \in left[self]:
                  /\ errs' = (errs \cup RecErr(self, k, commitTs[self]))
                  /\ wr' = [wr EXCEPT ![k] = PutRec(wr[k], [ts |-> commitTs[self], st |-> startTs[self],
                                                            kind |-> FinalBuf[self][k]])]
                  /\ ck' = [ck EXCEPT ![self] = k]
             /\ pc' = [pc EXCEPT ![self] = "CS2"]
             /\ UNCHANGED << clock, hiTs, lock, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, inflight, epoch, hThru, hEver, stamp, 
                             taken, failed, unwound, flo, i, todo, acq, left, 
                             rc, ld, ho, fz, now, att, scans, cons, bef, mn, h, 
                             rd, wm, gk, gr, bnd >>

CS2(self) == /\ pc[self] = "CS2"
             /\ IF lock[ck[self]] = self /\ ~MutSecKeepsLock
                   THEN /\ pc' = [pc EXCEPT ![self] = "CS3"]
                        /\ UNCHANGED << left, ck >>
                   ELSE /\ left' = [left EXCEPT ![self] = left[self] \ {ck[self]}]
                        /\ ck' = [ck EXCEPT ![self] = 0]
                        /\ IF left'[self] # {}
                              THEN /\ pc' = [pc EXCEPT ![self] = "CS1"]
                              ELSE /\ IF MutSecFirst
                                         THEN /\ pc' = [pc EXCEPT ![self] = "CP1"]
                                         ELSE /\ IF MutExtUnreg /\ self \in inflight
                                                    THEN /\ pc' = [pc EXCEPT ![self] = "CE"]
                                                    ELSE /\ IF ExtApply
                                                               THEN /\ pc' = [pc EXCEPT ![self] = "URX"]
                                                               ELSE /\ pc' = [pc EXCEPT ![self] = "UR"]
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, inflight, epoch, hThru, hEver, stamp, 
                             taken, failed, unwound, flo, errs, i, todo, acq, 
                             rc, ld, ho, fz, now, att, scans, cons, bef, mn, h, 
                             rd, wm, gk, gr, bnd >>

CS3(self) == /\ pc[self] = "CS3"
             /\ lock' = [lock EXCEPT ![ck[self]] = 0]
             /\ left' = [left EXCEPT ![self] = left[self] \ {ck[self]}]
             /\ ck' = [ck EXCEPT ![self] = 0]
             /\ IF left'[self] # {}
                   THEN /\ pc' = [pc EXCEPT ![self] = "CS1"]
                   ELSE /\ IF MutSecFirst
                              THEN /\ pc' = [pc EXCEPT ![self] = "CP1"]
                              ELSE /\ IF MutExtUnreg /\ self \in inflight
                                         THEN /\ pc' = [pc EXCEPT ![self] = "CE"]
                                         ELSE /\ IF ExtApply
                                                    THEN /\ pc' = [pc EXCEPT ![self] = "URX"]
                                                    ELSE /\ pc' = [pc EXCEPT ![self] = "UR"]
             /\ UNCHANGED << clock, hiTs, wr, data, startTs, commitTs, readTs, 
                             cdone, issued, regTs, active, gThru, gEver, 
                             inflight, epoch, hThru, hEver, stamp, taken, 
                             failed, unwound, flo, errs, i, todo, acq, rc, ld, 
                             ho, fz, now, att, scans, cons, bef, mn, h, rd, wm, 
                             gk, gr, bnd >>

CE(self) == /\ pc[self] = "CE"
            /\ /\ hThru' = hThru \ {self}
               /\ inflight' = inflight \ {self}
            /\ IF ExtApply
                  THEN /\ pc' = [pc EXCEPT ![self] = "URX"]
                  ELSE /\ pc' = [pc EXCEPT ![self] = "UR"]
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            readTs, cdone, issued, regTs, active, gThru, gEver, 
                            epoch, hEver, stamp, taken, failed, unwound, flo, 
                            errs, i, todo, acq, left, rc, ck, ld, ho, fz, now, 
                            att, scans, cons, bef, mn, h, rd, wm, gk, gr, bnd >>

XA(self) == /\ pc[self] = "XA"
            /\ /\ hThru' = hThru \ {self}
               /\ inflight' = inflight \ {self}
            /\ pc' = [pc EXCEPT ![self] = "Done"]
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            readTs, cdone, issued, regTs, active, gThru, gEver, 
                            epoch, hEver, stamp, taken, failed, unwound, flo, 
                            errs, i, todo, acq, left, rc, ck, ld, ho, fz, now, 
                            att, scans, cons, bef, mn, h, rd, wm, gk, gr, bnd >>

UR(self) == /\ pc[self] = "UR"
            /\ IF ~MutUnregFirst
                  THEN /\ /\ active' = active \ {self}
                          /\ gThru' = gThru \ {self}
                  ELSE /\ TRUE
                       /\ UNCHANGED << active, gThru >>
            /\ pc' = [pc EXCEPT ![self] = "Done"]
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            readTs, cdone, issued, regTs, gEver, inflight, 
                            epoch, hThru, hEver, stamp, taken, failed, unwound, 
                            flo, errs, i, todo, acq, left, rc, ck, ld, ho, fz, 
                            now, att, scans, cons, bef, mn, h, rd, wm, gk, gr, 
                            bnd >>

URX(self) == /\ pc[self] = "URX"
             /\ IF ~MutUnregFirst
                   THEN /\ /\ active' = active \ {self}
                           /\ gThru' = gThru \ {self}
                   ELSE /\ TRUE
                        /\ UNCHANGED << active, gThru >>
             /\ pc' = [pc EXCEPT ![self] = "XA"]
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, gEver, inflight, 
                             epoch, hThru, hEver, stamp, taken, failed, 
                             unwound, flo, errs, i, todo, acq, left, rc, ck, 
                             ld, ho, fz, now, att, scans, cons, bef, mn, h, rd, 
                             wm, gk, gr, bnd >>

RB0(self) == /\ pc[self] = "RB0"
             /\ /\ hThru' = hThru \ {self}
                /\ inflight' = inflight \ {self}
             /\ left' = [left EXCEPT ![self] = WSet[self]]
             /\ pc' = [pc EXCEPT ![self] = "RB1"]
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, epoch, hEver, stamp, taken, failed, 
                             unwound, flo, errs, i, todo, acq, rc, ck, ld, ho, 
                             fz, now, att, scans, cons, bef, mn, h, rd, wm, gk, 
                             gr, bnd >>

RB1(self) == /\ pc[self] = "RB1"
             /\ \E k \in left[self]:
                  IF lock[k] = self
                     THEN /\ ck' = [ck EXCEPT ![self] = k]
                          /\ IF MutUnlockFirst \/ MutKeepData
                                THEN /\ pc' = [pc EXCEPT ![self] = "RB4"]
                                ELSE /\ pc' = [pc EXCEPT ![self] = "RB2"]
                          /\ left' = left
                     ELSE /\ left' = [left EXCEPT ![self] = left[self] \ {k}]
                          /\ IF left'[self] # {}
                                THEN /\ pc' = [pc EXCEPT ![self] = "RB1"]
                                ELSE /\ pc' = [pc EXCEPT ![self] = "UR"]
                          /\ ck' = ck
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, inflight, epoch, hThru, hEver, stamp, 
                             taken, failed, unwound, flo, errs, i, todo, acq, 
                             rc, ld, ho, fz, now, att, scans, cons, bef, mn, h, 
                             rd, wm, gk, gr, bnd >>

RB2(self) == /\ pc[self] = "RB2"
             /\ errs' = (errs \cup DataErr(self, ck[self]))
             /\ data' = [data EXCEPT ![ck[self]] = IF MutRange THEN {d \in data[ck[self]] : d.st > startTs[self]}
                                                   ELSE {d \in data[ck[self]] : d.st # startTs[self]}]
             /\ IF MutUnlockFirst
                   THEN /\ left' = [left EXCEPT ![self] = left[self] \ {ck[self]}]
                        /\ ck' = [ck EXCEPT ![self] = 0]
                        /\ IF left'[self] # {}
                              THEN /\ pc' = [pc EXCEPT ![self] = "RB1"]
                              ELSE /\ pc' = [pc EXCEPT ![self] = "UR"]
                   ELSE /\ pc' = [pc EXCEPT ![self] = "RB4"]
                        /\ UNCHANGED << left, ck >>
             /\ UNCHANGED << clock, hiTs, lock, wr, startTs, commitTs, readTs, 
                             cdone, issued, regTs, active, gThru, gEver, 
                             inflight, epoch, hThru, hEver, stamp, taken, 
                             failed, unwound, flo, i, todo, acq, rc, ld, ho, 
                             fz, now, att, scans, cons, bef, mn, h, rd, wm, gk, 
                             gr, bnd >>

RB4(self) == /\ pc[self] = "RB4"
             /\ lock' = [lock EXCEPT ![ck[self]] = 0]
             /\ IF MutUnlockFirst
                   THEN /\ pc' = [pc EXCEPT ![self] = "RB2"]
                        /\ UNCHANGED << left, ck >>
                   ELSE /\ left' = [left EXCEPT ![self] = left[self] \ {ck[self]}]
                        /\ ck' = [ck EXCEPT ![self] = 0]
                        /\ IF left'[self] # {}
                              THEN /\ pc' = [pc EXCEPT ![self] = "RB1"]
                              ELSE /\ pc' = [pc EXCEPT ![self] = "UR"]
             /\ UNCHANGED << clock, hiTs, wr, data, startTs, commitTs, readTs, 
                             cdone, issued, regTs, active, gThru, gEver, 
                             inflight, epoch, hThru, hEver, stamp, taken, 
                             failed, unwound, flo, errs, i, todo, acq, rc, ld, 
                             ho, fz, now, att, scans, cons, bef, mn, h, rd, wm, 
                             gk, gr, bnd >>

PX(self) == /\ pc[self] = "PX"
            /\ /\ acq' = [acq EXCEPT ![self] = <<>>]
               /\ ck' = [ck EXCEPT ![self] = 0]
               /\ fz' = [fz EXCEPT ![self] = 0]
               /\ ho' = [ho EXCEPT ![self] = 0]
               /\ ld' = [ld EXCEPT ![self] = 0]
               /\ taken' = [taken EXCEPT ![self] = 0]
               /\ todo' = [todo EXCEPT ![self] = <<>>]
            /\ IF MutPanicLeaves
                  THEN /\ left' = [left EXCEPT ![self] = {}]
                       /\ pc' = [pc EXCEPT ![self] = "Done"]
                  ELSE /\ IF (\E r \in wr[Primary[self]] : r.ts = commitTs[self] /\ r.st = startTs[self])
                             /\ ~MutPanicBack
                             THEN /\ left' = [left EXCEPT ![self] = WSet[self]]
                                  /\ pc' = [pc EXCEPT ![self] = "FW1"]
                             ELSE /\ pc' = [pc EXCEPT ![self] = "SA"]
                                  /\ left' = left
            /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                            readTs, cdone, issued, regTs, active, gThru, gEver, 
                            inflight, epoch, hThru, hEver, stamp, failed, 
                            unwound, flo, errs, i, rc, now, att, scans, cons, 
                            bef, mn, h, rd, wm, gk, gr, bnd >>

FW1(self) == /\ pc[self] = "FW1"
             /\ \E k \in left[self]:
                  IF lock[k] = self
                     THEN /\ ck' = [ck EXCEPT ![self] = k]
                          /\ pc' = [pc EXCEPT ![self] = "FW2"]
                          /\ left' = left
                     ELSE /\ left' = [left EXCEPT ![self] = left[self] \ {k}]
                          /\ IF left'[self] # {}
                                THEN /\ pc' = [pc EXCEPT ![self] = "FW1"]
                                ELSE /\ pc' = [pc EXCEPT ![self] = "UR"]
                          /\ ck' = ck
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, inflight, epoch, hThru, hEver, stamp, 
                             taken, failed, unwound, flo, errs, i, todo, acq, 
                             rc, ld, ho, fz, now, att, scans, cons, bef, mn, h, 
                             rd, wm, gk, gr, bnd >>

FW2(self) == /\ pc[self] = "FW2"
             /\ IF ~\E r \in wr[ck[self]] : r.ts = commitTs[self]
                   THEN /\ errs' = (errs \cup RecErr(self, ck[self], commitTs[self]))
                        /\ wr' = [wr EXCEPT ![ck[self]] = PutRec(wr[ck[self]], [ts |-> commitTs[self], st |-> startTs[self],
                                                                                kind |-> FinalBuf[self][ck[self]]])]
                   ELSE /\ TRUE
                        /\ UNCHANGED << wr, errs >>
             /\ pc' = [pc EXCEPT ![self] = "FW3"]
             /\ UNCHANGED << clock, hiTs, lock, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, inflight, epoch, hThru, hEver, stamp, 
                             taken, failed, unwound, flo, i, todo, acq, left, 
                             rc, ck, ld, ho, fz, now, att, scans, cons, bef, 
                             mn, h, rd, wm, gk, gr, bnd >>

FW3(self) == /\ pc[self] = "FW3"
             /\ lock' = [lock EXCEPT ![ck[self]] = 0]
             /\ left' = [left EXCEPT ![self] = left[self] \ {ck[self]}]
             /\ ck' = [ck EXCEPT ![self] = 0]
             /\ IF left'[self] # {}
                   THEN /\ pc' = [pc EXCEPT ![self] = "FW1"]
                   ELSE /\ pc' = [pc EXCEPT ![self] = "UR"]
             /\ UNCHANGED << clock, hiTs, wr, data, startTs, commitTs, readTs, 
                             cdone, issued, regTs, active, gThru, gEver, 
                             inflight, epoch, hThru, hEver, stamp, taken, 
                             failed, unwound, flo, errs, i, todo, acq, rc, ld, 
                             ho, fz, now, att, scans, cons, bef, mn, h, rd, wm, 
                             gk, gr, bnd >>

Tx(self) == BG0(self) \/ BG1(self) \/ BG1b(self) \/ BG2(self) \/ OP(self)
               \/ XR1(self) \/ XR2(self) \/ RO(self) \/ RL(self)
               \/ RH(self) \/ RW(self) \/ RK(self) \/ RD(self) \/ DR1(self)
               \/ DR2(self) \/ CM0(self) \/ PL(self) \/ PL2(self)
               \/ PF(self) \/ RBP(self) \/ PC(self) \/ PD(self) \/ ST(self)
               \/ CT(self) \/ SW(self) \/ SK(self) \/ SH(self) \/ SG(self)
               \/ GT(self) \/ GW(self) \/ SR(self) \/ SF(self) \/ SA(self)
               \/ CP1(self) \/ CP2(self) \/ CP3(self) \/ CS1(self)
               \/ CS2(self) \/ CS3(self) \/ CE(self) \/ XA(self)
               \/ UR(self) \/ URX(self) \/ RB0(self) \/ RB1(self)
               \/ RB2(self) \/ RB4(self) \/ PX(self) \/ FW1(self)
               \/ FW2(self) \/ FW3(self)

HZ0(self) == /\ pc[self] = "HZ0"
             /\ IF rd[self] >= HzRounds
                   THEN /\ now' = [now EXCEPT ![self] = 0]
                        /\ att' = [att EXCEPT ![self] = 0]
                        /\ h' = [h EXCEPT ![self] = 0]
                        /\ pc' = [pc EXCEPT ![self] = "Done"]
                        /\ UNCHANGED << clock, hiTs, errs, rd >>
                   ELSE /\ /\ clock' = clock + 1
                           /\ errs' = (errs \cup TsErr(clock + 1))
                           /\ hiTs' = Max2(hiTs, clock + 1)
                           /\ now' = [now EXCEPT ![self] = clock + 1]
                        /\ att' = [att EXCEPT ![self] = 0]
                        /\ h' = [h EXCEPT ![self] = 0]
                        /\ rd' = [rd EXCEPT ![self] = rd[self] + 1]
                        /\ pc' = [pc EXCEPT ![self] = "HZ1"]
             /\ UNCHANGED << lock, wr, data, startTs, commitTs, readTs, cdone, 
                             issued, regTs, active, gThru, gEver, inflight, 
                             epoch, hThru, hEver, stamp, taken, failed, 
                             unwound, flo, i, todo, acq, left, rc, ck, ld, ho, 
                             fz, scans, cons, bef, mn, wm, gk, gr, bnd >>

HZ1(self) == /\ pc[self] = "HZ1"
             /\ bef' = [bef EXCEPT ![self] = epoch]
             /\ pc' = [pc EXCEPT ![self] = "HZ2"]
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, inflight, epoch, hThru, hEver, stamp, 
                             taken, failed, unwound, flo, errs, i, todo, acq, 
                             left, rc, ck, ld, ho, fz, now, att, scans, cons, 
                             mn, h, rd, wm, gk, gr, bnd >>

HZ2(self) == /\ pc[self] = "HZ2"
             /\ /\ hEver' = inflight
                /\ hThru' = inflight
             /\ pc' = [pc EXCEPT ![self] = "HZ3"]
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, inflight, epoch, stamp, taken, failed, 
                             unwound, flo, errs, i, todo, acq, left, rc, ck, 
                             ld, ho, fz, now, att, scans, cons, bef, mn, h, rd, 
                             wm, gk, gr, bnd >>

HZ3(self) == /\ pc[self] = "HZ3"
             /\ \E Y \in {Y \in SUBSET hEver : hThru \subseteq Y}:
                  mn' = [mn EXCEPT ![self] = MinStart(Y)]
             /\ /\ hEver' = {}
                /\ hThru' = {}
             /\ pc' = [pc EXCEPT ![self] = "HZ4"]
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, inflight, epoch, stamp, taken, failed, 
                             unwound, flo, errs, i, todo, acq, left, rc, ck, 
                             ld, ho, fz, now, att, scans, cons, bef, h, rd, wm, 
                             gk, gr, bnd >>

HZ4(self) == /\ pc[self] = "HZ4"
             /\ IF epoch # bef[self] /\ ~MutNoEpoch /\ scans[self] + 1 < ScanRetries
                   THEN /\ /\ bef' = [bef EXCEPT ![self] = 0]
                           /\ cons' = [cons EXCEPT ![self] = MinOpt(cons[self], mn[self])]
                           /\ mn' = [mn EXCEPT ![self] = NONE]
                           /\ scans' = [scans EXCEPT ![self] = scans[self] + 1]
                        /\ pc' = [pc EXCEPT ![self] = "HZ1"]
                        /\ UNCHANGED << errs, att, h >>
                   ELSE /\ LET m == IF epoch = bef[self] \/ MutNoEpoch THEN mn[self] ELSE MinOpt(cons[self], mn[self]) IN
                             /\ /\ bef' = [bef EXCEPT ![self] = 0]
                                /\ cons' = [cons EXCEPT ![self] = NONE]
                                /\ mn' = [mn EXCEPT ![self] = NONE]
                                /\ scans' = [scans EXCEPT ![self] = 0]
                             /\ IF m = NONE \/ m > now[self]
                                   THEN /\ /\ errs' = (errs \cup HzErr(now[self]))
                                           /\ h' = [h EXCEPT ![self] = now[self]]
                                        /\ pc' = [pc EXCEPT ![self] = "HZ0"]
                                        /\ att' = att
                                   ELSE /\ IF att[self] >= SpinCap /\ ~MutSpinForever
                                              THEN /\ LET hv == IF MutCapNow THEN now[self] ELSE Min2(now[self], Max2(m - 1, 0)) IN
                                                        /\ errs' = (errs \cup HzErr(hv))
                                                        /\ h' = [h EXCEPT ![self] = hv]
                                                   /\ pc' = [pc EXCEPT ![self] = "HZ0"]
                                                   /\ att' = att
                                              ELSE /\ att' = [att EXCEPT ![self] = IF MutSpinForever THEN att[self] ELSE att[self] + 1]
                                                   /\ pc' = [pc EXCEPT ![self] = "HZ1"]
                                                   /\ UNCHANGED << errs, h >>
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, inflight, epoch, hThru, hEver, stamp, 
                             taken, failed, unwound, flo, i, todo, acq, left, 
                             rc, ck, ld, ho, fz, now, rd, wm, gk, gr, bnd >>

Horizon(self) == HZ0(self) \/ HZ1(self) \/ HZ2(self) \/ HZ3(self)
                    \/ HZ4(self)

GC0(self) == /\ pc[self] = "GC0"
             /\ IF gr[self] >= GcRounds
                   THEN /\ pc' = [pc EXCEPT ![self] = "Done"]
                        /\ UNCHANGED << gThru, gEver, wm, gk, gr, bnd >>
                   ELSE /\ IF Watermark \in {"sound", "any"}
                              THEN /\ \E w \in 1 .. (IF Watermark = "any" THEN clock + 1 ELSE SoundMax):
                                        wm' = [wm EXCEPT ![self] = w]
                                   /\ gk' = [gk EXCEPT ![self] = Ascending(Keys)]
                                   /\ gr' = [gr EXCEPT ![self] = gr[self] + 1]
                                   /\ pc' = [pc EXCEPT ![self] = "GC2"]
                                   /\ UNCHANGED << gThru, gEver, bnd >>
                              ELSE /\ /\ bnd' = [bnd EXCEPT ![self] = issued]
                                      /\ gEver' = active
                                      /\ gThru' = active
                                   /\ pc' = [pc EXCEPT ![self] = "GC1"]
                                   /\ UNCHANGED << wm, gk, gr >>
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, inflight, 
                             epoch, hThru, hEver, stamp, taken, failed, 
                             unwound, flo, errs, i, todo, acq, left, rc, ck, 
                             ld, ho, fz, now, att, scans, cons, bef, mn, h, rd >>

GC1(self) == /\ pc[self] = "GC1"
             /\ \E Y \in {Y \in SUBSET gEver : gThru \subseteq Y}:
                  LET w == IF MutWalkOnly THEN MinReg(Y) ELSE MinOpt(MinReg(Y), bnd[self]) IN
                    /\ /\ bnd' = [bnd EXCEPT ![self] = 0]
                       /\ gEver' = {}
                       /\ gThru' = {}
                    /\ gr' = [gr EXCEPT ![self] = gr[self] + 1]
                    /\ IF w = NONE
                          THEN /\ pc' = [pc EXCEPT ![self] = "GC0"]
                               /\ UNCHANGED << errs, wm, gk >>
                          ELSE /\ /\ errs' = (errs \cup WmErr(w))
                                  /\ wm' = [wm EXCEPT ![self] = w]
                               /\ gk' = [gk EXCEPT ![self] = Ascending(Keys)]
                               /\ pc' = [pc EXCEPT ![self] = "GC2"]
             /\ UNCHANGED << clock, hiTs, lock, wr, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, inflight, 
                             epoch, hThru, hEver, stamp, taken, failed, 
                             unwound, flo, i, todo, acq, left, rc, ck, ld, ho, 
                             fz, now, att, scans, cons, bef, mn, h, rd >>

GC2(self) == /\ pc[self] = "GC2"
             /\ LET k == Head(gk[self]) IN
                  \/ /\ /\ flo' = [flo EXCEPT ![k] = IF GcWrites(wr[k], wm[self]) = wr[k] THEN flo[k]
                                                     ELSE Max2(flo[k], LatestCommit(wr[k], wm[self]).ts)]
                        /\ wr' = [wr EXCEPT ![k] = GcWrites(wr[k], wm[self])]
                     /\ pc' = [pc EXCEPT ![self] = "GC3"]
                     /\ UNCHANGED <<wm, gk>>
                  \/ /\ IF Len(gk[self]) > 1
                           THEN /\ gk' = [gk EXCEPT ![self] = Tail(gk[self])]
                                /\ pc' = [pc EXCEPT ![self] = "GC2"]
                                /\ wm' = wm
                           ELSE /\ gk' = [gk EXCEPT ![self] = <<>>]
                                /\ wm' = [wm EXCEPT ![self] = 0]
                                /\ pc' = [pc EXCEPT ![self] = "GC0"]
                     /\ UNCHANGED <<wr, flo>>
             /\ UNCHANGED << clock, hiTs, lock, data, startTs, commitTs, 
                             readTs, cdone, issued, regTs, active, gThru, 
                             gEver, inflight, epoch, hThru, hEver, stamp, 
                             taken, failed, unwound, errs, i, todo, acq, left, 
                             rc, ck, ld, ho, fz, now, att, scans, cons, bef, 
                             mn, h, rd, gr, bnd >>

GC3(self) == /\ pc[self] = "GC3"
             /\ LET k == Head(gk[self]) IN
                  /\ data' = [data EXCEPT ![k] = GcData(data[k], wr[k], wm[self])]
                  /\ IF Len(gk[self]) > 1
                        THEN /\ gk' = [gk EXCEPT ![self] = Tail(gk[self])]
                             /\ pc' = [pc EXCEPT ![self] = "GC2"]
                             /\ wm' = wm
                        ELSE /\ gk' = [gk EXCEPT ![self] = <<>>]
                             /\ wm' = [wm EXCEPT ![self] = 0]
                             /\ pc' = [pc EXCEPT ![self] = "GC0"]
             /\ UNCHANGED << clock, hiTs, lock, wr, startTs, commitTs, readTs, 
                             cdone, issued, regTs, active, gThru, gEver, 
                             inflight, epoch, hThru, hEver, stamp, taken, 
                             failed, unwound, flo, errs, i, todo, acq, left, 
                             rc, ck, ld, ho, fz, now, att, scans, cons, bef, 
                             mn, h, rd, gr, bnd >>

Collector(self) == GC0(self) \/ GC1(self) \/ GC2(self) \/ GC3(self)

(* Allow infinite stuttering to prevent deadlock on termination. *)
Terminating == /\ \A self \in ProcSet: pc[self] = "Done"
               /\ UNCHANGED vars

Next == (\E self \in Txns: Tx(self))
           \/ (\E self \in Hz: Horizon(self))
           \/ (\E self \in Gc: Collector(self))
           \/ Terminating

Spec == Init /\ [][Next]_vars

Termination == <>(\A self \in ProcSet: pc[self] = "Done")

\* END TRANSLATION 
=============================================================================
