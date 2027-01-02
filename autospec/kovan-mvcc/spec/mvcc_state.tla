---- MODULE mvcc_state ----
(***************************************************************************)
(* kovan-mvcc: the shared state, one transaction's own state, and the       *)
(* helpers every other module uses. See base.tla for what the model is      *)
(* built from. Line references are to kovan-mvcc/src/percolator.rs unless    *)
(* they name another file of kovan-mvcc/src/.                               *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Txns,         \* the transactions. Their IDs are random in the code (uuid v4, 419);
                  \* here they are distinct
    Keys,         \* positive integers: prewrite locks keys in their order (746)
    NULL,
    External,     \* TRUE: set_external_apply(true), 321-323
    ScanRetries,  \* passes of InflightWriteRegistry::min_ts (161): 64 in the code
    SpinCap,      \* looks of safe_read_ts before it pins (358): 40 in the code
    MaxAge,       \* -1: the collector uses gc_watermark. Else min_active_ts_bounded
                  \* with this max_age
    Seeded,       \* defects planted in the model, by name; {} is the code as it is
    Fixed         \* suggested fixes applied, by finding ("D-1"), and parts of the commit planned
                  \* without the mutex ("next" and others, mvcc_txn.tla); {} is the code as it is

VARIABLES
    oracle,    \* LocalTimestampOracle::counter, timestamp_oracle.rs:15
    issued,    \* KovanMVCC::issued, 229
    locks,     \* InMemoryStorage::locks, storage.rs:90
    recs,      \* InMemoryStorage::writes, storage.rs:93: a key's records
    data,      \* InMemoryStorage::data, storage.rs:96: the start_ts of a key's versions.
               \* A version's value is named by the start_ts it was written under
    active,    \* ActiveTxnRegistry::txns, 20
    inflight,  \* InflightWriteRegistry::writers, 114
    epoch,     \* InflightWriteRegistry::insert_epoch, 122
    ssi,       \* KovanMVCC::ssi_commit_lock, 236: its holder
    pc,        \* where a transaction is
    tx,        \* a transaction's own state (Txn, 458-484, and the locals of its call)
    sr,        \* the locals of a safe_read_ts call (347-382)
    gc,        \* the collector
    rs,        \* a resolver of other transactions' locks (an embedder's, not in the crate)
    \* What no code holds, for the properties:
    reads,     \* what each read answered
    held,      \* the keys a transaction locked and has not unlocked
    gone,      \* the commit records a collection removed
    applied,   \* external apply: the transactions whose effects the embedder applied
    badTs      \* a timestamp was handed out that is not above all before it

oraV  == <<oracle, badTs>>
storV == <<locks, recs, data, held, gone>>
regV  == <<active, inflight, epoch>>
envV  == <<gc, rs, applied>>
txV   == <<pc, tx, reads, sr>>
vars  == <<oracle, badTs, issued, locks, recs, data, held, gone, active, inflight, epoch,
           ssi, gc, rs, applied, pc, tx, reads, sr>>

NONE == -1                       \* no timestamp, in a registry or a local

NoLock == [t |-> NULL, start |-> 0, kind |-> "none"]
NoRec  == [ts |-> 0, start |-> 0, kind |-> "none"]
Commit(ts, start, kind) == [ts |-> ts, start |-> start, kind |-> kind]
Rollback(start) == [ts |-> start, start |-> start, kind |-> "rb"]

Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Max(S) == CHOOSE x \in S : \A y \in S : x >= y
Least(a, b) == IF a = NONE THEN b ELSE IF b = NONE THEN a ELSE Min({a, b})

NewTx ==
    [lvl    |-> "none",          \* isolation_level, 479
     start  |-> 0,               \* start_ts, 460
     commit |-> 0,               \* commit_ts, 718
     buf    |-> [k \in Keys |-> "no"], \* writes, 473: "put" or "del" when buffered
     prim   |-> 0,               \* primary_key, 475
     rset   |-> {},              \* read_set, 481
     flag   |-> FALSE,           \* committed, 477
     pt     |-> FALSE,           \* the primary's record is written: the commit point
     err    |-> "",              \* the error the call ends with
     hz     |-> NONE,            \* the horizon safe_read_ts answered
     tmp    |-> 0,               \* a loaded timestamp: begin's bound, a read's read_ts
     old    |-> NONE,            \* (seeded oracle only) the counter as loaded
     k      |-> 0,               \* the key the call is at
     rec    |-> NoRec,           \* the record a read found
     todo   |-> {},              \* the keys a loop has left
     acq    |-> {}]              \* acquired_locks, 768
NewSr ==
    [now |-> 0, att |-> 0, try |-> 0, e |-> 0, seen |-> {}, min |-> NONE, cons |-> NONE]
NewGc ==
    [pc |-> "idle", bound |-> 0, min |-> NONE, seen |-> {}, w |-> 0, top |-> 0,
     todo |-> {}, k |-> 0, keep |-> 0]
NewRs == [pc |-> "idle", k |-> 0, u |-> NULL, ts |-> 0]

StateInit ==
    /\ oracle = 0 /\ badTs = FALSE /\ issued = 0
    /\ locks = [k \in Keys |-> NoLock]
    /\ recs = [k \in Keys |-> {}]
    /\ data = [k \in Keys |-> {}]
    /\ gone = [k \in Keys |-> {}]
    /\ held = [t \in Txns |-> {}]
    /\ active = [t \in Txns |-> NONE]
    /\ inflight = [t \in Txns |-> NONE]
    /\ epoch = 0
    /\ ssi = NULL
    /\ pc = [t \in Txns |-> "off"]
    /\ tx = [t \in Txns |-> NewTx]
    /\ reads = [t \in Txns |-> {}]
    /\ sr = [t \in Txns |-> NewSr]
    /\ gc = NewGc
    /\ rs = NewRs
    /\ applied = {}

\* ---------------------------------------------------------------------------
\* The storage's calls. InMemoryStorage makes each one atomic: the lock map's operations
\* are linearizable, a key's records and its data are each under a mutex of their own.
\* ---------------------------------------------------------------------------

IsCommit(r) == r.kind \in {"put", "del"}
Latest(S) == IF S = {} THEN NoRec ELSE CHOOSE r \in S : \A x \in S : x.ts <= r.ts

\* get_latest_commit, storage.rs:170-182: Rollback records skipped.
LatestCommit(k, ts) == Latest({r \in recs[k] : IsCommit(r) /\ r.ts <= ts})
\* get_latest_write(key, u64::MAX), storage.rs:158-167: any kind.
LatestRecord(k) == Latest(recs[k])
\* put_write, storage.rs:142-155: a map from the timestamp to the record.
WithRecord(k, r) == [recs EXCEPT ![k] = {x \in @ : x.ts /= r.ts} \cup {r}]

\* ---------------------------------------------------------------------------
\* A transaction's own state
\* ---------------------------------------------------------------------------

Goto(t, l) == pc' = [pc EXCEPT ![t] = l]
Written(t) == {k \in Keys : tx[t].buf[k] /= "no"}
Puts(t) == {k \in Keys : tx[t].buf[k] = "put"}
Ended(t) == pc[t] \in {"done", "dead"}
\* The locals of a finished transaction are forgotten.
Rest(r) == [r EXCEPT !.tmp = 0, !.old = NONE, !.k = 0, !.rec = NoRec, !.todo = {}, !.acq = {},
                     !.rset = {}]

\* The versions a key ever had, collected ones too.
Versions(k) == {r \in recs[k] : IsCommit(r)} \cup gone[k]
VersionAt(k, ts) == Latest({r \in Versions(k) : r.ts <= ts})
HasRecord(t, k) == \E r \in Versions(k) : r.start = tx[t].start /\ r.ts = tx[t].commit

====
