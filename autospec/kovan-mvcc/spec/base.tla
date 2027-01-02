---- MODULE base ----
(***************************************************************************)
(* kovan-mvcc: transactions over versioned keys (Percolator), their three   *)
(* isolation levels, garbage collection, the in-flight registry of          *)
(* external apply, and what a transaction that unwinds leaves behind.       *)
(*                                                                          *)
(* Built from the code at db65b61 (see ../modeling-brief.md), one action    *)
(* for each call of the timestamp oracle, the storage, a registry or the    *)
(* mutex. The model is sequentially consistent.                             *)
(*                                                                          *)
(* The parts: mvcc_state (state), mvcc_txn (a transaction), mvcc_env (the   *)
(* collector, external apply, a resolver), and this module (properties).    *)
(* LockTable, which the transactions do not use, is lock_table.tla.         *)
(*                                                                          *)
(* Not modeled (../modeling-brief.md, 3.2): the inside of the maps, memory  *)
(* orderings, the number of looks and the sleeps of the backoff, several    *)
(* KovanMVCC over one storage, bytes.                                       *)
(***************************************************************************)
EXTENDS mvcc_env

Init == StateInit

\* ---------------------------------------------------------------------------
\* Types
\* ---------------------------------------------------------------------------

Kinds == {"put", "del"}
TypeOK ==
    /\ oracle \in Nat /\ issued \in Nat /\ epoch \in Nat /\ badTs \in BOOLEAN
    /\ \A k \in Keys :
          /\ locks[k] = NoLock \/ (locks[k].t \in Txns /\ locks[k].kind \in Kinds)
          /\ \A r \in recs[k] : r.ts \in 1..oracle /\ r.start \in 1..oracle /\ r.kind \in Kinds \cup {"rb"}
          /\ gone[k] \cap recs[k] = {}
    /\ \A t \in Txns :
          /\ tx[t].lvl \in {"none", "RC", "RR", "SER"}
          /\ tx[t].start \in 0..oracle /\ tx[t].commit \in 0..oracle
          /\ active[t] \in -1..oracle /\ inflight[t] \in -1..oracle
          /\ pc[t] = "off" <=> tx[t].lvl = "none"
    /\ ssi \in Txns \cup {NULL}
\* A read is never at a key its own transaction holds locked: the branch 551-557 is not
\* reached, so leaving it out loses nothing.
ReadHoldsNoLock == \A t \in Txns : pc[t] \in {"run", "rd_ts", "rd_max", "rd_lock", "rd_rec", "rd_data"} => held[t] = {}

\* ---------------------------------------------------------------------------
\* Isolation, over what was read and what was committed
\* ---------------------------------------------------------------------------

\* A transaction is committed once its primary's record is written.
Committed == {t \in Txns : tx[t].pt}
Finished(t) == pc[t] = "done" /\ tx[t].err = ""

TsUnique == ~badTs

\* A value read was written by a transaction past its commit point, at or below the read.
NoDirtyRead ==
    \A t \in Txns : \A r \in reads[t] :
        r.val > 0 => \E u \in Committed : tx[u].start = r.val /\ tx[u].commit <= r.ts

\* A read answers the version of its snapshot, and no commit enters the snapshot later. (A
\* version whose data is gone is DataPresent's.)
SnapshotRead ==
    \A t \in Txns : \A r \in reads[t] :
        LET v == VersionAt(r.k, r.ts) IN
        /\ r.ver = v.ts
        /\ r.val /= NONE => r.val = IF v.kind = "put" THEN v.start ELSE 0

\* Of two committed writers of one key, one began after the other committed.
FirstCommitterWins ==
    \A t, u \in Committed :
        t /= u /\ Written(t) \cap Written(u) /= {} =>
            tx[t].commit < tx[u].start \/ tx[u].commit < tx[t].start

\* A committed transaction that read a key and wrote it wrote the version right after the one
\* it read.
NoLostUpdate ==
    \A t \in Committed : \A r \in reads[t] :
        r.k \in Written(t) =>
            ~\E u \in Committed \ {t} :
                /\ r.k \in Written(u)
                /\ r.ver < tx[u].commit /\ tx[u].commit < tx[t].commit

\* The serialization graph: t's version came before u's, u read t's version, or t is Serializable
\* and read a version that u's came after. With every transaction Serializable it has no cycle
\* exactly when the history is serializable; with levels mixed it holds what each asked for
\* (Adya, Liskov and O'Neil, Generalized Isolation Level Definitions: mixing-correct).
Precedes(t, u) ==
    \/ \E k \in Written(t) \cap Written(u) : tx[t].commit < tx[u].commit
    \/ \E r \in reads[u] : r.ver > 0 /\ r.ver = tx[t].commit
    \/ tx[t].lvl = "SER" /\ \E r \in reads[t] : r.k \in Written(u) /\ r.ver < tx[u].commit
InHistory == Committed \cup {t \in Txns : Finished(t)}
SerialOrder ==
    \A C \in SUBSET InHistory :
        C /= {} => \E u \in C : \A t \in C \ {u} : ~Precedes(t, u)
SerialWhenAll == (\A t \in InHistory : tx[t].lvl = "SER") => SerialOrder
\* The order the code means: a writer at its commit_ts, a reader at its start_ts. Stronger
\* than SerialOrder.
SerialAtCommit ==
    \A t \in Committed : tx[t].lvl = "SER" =>
        \A r \in reads[t] :
            ~\E u \in Committed \ {t} :
                /\ r.k \in Written(u)
                /\ r.ver < tx[u].commit /\ tx[u].commit < tx[t].commit

\* Of transactions that all write and all commit, one succeeds. For configurations in which nobody
\* gives up waiting.
OneCommits == (\A t \in Txns : pc[t] = "done") => Committed /= {}

\* ---------------------------------------------------------------------------
\* The commit protocol
\* ---------------------------------------------------------------------------

\* Nothing of a transaction is committed before its primary is, and all at one commit_ts.
PrimaryDecides ==
    \A k \in Keys : \A r \in Versions(k) :
        \E u \in Committed : r.start = tx[u].start /\ r.ts = tx[u].commit /\ k \in Written(u)
\* What a transaction answered is what happened. A commit that panicked answered nothing: all of
\* it is there or none, by its commit point. (In the crate it ends "dead", with what it left: D-1.)
AllOrNothing ==
    \A t \in Txns : pc[t] = "done" =>
        IF tx[t].err = "" \/ (tx[t].err = "panic" /\ t \in Committed)
        THEN \A k \in Written(t) : HasRecord(t, k)
        ELSE \A k \in Keys : ~\E r \in Versions(k) : r.start = tx[t].start /\ tx[t].start > 0
\* A key of a committed transaction shows its record, or is still locked for it: readers of it
\* wait or give up, and never see half a commit. Holds for one that stopped for good, too.
HalfCommitLocked ==
    \A t \in Committed : \A k \in Written(t) : HasRecord(t, k) \/ locks[k].t = t
\* A lock is its holder's until the holder removes it.
LockHeld == \A t \in Txns : pc[t] /= "dead" => \A k \in held[t] : locks[k].t = t
\* Whoever changes a key's records or data (the collector aside) holds the key's lock, and adds
\* what is newer than all that is there. Not so in the crate, whose rollback gives the lock back
\* first; with "undo_first" a key's lists have one writer at a time and grow at one end. After a
\* panic the suggested fix of D-1 can write a record a second time: that one is there already.
Adding(t) ==
    CASE pc[t] = "pw_data" -> tx[t].todo
      [] pc[t] = "cp_put" -> {tx[t].prim}
      [] pc[t] = "cs_put" -> tx[t].todo
      [] pc[t] \in {"rb_ddata", "rb_rec"} -> {tx[t].k}
      [] OTHER -> {}
HolderWrites == \A t \in Txns : \A k \in Adding(t) : locks[k].t = t
NewestAt(t, k, ts) ==
    \A r \in recs[k] : r.ts < ts \/ (tx[t].err = "panic" /\ r.ts = ts /\ r.start = tx[t].start)
AddsNewest ==
    \A t \in Txns : \A k \in Adding(t) :
        /\ pc[t] \in {"cp_put", "cs_put"} => NewestAt(t, k, tx[t].commit)
        /\ pc[t] = "rb_rec" => NewestAt(t, k, tx[t].start)
        /\ pc[t] = "pw_data" => \A s \in data[k] : s < tx[t].start

\* ---------------------------------------------------------------------------
\* Collection and external apply
\* ---------------------------------------------------------------------------

DataPresent == \A t \in Txns : \A r \in reads[t] : r.val /= NONE
\* No transaction that has a start_ts and still reads or commits, nor one that begins later, is
\* below a watermark.
WatermarkSound ==
    /\ gc.top <= oracle
    /\ \A t \in Txns :
          tx[t].start > 0 /\ ~Ended(t) /\ pc[t] \notin {"ap_apply", "ap_mark"} => gc.top <= tx[t].start
\* The version a read at a watermark finds, and so that of any read above it, is still there
\* (storage.rs:220-222).
KeptAbove == \A k \in Keys : VersionAt(k, gc.top) \notin gone[k]
\* Every commit at or below an answered horizon is visible: applied by the embedder, or (without
\* external apply) recorded on every key.
Settled(u) == IF External THEN u \in applied ELSE \A k \in Written(u) : HasRecord(u, k)
HorizonSettled ==
    \A t \in Txns : tx[t].hz /= NONE =>
        \A u \in Txns :
            /\ tx[u].commit > 0 /\ tx[u].commit <= tx[t].hz
            /\ tx[u].err = ""
            => Settled(u)
\* What a live reader needs at its horizon is still there.
HorizonKept ==
    \A t \in Txns : tx[t].hz /= NONE /\ ~Ended(t) =>
        \A k \in Keys : VersionAt(k, tx[t].hz) \notin gone[k]

\* ---------------------------------------------------------------------------
\* At rest
\* ---------------------------------------------------------------------------

AllEnded == \A t \in Txns : pc[t] = "off" \/ Ended(t)
NoOrphanLock == AllEnded => \A k \in Keys : locks[k] = NoLock
NoOrphanData ==
    AllEnded => \A k \in Keys : \A s \in data[k] : \E r \in Versions(k) : r.start = s
NoOrphanActive == AllEnded => \A t \in Txns : active[t] = NONE
NoOrphanInflight == AllEnded => \A t \in Txns : inflight[t] = NONE
NoOrphan == NoOrphanLock /\ NoOrphanData /\ NoOrphanActive /\ NoOrphanInflight /\ (AllEnded => ssi = NULL)
\* After a resolver removed every lock of a dead transaction, all of it is there or nothing.
Resolved(t) == pc[t] = "dead" /\ rs.pc = "idle" /\ \A k \in Keys : locks[k].t /= t
ResolvedWhole ==
    \A t \in Txns : Resolved(t) =>
        (\A k \in Written(t) : HasRecord(t, k)) \/ (\A k \in Written(t) : ~HasRecord(t, k))
ResolvedData ==
    \A t \in Txns : Resolved(t) => \A k \in Written(t) : HasRecord(t, k) \/ tx[t].start \notin data[k]
====
