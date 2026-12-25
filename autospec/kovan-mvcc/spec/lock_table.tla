---- MODULE lock_table ----
(***************************************************************************)
(* LockTable, kovan-mvcc/src/lock_table.rs:28-92, at db65b61, one action    *)
(* for each operation on its map. A thread locks and unlocks for a          *)
(* transaction, and two threads may serve one transaction (the table is     *)
(* shared by reference and a lock names its transaction, not its thread).   *)
(* InMemoryStorage::put_lock and delete_lock (storage.rs:120-140) are the   *)
(* same code. The transactions of percolator.rs lock a key once each, so    *)
(* the second step of try_lock is never theirs.                             *)
(*                                                                          *)
(* Not modeled: get_lock, is_locked_by and has_lock_before (69-91) are one  *)
(* lookup each and change nothing.                                          *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS Threads, TxnOf(_), Keys, NULL, Seeded, Fixed

VARIABLES
    table,  \* the map: a key's lock names its transaction
    at,     \* where a thread is: [pc, k]
    owns    \* (no code holds this) the transactions told that they hold a key, that have not
            \* unlocked it
lvars == <<table, at, owns>>

Idle == [pc |-> "idle", k |-> 0]
LockInit ==
    /\ table = [k \in Keys |-> NULL]
    /\ at = [p \in Threads |-> Idle]
    /\ owns = [k \in Keys |-> {}]

Took(p, k) ==
    /\ table' = [table EXCEPT ![k] = TxnOf(p)]
    /\ owns' = [owns EXCEPT ![k] = @ \cup {TxnOf(p)}]
    /\ at' = [at EXCEPT ![p] = Idle]

\* 52-54, 58-63: insert_if_absent takes a free key, and else answers the lock that is there:
\* another transaction's is the conflict, its own is written again.
Claim(p, k) ==
    IF table[k] = NULL
    THEN IF "claim_in_two" \in Seeded
         THEN at' = [at EXCEPT ![p] = [pc |-> "insert", k |-> k]] /\ UNCHANGED <<table, owns>>
         ELSE Took(p, k)
    ELSE IF table[k] = TxnOf(p)
    THEN at' = [at EXCEPT ![p] = [pc |-> "insert", k |-> k]] /\ UNCHANGED <<table, owns>>
    ELSE at' = [at EXCEPT ![p] = Idle] /\ UNCHANGED <<table, owns>>
OpTryLock(p, k) == at[p].pc = "idle" /\ Claim(p, k)
\* 55-57: insert writes whatever is there. Fixed D-6: only its own lock is written again, and
\* another try is made when it is gone.
Insert(p) ==
    /\ at[p].pc = "insert"
    /\ IF "D-6" \in Fixed /\ table[at[p].k] /= TxnOf(p) THEN Claim(p, at[p].k)
       ELSE Took(p, at[p].k)
\* 75-77: remove, whatever is there. A transaction unlocks what it was told it holds.
OpUnlock(p, k) ==
    /\ at[p].pc = "idle" /\ TxnOf(p) \in owns[k]
    /\ table' = [table EXCEPT ![k] = NULL]
    /\ owns' = [owns EXCEPT ![k] = @ \ {TxnOf(p)}]
    /\ UNCHANGED at

LockTypeOK ==
    /\ \A k \in Keys : table[k] = NULL \/ \E p \in Threads : table[k] = TxnOf(p)
    /\ \A p \in Threads : at[p].pc \in {"idle", "insert"}
\* A key has one holder, and the holder's lock is the one in the table.
OneHolder ==
    \A k \in Keys :
        /\ Cardinality(owns[k]) <= 1
        /\ \A x \in owns[k] : table[k] = x
====
