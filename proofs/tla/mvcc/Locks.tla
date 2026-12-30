------------------------------- MODULE Locks -------------------------------
(***************************************************************************)
(* The lock of one key as a transaction takes it: `claim` of               *)
(* kovan-mvcc/src/lock_table.rs, which `LockTable::try_lock` and           *)
(* `InMemoryStorage::put_lock` both call.                                  *)
(*                                                                         *)
(* The map's entry for the key is `lock`: the transaction that holds it,   *)
(* or `None`. Each step of a process is one call of the map, which is      *)
(* linearizable (proofs/tla/hopscotch): `insert_if_absent` (LK1) and       *)
(* `replace_if` (LK2). A releaser takes whatever lock is there, as         *)
(* `LockTable::unlock` and `Storage::delete_lock` do for any caller.       *)
(*                                                                         *)
(* Mvcc.tla has the commit's own use of the lock (its label PL), where a   *)
(* transaction locks a key once. This module has what the public calls     *)
(* allow besides: a transaction that locks a key it holds.                 *)
(*                                                                         *)
(* `Mutation` puts back one wrong rule; see README.md.                     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Txns,       \* the transactions that claim the key
          Claims,     \* how many times each of them claims it
          Releases,   \* how many times the releaser takes the lock away
          Mutation

None == 0
ASSUME None \notin Txns

(* --algorithm Locks {
variables lock = None,                    \* the key's entry in the map
          told = [t \in Txns |-> FALSE],  \* ghost: answered Ok, and no release since
          again = FALSE;                  \* ghost: a second lock found the key released

fair process (txn \in Txns)
variable left = Claims;
{
T0: while (left > 0) {
      left := left - 1;
LK1:  \* `insert_if_absent`: a free key is claimed.
      if (lock = None) {
        lock := self; told[self] := TRUE;
      } else if (lock # self) {
        skip;  \* LockConflict: another transaction holds the key
      } else if (Mutation = "relock_overwrites") {
LKW:    \* The wrong rule: the new record is put with a plain insert, whoever holds the key by now.
        lock := self; told[self] := TRUE;
      } else {
LK2:    \* `replace_if`: the record goes over the transaction's own lock, and over no other.
        if (lock = self) {
          told[self] := TRUE;
        } else if (lock = None) {
          again := TRUE;
          goto LK1;
        } else {
          skip;  \* LockConflict: released and taken by another since LK1
        }
      }
    }
}

fair process (releaser = None)
variable takes = Releases;
{
R0: while (takes > 0) {
      takes := takes - 1;
      lock := None;
      told := [t \in Txns |-> FALSE];
    }
}
} *)
\* BEGIN TRANSLATION
VARIABLES lock, told, again, pc, left, takes

vars == << lock, told, again, pc, left, takes >>

ProcSet == (Txns) \cup {None}

Init == (* Global variables *)
        /\ lock = None
        /\ told = [t \in Txns |-> FALSE]
        /\ again = FALSE
        (* Process txn *)
        /\ left = [self \in Txns |-> Claims]
        (* Process releaser *)
        /\ takes = Releases
        /\ pc = [self \in ProcSet |-> CASE self \in Txns -> "T0"
                                        [] self = None -> "R0"]

T0(self) == /\ pc[self] = "T0"
            /\ IF left[self] > 0
                  THEN /\ left' = [left EXCEPT ![self] = left[self] - 1]
                       /\ pc' = [pc EXCEPT ![self] = "LK1"]
                  ELSE /\ pc' = [pc EXCEPT ![self] = "Done"]
                       /\ left' = left
            /\ UNCHANGED << lock, told, again, takes >>

LK1(self) == /\ pc[self] = "LK1"
             /\ IF lock = None
                   THEN /\ lock' = self
                        /\ told' = [told EXCEPT ![self] = TRUE]
                        /\ pc' = [pc EXCEPT ![self] = "T0"]
                   ELSE /\ IF lock # self
                              THEN /\ TRUE
                                   /\ pc' = [pc EXCEPT ![self] = "T0"]
                              ELSE /\ IF Mutation = "relock_overwrites"
                                         THEN /\ pc' = [pc EXCEPT ![self] = "LKW"]
                                         ELSE /\ pc' = [pc EXCEPT ![self] = "LK2"]
                        /\ UNCHANGED << lock, told >>
             /\ UNCHANGED << again, left, takes >>

LKW(self) == /\ pc[self] = "LKW"
             /\ lock' = self
             /\ told' = [told EXCEPT ![self] = TRUE]
             /\ pc' = [pc EXCEPT ![self] = "T0"]
             /\ UNCHANGED << again, left, takes >>

LK2(self) == /\ pc[self] = "LK2"
             /\ IF lock = self
                   THEN /\ told' = [told EXCEPT ![self] = TRUE]
                        /\ pc' = [pc EXCEPT ![self] = "T0"]
                        /\ again' = again
                   ELSE /\ IF lock = None
                              THEN /\ again' = TRUE
                                   /\ pc' = [pc EXCEPT ![self] = "LK1"]
                              ELSE /\ TRUE
                                   /\ pc' = [pc EXCEPT ![self] = "T0"]
                                   /\ again' = again
                        /\ told' = told
             /\ UNCHANGED << lock, left, takes >>

txn(self) == T0(self) \/ LK1(self) \/ LKW(self) \/ LK2(self)

R0 == /\ pc[None] = "R0"
      /\ IF takes > 0
            THEN /\ takes' = takes - 1
                 /\ lock' = None
                 /\ told' = [t \in Txns |-> FALSE]
                 /\ pc' = [pc EXCEPT ![None] = "R0"]
            ELSE /\ pc' = [pc EXCEPT ![None] = "Done"]
                 /\ UNCHANGED << lock, told, takes >>
      /\ UNCHANGED << again, left >>

releaser == R0

(* Allow infinite stuttering to prevent deadlock on termination. *)
Terminating == /\ \A self \in ProcSet: pc[self] = "Done"
               /\ UNCHANGED vars

Next == releaser
           \/ (\E self \in Txns: txn(self))
           \/ Terminating

Spec == /\ Init /\ [][Next]_vars
        /\ \A self \in Txns : WF_vars(txn(self))
        /\ WF_vars(releaser)

Termination == <>(\A self \in ProcSet: pc[self] = "Done")

\* END TRANSLATION

\* A transaction that was answered Ok holds the key until somebody releases it.
HolderHolds == \A t \in Txns : told[t] => lock = t
\* No two transactions are answered Ok for the key with no release between.
OneHolder == Cardinality({t \in Txns : told[t]}) <= 1
\* Witness: a second lock finds the key released and claims it again.
NoClaimAgainW == ~again
=============================================================================
