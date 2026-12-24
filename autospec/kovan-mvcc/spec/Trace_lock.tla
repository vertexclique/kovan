---- MODULE Trace_lock ----
(***************************************************************************)
(* Trace validation of lock_table.tla against the instrumented LockTable    *)
(* (../harness): is a recorded run a behaviour of the model? How a run is   *)
(* searched is in timebox.tla.                                              *)
(***************************************************************************)
EXTENDS lock_table, timebox
LOCAL INSTANCE IOUtils

\* Each thread serves one transaction, all of them numbered from 1.
Serves(p) == Trc.serves[p]
TraceKeys == 1..Trc.keys

\* Who was at the key when the call came to it (0: nobody).
At(k) == IF table[k] = NULL THEN 0 ELSE table[k]
Match(p) ==
    LET e == Ev(p) IN
    CASE e.event = "Claim"  -> OpTryLock(p, e.k) /\ e.holder = At(e.k)
      [] e.event = "Insert" -> Insert(p) /\ e.k = at[p].k /\ e.holder = At(e.k)
      [] e.event = "Unlock" -> OpUnlock(p, e.k) /\ e.holder = At(e.k)
      \* The table after the run, as the main thread read it.
      [] e.event = "Final"  -> (\A k \in Keys : e.locks[k] = At(k)) /\ UNCHANGED lvars
      [] OTHER -> FALSE

TraceInit == LockInit /\ CurInit
TraceNext == \E p \in TraceThreads : Viable(p) /\ Match(p) /\ Advance(p)
TraceSpec == TraceInit /\ [][TraceNext]_<<lvars, cur>>

\* With FINDING set (findings.sh): what D-6 breaks.
FindingHolds == "FINDING" \in DOMAIN IOEnv => OneHolder
====
