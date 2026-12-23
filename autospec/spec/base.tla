---- MODULE base ----
(***************************************************************************)
(* kovan core: the lazily built slot table, thread IDs, the reservation of  *)
(* a thread's slot (pin, protected load, guard drop), retire (scan and      *)
(* insert), traversal and free, the thread exit and what runs after it.     *)
(*                                                                          *)
(* Built from the code at 8eba37a (see ../modeling-brief.md), one action    *)
(* per atomic operation on shared memory. Every line reference is to        *)
(* kovan/src/ at that revision. The model is sequentially consistent.       *)
(*                                                                          *)
(* The parts: kovan_state (state), kovan_firstuse (the table, IDs and       *)
(* pages: the code pull request #53 changes), kovan_guard (reservations),   *)
(* kovan_retire (retirement), and this module (the exit, Next, invariants). *)
(*                                                                          *)
(* Not modeled (../modeling-brief.md, 3.2): the helping slow path and the   *)
(* helper slots, escalation, memory orderings, in_reclaim and destructors   *)
(* that call kovan, the recycle feature, a retire after the exit is over    *)
(* (retire_after_exit). Of a page's bytes the model keeps which are         *)
(* written, zero or stale, not their values.                                *)
(***************************************************************************)
EXTENDS kovan_retire

\* ---------------------------------------------------------------------------
\* The exit: Handle::cleanup, guard.rs:1815-1872
\* ---------------------------------------------------------------------------

\* guard.rs:1816-1823: a thread with a batch and no ID claims one (claim_tid, not tid()).
CleanupStart(t) ==
    /\ At(t, "cu_start")
    /\ h' = [h EXCEPT ![t].exited = TRUE]
    /\ IF h[t].tid = NULL /\ h[t].batch /= NULL
       THEN Claim(t, FALSE, "cu_claimed")
       ELSE Jump(t, "cu_claimed") /\ UNCHANGED loc
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, cliV>>

\* guard.rs:1824-1835: with an ID, a live section ends here and the slot is left.
CleanupLeave(t) ==
    /\ At(t, "cu_claimed")
    /\ IF h[t].tid = NULL
       THEN /\ Return(t)
            /\ UNCHANGED h
       ELSE /\ h' = [h EXCEPT ![t].pin = 0]
            /\ Call(t, "lv_mark", "cu_left")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, cliV>>

\* guard.rs:1836-1838: what the leave took is walked.
CleanupLeft(t) ==
    /\ At(t, "cu_left")
    /\ IF IsEnt(loc[t].cap)
       THEN /\ loc' = [loc EXCEPT ![t].trav = loc[t].cap]
            /\ Call(t, "tv_swap", "cu_place")
       ELSE /\ Jump(t, "cu_place")
            /\ UNCHANGED loc
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* guard.rs:1853: what the thread holds is placed and freed.
CleanupPlace(t) ==
    /\ At(t, "cu_place")
    /\ Call(t, "pa_loop", "cu_release")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

\* guard.rs:1860-1870: the ID is released, last; the handle forgets it.
CleanupRelease(t) ==
    /\ At(t, "cu_release")
    /\ released' = released \cup {h[t].tid}
    /\ h' = [h EXCEPT ![t].tid = NULL, ![t].cEpoch = 0]
    /\ Return(t)
    /\ UNCHANGED <<tblV, nextTid, epoch, slotV, nodeV, batV, errV, loc, cliV>>

\* The thread's body ends: the sentinel's destructor runs the exit (guard.rs:1931-1935),
\* and the destructors of other thread-locals run after it.
OpExit(t) ==
    /\ At(t, "idle") /\ phase[t] = "run"
    /\ phase' = [phase EXCEPT ![t] = IF h[t].sentinel = "registered" THEN "post" ELSE "done"]
    /\ IF h[t].sentinel = "registered"
       THEN /\ h' = [h EXCEPT ![t].sentinel = "gone", ![t].exitTok = h[t].nTok]
            /\ Call(t, "cu_start", "ex_done")
       ELSE /\ h' = [h EXCEPT ![t].exitTok = h[t].nTok]
            /\ UNCHANGED <<pc, stack>>
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, guards, held>>

\* The sentinel's destructor returns (guard.rs:1931-1935).
ExitDone(t) ==
    /\ At(t, "ex_done")
    /\ Jump(t, "idle")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

\* The last thread-local destructor has run.
OpEnd(t) ==
    /\ At(t, "idle") /\ phase[t] = "post"
    /\ phase' = [phase EXCEPT ![t] = "done"]
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, pc, stack, loc, h, guards, held>>

\* ---------------------------------------------------------------------------
\* Next
\* ---------------------------------------------------------------------------

\* The steps inside an operation.
Internal(t) ==
    \/ GlobalLoad(t) \/ TableBuild(t) \/ TablePublish(t)
    \/ ClaimStart(t) \/ TidLoadHandedOut(t) \/ TidLoadWord(t) \/ TidClaim(t)
    \/ TidFreshLoad(t) \/ PageLoad(t) \/ PageAlloc(t) \/ GroupZero(t) \/ GroupPairs(t)
    \/ GroupHelp(t) \/ PagePublish(t) \/ TidFreshCas(t)
    \/ ClaimDone(t)
    \/ ActClearTag(t) \/ ActExchange(t) \/ TravSwap(t) \/ TravDec(t)
    \/ EnterActivate(t) \/ EnterReadEpoch(t) \/ EnterCold(t) \/ EnterCold2(t) \/ EnterDone(t)
    \/ UpdLoadFirst(t) \/ UpdActivated(t) \/ UpdReadEpoch(t) \/ UpdStoreEra(t)
    \/ TransReadEpoch(t)
    \/ LoadPtr(t) \/ LoadEpoch(t) \/ ColdStoreEra(t) \/ ColdLoadPtr(t) \/ ColdReadEpoch(t)
    \/ LeaveMark(t) \/ LeaveExchange(t) \/ DropLeft(t) \/ DropDrain(t) \/ Drain(t)
    \/ ReplaceNew(t) \/ ReplaceSwap(t) \/ RetireOwnNew(t)
    \/ RetireEnqueue(t) \/ RetireTried(t) \/ RetireCount(t) \/ RetireAdvance(t)
    \/ RetireDrain(t)
    \/ TryStart(t) \/ ScanReadMax(t) \/ ScanFirst(t) \/ ScanEra(t)
    \/ InsertNext(t) \/ InsertCheckFirst(t) \/ InsertCheckEra(t) \/ InsertExchange(t)
    \/ InsertRollback(t) \/ InsertLink(t) \/ InsertCheckTag(t) \/ InsertUndo(t)
    \/ InsertAdjust(t)
    \/ PlaceLoop(t) \/ PlaceAdvance(t) \/ PlaceDrain(t) \/ PlaceCheck(t)
    \/ FlushStart(t) \/ FlushPlace(t)
    \/ CleanupStart(t) \/ CleanupLeave(t) \/ CleanupLeft(t) \/ CleanupPlace(t)
    \/ CleanupRelease(t) \/ ExitDone(t)

\* The operations a thread's own code starts.
Op(t) ==
    \/ OpPin(t)
    \/ \E g \in guards[t] : OpLoad(t, g) \/ OpDrop(t, g) \/ OpReplace(t, g)
    \/ OpRetireOwn(t) \/ OpFlush(t) \/ OpExit(t) \/ OpEnd(t)

Next == \E t \in Threads : Internal(t) \/ Op(t)

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* Invariants
\* ---------------------------------------------------------------------------

\* One table: every handle that has one has the published one, which is never freed;
\* a table that lost is freed or still private.
TableOne ==
    /\ \A t \in Threads : h[t].global /= NULL => (h[t].global = table /\ table /= NULL)
    /\ table /= NULL => tableSt[table] = "published"
    /\ \A t \in Threads : tableSt[t] = "published" => table = t

\* Until a table is published, nothing of a table is written: no page, no ID.
TableZeroUntilPublished ==
    table = NULL =>
        /\ nextTid = 0 /\ released = {}
        /\ \A p \in 0..(NumPages - 1) : pagePtr[p] = NULL

\* A page pointer names the one page published for that index, and every byte of a
\* published page is written: each group's words are an inactive group's and the bytes
\* between them are zero. A page that lost is freed, or still private to its builder.
PageWholeWhenPublished ==
    /\ \A p \in 0..(NumPages - 1) :
          pagePtr[p] /= NULL => (pagePtr[p][2] = p /\ pageSt[pagePtr[p]] = "published")
    /\ \A pg \in PageIds :
          pageSt[pg] = "published" =>
              /\ pagePtr[pg[2]] = pg
              /\ \A g \in Groups : GroupWhole(pageMem[pg][g])
    /\ \A pg \in PageIds :
          pageSt[pg] \in {"none", "freed"} => \A g \in Groups : pageMem[pg][g] = GroupNone

\* Every ID handed out has its page: a scan never reaches a page that is not there.
PageBeforeId ==
    /\ \A i \in Ids : i < nextTid => pagePtr[PageOf(i)] /= NULL
    /\ ~nullDeref

\* No two threads hold one ID, and an ID a thread holds is not released.
IdUnique ==
    /\ \A t1, t2 \in Threads : (t1 /= t2 /\ h[t1].tid /= NULL) => h[t1].tid /= h[t2].tid
    /\ \A t \in Threads : h[t].tid /= NULL => (h[t].tid \notin released /\ h[t].tid < nextTid)
    /\ nextTid <= MaxIds
    /\ \A i \in released : i < nextTid

\* A slot whose era word is not tagged (a section is on it) belongs to a thread that
\* holds its ID, and the slot of a released ID is left (its list word is INVPTR, or for
\* a moment a node that a retire is taking out again): only the holder of an ID activates
\* or leaves its slot.
SlotOwnerOnly ==
    /\ \A i \in Ids : ~tagged[i] => \E t \in Threads : h[t].tid = i
    /\ \A i \in released : tagged[i] /\ first[i] /= EMPTY

\* A thread that holds a guard, between its operations, has an ID and an active slot
\* (kovan::Guard: "While a Guard exists, the thread's reservation slot is active").
GuardImpliesActive ==
    \A t \in Threads :
        (pc[t] = "idle" /\ guards[t] /= {}) => (h[t].tid /= NULL /\ first[h[t].tid] /= INV)

\* What a thread loaded through a guard it still holds is not freed.
NoFreeUnderGuard ==
    \A t \in Threads : \A x \in held[t] : x[1] \in guards[t] => nodeSt[x[2]] /= "freed"

\* The guards a thread made after its exit (in thread-local destructors that run later).
PostExitGuards(t) ==
    IF phase[t] = "run" THEN {} ELSE {g \in guards[t] : g > h[t].exitTok}

\* A guard made by a pin after the exit keeps its section for as long as it is held, and
\* what was loaded through it is not freed. (Narrower than the two above: these leave out
\* a guard that was made before the exit and kept past it.)
PostExitGuardActive ==
    \A t \in Threads :
        (pc[t] = "idle" /\ PostExitGuards(t) /= {}) =>
            (h[t].tid /= NULL /\ first[h[t].tid] /= INV)

NoFreeUnderPostExitGuard ==
    \A t \in Threads : \A x \in held[t] :
        x[1] \in PostExitGuards(t) => nodeSt[x[2]] /= "freed"

\* A batch is freed with its count at zero, once; a count is never taken below zero and
\* no entry is walked twice.
FreedOnce ==
    /\ \A b \in Batches : bSt[b] \in {"cached", "freed"} => refs[b] = 0
    /\ \A b \in Batches : adj[b] => refs[b] >= 0
    /\ ~badTrav

\* No panic inside a thread-local destructor.
NoAbort == ~aborted

\* No thread ran out of IDs (for the configurations that hand out fewer than MaxIds).
NoPanic == \A t \in Threads : ~h[t].panicked

AllDone == \A t \in Threads : phase[t] = "done" /\ pc[t] = "idle"
NoGuardLeft == \A t \in Threads : guards[t] = {}

\* At rest (every thread ended, no guard forgotten): every retired value is freed.
NoLoss ==
    (AllDone /\ NoGuardLeft) => \A n \in NodeIds : nodeSt[n] /= "retired"

\* At rest: every ID handed out is back, and every slot is left.
IdBack ==
    (AllDone /\ NoGuardLeft) =>
        /\ \A t \in Threads : h[t].tid = NULL
        /\ released = {i \in Ids : i < nextTid}
        /\ \A i \in Ids : first[i] = INV

TypeOK ==
    /\ nextTid \in 0..MaxIds
    /\ released \subseteq Ids
    /\ \A t \in Threads : pc[t] /= "aborted" \/ aborted

====
