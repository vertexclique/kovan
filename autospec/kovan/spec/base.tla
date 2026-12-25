---- MODULE base ----
(****************************************************************************)
(* kovan core: the lazily built slot table, thread IDs, the reservation of  *)
(* a thread's slot (pin, protected load, guard drop), retire (scan and      *)
(* insert), traversal and free, the thread exit and what runs after it.     *)
(*                                                                          *)
(* Built from the code at 20b660f (the first version, of 8eba37a, from      *)
(* ../modeling-brief.md), one action per atomic operation on shared memory. *)
(* Every line reference is to kovan/src/ at that revision. The model is     *)
(* sequentially consistent.                                                 *)
(*                                                                          *)
(* The parts: kovan_state (state), kovan_firstuse (the table, IDs and       *)
(* pages), kovan_guard (reservations), kovan_retire (retirement, and the    *)
(* destructors of the values a free runs), and this module (the exit, Next, *)
(* invariants).                                                             *)
(*                                                                          *)
(* Not modeled (../modeling-brief.md, 3.2): the helping slow path and the   *)
(* helper slots, escalation, memory orderings, the recycle feature, and     *)
(* destructors that call kovan inside the temporary handle of a retire made *)
(* once the exit is over (retire_after_exit). Of a page's bytes the model   *)
(* keeps which are written, zero or stale, not their values.                *)
(****************************************************************************)
EXTENDS kovan_retire

\* ---------------------------------------------------------------------------
\* The exit: Handle::cleanup, exit_held and exit_no_id, guard.rs:1949-2059
\* ---------------------------------------------------------------------------

\* ExitHeld: a guard of the thread is live, so its section goes on. The exit is owed (late),
\* and what the thread retired is submitted now, by a flush. Otherwise in_reclaim is set, and
\* a thread with a batch and no ID claims one (exit_no_id: its cleanup, run again once it has
\* an ID, is the rest of this exit).
CleanupStart(t) ==
    /\ At(t, "cu_start")
    /\ IF h[t].pin > 0 /\ "exit_ends_section" \notin Seeded
       THEN /\ h' = [h EXCEPT ![t].exited = TRUE, ![t].late = TRUE]
            /\ Jump(t, "fl_start")
            /\ UNCHANGED loc
       ELSE LET l == [loc[t] EXCEPT !.oadv = OuterAdv(t)] IN
            /\ h' = [h EXCEPT ![t].exited = TRUE, ![t].recl = TRUE, ![t].pin = 0]
            /\ IF h[t].tid = NULL /\ h[t].batch /= NULL
               THEN ClaimWith(t, "exit", <<"cu_claimed">>, l)
               ELSE Jump(t, "cu_claimed") /\ loc' = [loc EXCEPT ![t] = l]
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, cliV>>

\* ExitPlaceNoId: with every ID in use what the thread holds is placed without one. Then the
\* ID the thread has, its own or one a destructor claimed there, leaves its slot (ExitLeave),
\* unless such a destructor kept its guard.
CleanupLeave(t) ==
    /\ At(t, "cu_claimed")
    /\ IF h[t].tid = NULL /\ h[t].batch /= NULL /\ "noid_exit_skips" \notin Seeded
       THEN /\ loc' = [loc EXCEPT ![t].adv = NULL]
            /\ Call(t, "pa_loop", "cu_claimed")
       ELSE /\ IF h[t].tid /= NULL /\ h[t].pin = 0
               THEN Call(t, "lv_mark", "cu_left")
               ELSE Jump(t, "cu_settle")
            /\ UNCHANGED loc
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* guard.rs:1967-1969: what the leave took is walked.
CleanupLeft(t) ==
    /\ At(t, "cu_left")
    /\ IF IsEnt(loc[t].cap)
       THEN /\ loc' = [loc EXCEPT ![t].trav = loc[t].cap]
            /\ Call(t, "tv_swap", "cu_place")
       ELSE /\ Jump(t, "cu_place")
            /\ UNCHANGED loc
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* ExitPlace: what the thread holds is placed and freed.
CleanupPlace(t) ==
    /\ At(t, "cu_place")
    /\ loc' = [loc EXCEPT ![t].adv = h[t].tid]
    /\ Call(t, "pa_loop", "cu_settle")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* ExitKept: a destructor the exit ran holds a guard, so the ID and the section stay and the
\* exit is owed. Otherwise the ID is released, the handle forgets it, and no exit is owed.
KeepsSection(t) == h[t].pin > 0 /\ "exit_drops_kept" \notin Seeded
CleanupSettle(t) ==
    /\ At(t, "cu_settle")
    /\ IF KeepsSection(t)
       THEN /\ h' = [h EXCEPT ![t].recl = FALSE, ![t].late = TRUE]
            /\ UNCHANGED released
       ELSE /\ h' = [h EXCEPT ![t].recl = FALSE, ![t].tid = NULL, ![t].cEpoch = 0,
                              ![t].late = @ /\ "exit_stays_owed" \in Seeded]
            /\ released' = released \cup ({h[t].tid} \ {NULL})
    /\ loc' = [loc EXCEPT ![t].adv = loc[t].oadv, ![t].oadv = NULL]
    /\ Return(t)
    /\ UNCHANGED <<tblV, nextTid, epoch, slotV, nodeV, batV, errV, cliV>>

\* The thread's body ends: the sentinel's destructor runs the exit (guard.rs:2118-2122),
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

\* The sentinel's destructor returns (guard.rs:2118-2122).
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
    \/ DtorNext(t) \/ DtorEnd(t)
    \/ ReplaceNew(t) \/ ReplaceSwap(t) \/ RetireOwnNew(t) \/ RetireStart(t)
    \/ RetireLateDone(t) \/ RetireEnqueue(t) \/ RetireTried(t) \/ RetireCount(t) \/ RetireAdvance(t)
    \/ RetireDrain(t)
    \/ TryStart(t) \/ ScanReadMax(t) \/ ScanFirst(t) \/ ScanEra(t)
    \/ InsertNext(t) \/ InsertCheckFirst(t) \/ InsertCheckEra(t) \/ InsertExchange(t)
    \/ InsertRollback(t) \/ InsertLink(t) \/ InsertCheckTag(t) \/ InsertUndo(t)
    \/ InsertAdjust(t)
    \/ PlaceLoop(t) \/ PlaceAdvance(t) \/ PlaceDrain(t) \/ PlaceCheck(t)
    \/ FlushStart(t) \/ FlushPlace(t) \/ FlushDone(t)
    \/ CleanupStart(t) \/ CleanupLeave(t) \/ CleanupLeft(t) \/ CleanupPlace(t)
    \/ CleanupSettle(t) \/ ExitDone(t)

\* The operations a thread's own code and its destructors start.
Op(t) ==
    \/ OpPin(t)
    \/ \E g \in guards[t] :
          OpLoad(t, g) \/ OpDrop(t, g) \/ \E give \in BOOLEAN : OpReplace(t, g, give)
    \/ OpRetireGiven(t) \/ OpRetireOwn(t) \/ OpFlush(t) \/ OpExit(t) \/ OpEnd(t)

Next == \E t \in Threads : Internal(t) \/ Op(t)

\* The control flow of one thread: steps that read and write nothing another thread writes or
\* reads, for which the code has no operation on shared memory. (The free of a batch is one:
\* nothing but the thread's own cache leads to its values any more.)
ControlLabels ==
    {"ct_start", "en_act", "en_cold", "en_cold2", "en_done", "up_act", "dp_left", "dp_drain", "dr", "dt_next",
     "rt_go", "rt_enq", "ed_tried", "ed_count", "ed_drain", "rl_done", "tr_start", "in_next",
     "pa_loop", "pa_drain", "pa_check", "fl_start", "fl_place", "fl_done",
     "cu_start", "cu_claimed", "cu_left", "cu_place", "ex_done"}
Control(t) ==
    \/ pc[t] \in ControlLabels
    \/ pc[t] = "at_word" /\ loc[t].w * WordBits >= loc[t].handed    \* the pass is over
    \/ pc[t] = "at_claim" /\ loc[t].seen = {}                       \* the word is done
    \/ pc[t] = "sc_first" /\ loc[t].i >= loc[t].max                 \* the scan is over
    \/ pc[t] = "cu_settle" /\ (h[t].tid = NULL \/ KeepsSection(t))  \* no ID is released

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* Invariants
\* ---------------------------------------------------------------------------

\* One table: every handle that has one has the published one, which is never freed;
\* a table that lost is freed or still private.
TableOne ==
    /\ \A t \in Threads : h[t].global /= NULL => (h[t].global = table /\ table /= NULL)
    /\ table /= NULL => tableSt[table] = "published"
    /\ \A b \in Builders : tableSt[b] = "published" => table = b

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
    /\ \A pg \in PageIds : pageSt[pg] \in {"none", "freed"} => pageMem[pg] = PageNone

\* Every ID handed out has its page: a scan never reaches a page that is not there.
PageBeforeId ==
    /\ \A i \in Ids : i < nextTid => pagePtr[PageOf(i)] /= NULL
    /\ ~nullDeref

\* No two threads hold one ID, and an ID a thread holds is not released.
IdUnique ==
    LET holders == {t \in Threads : h[t].tid /= NULL} IN
    /\ Cardinality({h[t].tid : t \in holders}) = Cardinality(holders)
    /\ \A t \in holders : h[t].tid \notin released /\ h[t].tid < nextTid
    /\ nextTid <= MaxIds
    /\ \A i \in released : i < nextTid

\* A claim that found no ID was right: at some moment while it ran none was free. (Exact as
\* long as the released IDs share a word of the bitmap: slot.rs, claim_reused. What is left
\* when they do not is MC_hunt_id_words.)
NoIdMissed == \A t \in Threads : ~h[t].missed

\* A slot whose era word is not tagged (a section is on it) belongs to a thread that
\* holds its ID, and the slot of a released ID is left (its list word is INVPTR, or for
\* a moment a node that a retire is taking out again): only the holder of an ID activates
\* or leaves its slot.
SlotOwnerOnly ==
    /\ {i \in Ids : ~tagged[i]} \subseteq {h[t].tid : t \in Threads}
    /\ \A i \in released : tagged[i] /\ first[i] /= EMPTY

\* The thread is in code of its own or of a destructor, between its operations.
Between(t) == pc[t] \in {"idle", "dt_next", "dt_op"}

\* A thread that holds a guard, between its operations, has an ID and an active slot
\* (kovan::Guard: "While a Guard exists, the thread's reservation slot is active").
GuardImpliesActive ==
    \A t \in Threads :
        (Between(t) /\ guards[t] /= {}) => (h[t].tid /= NULL /\ first[h[t].tid] /= INV)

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
        (Between(t) /\ PostExitGuards(t) /= {}) =>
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

\* No thread panicked for want of an ID (for the configurations that hand out fewer than MaxIds).
NoPanic == \A t \in Threads : h[t].panicked = NULL

\* With every ID in use only a pin panics: a retire, a flush and an exit do their work
\* without one.
OnlyPinPanics == \A t \in Threads : h[t].panicked \in {NULL, "pin"}

\* A flush returns with nothing retired left on its thread.
FlushEmpties == \A t \in Threads : ~h[t].kept

\* The exit never starts inside a reclamation of its handle: a flush, a drain or an exit that
\* runs the destructor it came from.
ExitOutside == \A t \in Threads : pc[t] = "cu_start" => ~Reclaiming(t)

\* place_all advances the epoch in the slots of the ID it was given (help_read): the thread
\* still has that ID.
AdvanceHasId ==
    \A t \in Threads : (pc[t] = "pa_adv" /\ loc[t].adv /= NULL) => h[t].tid = loc[t].adv

\* A thread that holds no guard and runs no operation owes no exit once its exit has run: no
\* step of it would ever run one, and what it retires after would wait for that exit.
OwesNothing ==
    \A t \in Threads :
        (pc[t] = "idle" /\ phase[t] /= "run" /\ guards[t] = {}) => ~h[t].late

\* A value's birth is never past the epoch (guard.rs:242-247): one that is would let a scan
\* pass over a slot that may hold it.
BirthNotAhead ==
    /\ \A n \in NodeIds : nodeBirth[n] <= epoch
    /\ \A t \in Threads : h[t].cBirth <= epoch

\* After a retire, a flush or an exit that claimed an ID to advance the epoch with, whether
\* it got one or not, the thread stamps its next values with an epoch no older than the
\* one that claim began at.
BirthFollows ==
    \A t \in Threads :
        (pc[t] \in {"ed_drain", "pa_drain"} /\ loc[t].how \in {"retire", "flush", "exit"})
            => h[t].cBirth >= loc[t].e0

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
