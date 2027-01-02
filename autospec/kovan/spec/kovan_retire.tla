---- MODULE kovan_retire ----
(***************************************************************************)
(* Retirement: a value replaced and retired, the batch, the scan and the   *)
(* insert of try_retire, place_all and flush, with a thread ID or without. *)
(***************************************************************************)
EXTENDS kovan_guard

\* ---------------------------------------------------------------------------
\* The values retired: one replaced through a guard, retired by the thread that replaced it
\* or by one it is given to; one never shared
\* ---------------------------------------------------------------------------

\* The birth of a new value: RetiredNode::new, retired.rs:113-121; guard.rs:249-258.
Birth(t) == IF h[t].cBirth /= 0 THEN h[t].cBirth ELSE epoch

\* retire_with, guard.rs:2355-2370, of the value loc.node: the thread's handle takes it. Once
\* the thread's exit is over a new handle does, whose exit follows at once (retire_after_exit,
\* guard.rs:2382-2387); the thread's own waits in loc.sav.
RetireStart(t) ==
    /\ At(t, "rt_go")
    /\ IF ExitOver(t)
       THEN /\ h' = [h EXCEPT ![t] = [@ EXCEPT !.global = NULL, !.tid = NULL, !.pin = 0,
                       !.cEpoch = 0, !.cBirth = 0, !.late = FALSE, !.exited = FALSE,
                       !.recl = FALSE, !.batch = NULL, !.bCount = 0, !.aCount = 0, !.cache = {}]]
            /\ loc' = [loc EXCEPT ![t].sav = h[t]]
            /\ pc' = [pc EXCEPT ![t] = "rt_enq"]
            /\ stack' = [stack EXCEPT ![t] = <<"cu_start", "rl_done">> \o @]
       ELSE /\ Jump(t, "rt_enq")
            /\ UNCHANGED <<loc, h>>
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, cliV>>

RetireLateDone(t) ==
    /\ At(t, "rl_done")
    /\ h' = [h EXCEPT ![t] = [loc[t].sav EXCEPT !.nBatches = h[t].nBatches]]
    /\ loc' = [loc EXCEPT ![t].sav = NULL]
    /\ Finish(t)
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, cliV>>

\* give: the value swapped out goes to another thread, which retires it (OpRetireGiven).
OpReplace(t, g, give) ==
    /\ Own(t) /\ phase[t] \in {"run", "post"}
    /\ g \in guards[t]
    /\ h[t].nNodes < MaxNodes
    /\ give \/ h[t].batch /= NULL \/ h[t].nBatches < MaxBatches
    /\ loc' = [loc EXCEPT ![t].give = give]
    /\ Jump(t, "rp_new")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

ReplaceNew(t) ==
    /\ At(t, "rp_new")
    /\ LET n == <<t, h[t].nNodes + 1>> IN
       /\ nodeBirth' = [nodeBirth EXCEPT ![n] = Birth(t)]
       /\ nodeSt' = [nodeSt EXCEPT ![n] = "private"]
       /\ h' = [h EXCEPT ![t].nNodes = @ + 1, ![t].cBirth = Birth(t)]
       /\ loc' = [loc EXCEPT ![t].node = n]
    /\ Jump(t, "rp_swap")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, cell, batV, errV, cliV>>

\* Atomic::swap: the new value in, the old one unlinked.
ReplaceSwap(t) ==
    /\ At(t, "rp_swap")
    /\ cell' = loc[t].node
    /\ IF loc[t].give
       THEN /\ nodeSt' = [nodeSt EXCEPT ![loc[t].node] = "linked", ![cell] = "given"]
            /\ Finish(t)
            /\ UNCHANGED loc
       ELSE /\ nodeSt' = [nodeSt EXCEPT ![loc[t].node] = "linked", ![cell] = "unlinked"]
            /\ loc' = [loc EXCEPT ![t].node = cell]
            /\ Jump(t, "rt_go")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeBirth, batV, errV, h, cliV>>

\* A value another thread unlinked, retired here: the way a thread with no ID, which cannot
\* pin, comes to retire a value that a live guard loaded.
OpRetireGiven(t) ==
    /\ Own(t) /\ phase[t] \in {"run", "post"}
    /\ h[t].batch /= NULL \/ h[t].nBatches < MaxBatches
    /\ \E n \in NodeIds :
          /\ nodeSt[n] = "given"
          /\ nodeSt' = [nodeSt EXCEPT ![n] = "unlinked"]
          /\ loc' = [loc EXCEPT ![t].node = n]
    /\ Jump(t, "rt_go")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, cell, nodeBirth, batV, errV, h, cliV>>

OpRetireOwn(t) ==
    /\ Own(t) /\ phase[t] \in {"run", "post"}
    /\ h[t].nNodes < MaxNodes /\ (h[t].batch /= NULL \/ h[t].nBatches < MaxBatches)
    /\ Jump(t, "ro_new")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

RetireOwnNew(t) ==
    /\ At(t, "ro_new")
    /\ LET n == <<t, h[t].nNodes + 1>> IN
       /\ nodeBirth' = [nodeBirth EXCEPT ![n] = Birth(t)]
       /\ nodeSt' = [nodeSt EXCEPT ![n] = "unlinked"]
       /\ h' = [h EXCEPT ![t].nNodes = @ + 1, ![t].cBirth = Birth(t)]
       /\ loc' = [loc EXCEPT ![t].node = n]
    /\ Jump(t, "rt_go")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, cell, batV, errV, cliV>>

\* ---------------------------------------------------------------------------
\* enqueue_node and enqueue_due, guard.rs:1244-1376
\* ---------------------------------------------------------------------------

\* guard.rs:1257-1304: the value joins the thread's batch (a new batch registers the exit
\* sentinel of a thread with no ID); then nothing is due, or the batch is taken for a
\* submission (every RetireFreq-th), or only the count and the epoch are.
RetireEnqueue(t) ==
    /\ At(t, "rt_enq")
    /\ LET n     == loc[t].node
           isNew == h[t].batch = NULL
           b     == IF isNew THEN <<t, h[t].nBatches + 1>> ELSE h[t].batch
           count == h[t].bCount + 1
           due   == \/ count % RetireFreq = 0 \/ h[t].aCount % EpochFreq = 0
                    \/ (h[t].cache /= {} /\ ~Reclaiming(t))
           take  == count % RetireFreq = 0
           h1    == [h[t] EXCEPT !.batch = b,
                                 !.nBatches = IF isNew THEN @ + 1 ELSE @,
                                 !.sentinel = IF isNew /\ h[t].tid = NULL /\ @ = "none"
                                              THEN "registered" ELSE @]
       IN
       /\ nodeSt' = [nodeSt EXCEPT ![n] = "retired"]
       /\ bNodes' = [bNodes EXCEPT ![b] = @ \cup {n}]
       /\ bMin' = [bMin EXCEPT ![b] = IF isNew THEN nodeBirth[n]
                                      ELSE IF nodeBirth[n] < @ THEN nodeBirth[n] ELSE @]
       /\ refs' = [refs EXCEPT ![b] = IF isNew THEN PROT ELSE @]
       /\ IF ~due
          THEN /\ h' = [h EXCEPT ![t] = [h1 EXCEPT !.bCount = count, !.aCount = @ + 1]]
               /\ bSt' = [bSt EXCEPT ![b] = "open"]
               /\ Finish(t)
               /\ UNCHANGED loc
          ELSE IF take
               THEN \* take_batch, guard.rs:1431-1446, then try_retire unpadded
                    /\ h' = [h EXCEPT ![t] = [h1 EXCEPT !.batch = NULL, !.bCount = 0]]
                    /\ bSt' = [bSt EXCEPT ![b] = "submitted"]
                    /\ loc' = [loc EXCEPT ![t].b = b, ![t].pad = FALSE, ![t].placed = FALSE]
                    /\ Call(t, "tr_start", "ed_tried")
               ELSE /\ h' = [h EXCEPT ![t] = [h1 EXCEPT !.bCount = count]]
                    /\ bSt' = [bSt EXCEPT ![b] = "open"]
                    /\ loc' = [loc EXCEPT ![t].placed = FALSE]
                    /\ Jump(t, "ed_count")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, cell, nodeBirth, nxt, adj, errV, cliV>>

\* guard.rs:1327-1334: a batch that was not placed is merged back.
RetireTried(t) ==
    /\ At(t, "ed_tried")
    /\ IF ~loc[t].placed
       THEN /\ h' = [h EXCEPT ![t].batch = loc[t].b,
                              ![t].bCount = Cardinality(bNodes[loc[t].b])]
            /\ bSt' = [bSt EXCEPT ![loc[t].b] = "open"]
       ELSE UNCHANGED <<h, bSt>>
    /\ Jump(t, "ed_count")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, nxt, refs, adj, bMin, bNodes, errV, loc, cliV>>

\* guard.rs:1360-1367: the retire count goes up; a placed batch, or the count at a
\* multiple of EpochFreq, advances the epoch, for which a thread with no ID claims one.
RetireCount(t) ==
    /\ At(t, "ed_count")
    /\ h' = [h EXCEPT ![t].aCount = @ + 1]
    /\ IF loc[t].placed \/ h[t].aCount % EpochFreq = 0
       THEN IF h[t].tid = NULL
            THEN Claim(t, "retire", "ed_adv")
            ELSE Jump(t, "ed_adv") /\ UNCHANGED loc
       ELSE Jump(t, "ed_drain") /\ UNCHANGED loc
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, cliV>>

\* increment_era, guard.rs:1382-1391 (no thread is in the slow path: help_read returns), or,
\* without an ID, refresh_birth, guard.rs:329-331: the epoch stays where it is, and the
\* thread's next births take what it is now.
Advance(t, hasId) ==
    IF hasId
    THEN /\ epoch' = epoch + 1
         /\ h' = [h EXCEPT ![t].cBirth = epoch + 1]
    ELSE /\ h' = [h EXCEPT ![t].cBirth = IF "noid_stale_birth" \in Seeded THEN @
                                         ELSE IF "noid_birth_ahead" \in Seeded THEN epoch + 1
                                         ELSE epoch]
         /\ UNCHANGED epoch

\* guard.rs:1363-1366.
RetireAdvance(t) ==
    /\ At(t, "ed_adv")
    /\ Advance(t, h[t].tid /= NULL)
    /\ Jump(t, "ed_drain")
    /\ UNCHANGED <<tblV, idV, slotV, nodeV, batV, errV, loc, cliV>>

\* exit_if_owed (ExitOwed), the last step of a retire that had something due and of a flush:
\* the exit the handle owes, once no guard is live and no reclamation of the handle runs.
EndOwed(t, inside) ==
    IF h[t].late /\ h[t].pin = 0 /\ ~inside /\ "owed_exit_forgotten" \notin Seeded
    THEN EndWith(t, "cu_start")
    ELSE Finish(t)

\* guard.rs:1372-1374: the drain is the outermost retire's, not a destructor's. Then
\* exit_if_owed.
RetireDrain(t) ==
    /\ At(t, "ed_drain")
    /\ IF h[t].cache /= {} /\ ~Reclaiming(t)
       THEN Call(t, "dr", "ed_drain")
       ELSE EndOwed(t, Reclaiming(t))
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

\* ---------------------------------------------------------------------------
\* try_retire, guard.rs:1537-1750, of the batch loc.b (padded when loc.pad)
\* ---------------------------------------------------------------------------

\* guard.rs:1540: self.global(). (Seeded "noid_frees": a thread with no ID does not scan and
\* puts its batch onto its cache.)
TryStart(t) ==
    /\ At(t, "tr_start")
    /\ IF h[t].tid = NULL /\ "noid_frees" \in Seeded
       THEN LET b == loc[t].b IN
            /\ refs' = [refs EXCEPT ![b] = 0]
            /\ adj' = [adj EXCEPT ![b] = TRUE]
            /\ bSt' = [bSt EXCEPT ![b] = "cached"]
            /\ h' = [h EXCEPT ![t].cache = @ \cup {b}]
            /\ loc' = [loc EXCEPT ![t].placed = TRUE]
            /\ Return(t)
       ELSE /\ IF h[t].global = NULL THEN Call(t, "gl_load", "sc_max") ELSE Jump(t, "sc_max")
            /\ UNCHANGED <<refs, adj, bSt, h, loc>>
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, nxt, bMin, bNodes, errV, cliV>>

\* guard.rs:1550-1558: the fence, then the count of IDs handed out.
ScanReadMax(t) ==
    /\ At(t, "sc_max")
    /\ loc' = [loc EXCEPT ![t].max = nextTid, ![t].i = 0, ![t].own = <<>>, ![t].fill = <<>>]
    /\ Jump(t, "sc_first")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* guard.rs:1561-1568: the slot's list word (through its page); a left slot is skipped.
\* Past the last ID the insert phase starts: fillers first (each was linked ahead of the
\* batch, guard.rs:1588), then the batch's own nodes in the order of the scan.
ScanFirst(t) ==
    /\ At(t, "sc_first")
    /\ IF loc[t].i >= loc[t].max
       THEN /\ loc' = [loc EXCEPT ![t].ins = loc[t].fill \o loc[t].own, ![t].adjs = 0 - PROT]
            /\ Jump(t, "in_next")
            /\ UNCHANGED nullDeref
       ELSE /\ nullDeref' = (nullDeref \/ pagePtr[PageOf(loc[t].i)] = NULL)
            /\ IF first[loc[t].i] = INV
               THEN /\ loc' = [loc EXCEPT ![t].i = @ + 1]
                    /\ Jump(t, "sc_first")
               ELSE /\ Jump(t, "sc_era")
                    /\ UNCHANGED loc
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, badTrav, aborted, h, cliV>>

\* guard.rs:1573-1595: the slot's era; a slot that covers the batch gets its next node,
\* a filler when the batch has none left and is padded, and without padding the batch
\* is not placed (its last node holds the count and is never inserted).
ScanEra(t) ==
    /\ At(t, "sc_era")
    /\ LET i == loc[t].i  b == loc[t].b IN
       IF Covers(i, bMin[b])
       THEN IF Len(loc[t].own) < Cardinality(bNodes[b]) - 1
            THEN /\ loc' = [loc EXCEPT ![t].own = Append(@, i), ![t].i = i + 1]
                 /\ Jump(t, "sc_first")
            ELSE IF loc[t].pad
                 THEN /\ loc' = [loc EXCEPT ![t].fill = <<i>> \o @, ![t].i = i + 1]
                      /\ Jump(t, "sc_first")
                 ELSE /\ loc' = [loc EXCEPT ![t].placed = FALSE]
                      /\ Return(t)
       ELSE /\ loc' = [loc EXCEPT ![t].i = i + 1]
            /\ Jump(t, "sc_first")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* guard.rs:1641-1649: the next node of the insert phase; its next is set to null.
InsertNext(t) ==
    /\ At(t, "in_next")
    /\ IF loc[t].ins = <<>>
       THEN /\ Jump(t, "in_adj")
            /\ UNCHANGED <<loc, nxt>>
       ELSE LET s == Head(loc[t].ins) IN
            /\ loc' = [loc EXCEPT ![t].s = s, ![t].ins = Tail(@), ![t].behind = NULL]
            /\ nxt' = (Entry(loc[t].b, s) :> NULL) @@ nxt
            /\ Jump(t, "in_first")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, refs, adj, bMin, bSt, bNodes, errV, h, cliV>>

\* guard.rs:1652-1655: a slot left since the scan is skipped.
InsertCheckFirst(t) ==
    /\ At(t, "in_first")
    /\ IF first[loc[t].s] = INV THEN Jump(t, "in_next") ELSE Jump(t, "in_era")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

\* guard.rs:1658-1661: the era is checked again.
InsertCheckEra(t) ==
    /\ At(t, "in_era")
    /\ IF Covers(loc[t].s, bMin[loc[t].b]) THEN Jump(t, "in_xchg") ELSE Jump(t, "in_next")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

\* guard.rs:1666: the node is exchanged in as the head of the slot's list.
InsertExchange(t) ==
    /\ At(t, "in_xchg")
    /\ LET s == loc[t].s  e == Entry(loc[t].b, loc[t].s) IN
       /\ first' = [first EXCEPT ![s] = e]
       /\ loc' = [loc EXCEPT ![t].prev = first[s],
                             ![t].behind = IF IsEnt(first[s]) THEN first[s] ELSE NULL]
       /\ IF first[s] = INV THEN Jump(t, "in_rb")
          ELSE IF first[s] = EMPTY THEN Jump(t, "in_tag")
          ELSE Jump(t, "in_link")
    /\ UNCHANGED <<tblV, idV, epoch, era, tagged, nodeV, batV, errV, h, cliV>>

\* guard.rs:1670-1691 (InsertRollback): the slot was left; the node is taken out again,
\* or, taken by another exchange meanwhile, counted.
InsertRollback(t) ==
    /\ At(t, "in_rb")
    /\ LET s == loc[t].s  e == Entry(loc[t].b, loc[t].s) IN
       IF first[s] = e
       THEN /\ first' = [first EXCEPT ![s] = INV]
            /\ UNCHANGED loc
       ELSE /\ loc' = [loc EXCEPT ![t].adjs = @ + 1]
            /\ UNCHANGED first
    /\ Jump(t, "in_next")
    /\ UNCHANGED <<tblV, idV, epoch, era, tagged, nodeV, batV, errV, h, cliV>>

\* guard.rs:1697-1714: the list the node displaced is linked behind it; when a walk passed
\* the node first, this thread walks that list itself.
InsertLink(t) ==
    /\ At(t, "in_link")
    /\ LET e == Entry(loc[t].b, loc[t].s) IN
       IF nxt[e] = NULL
       THEN /\ nxt' = [nxt EXCEPT ![e] = loc[t].prev]
            /\ Jump(t, "in_tag")
            /\ UNCHANGED loc
       ELSE /\ loc' = [loc EXCEPT ![t].trav = loc[t].behind, ![t].behind = NULL]
            /\ Call(t, "tv_swap", "in_tag")
            /\ UNCHANGED nxt
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, refs, adj, bMin, bSt, bNodes, errV, h, cliV>>

\* guard.rs:1725 (InsertCheck): the era word read after the exchange. The slot is live: the
\* node stays, and is counted. (Seeded "insert_uncounted": it is not.)
InsertCheckTag(t) ==
    /\ At(t, "in_tag")
    /\ IF tagged[loc[t].s]
       THEN /\ Jump(t, "in_undo")
            /\ UNCHANGED loc
       ELSE /\ loc' = [loc EXCEPT ![t].adjs = IF "insert_uncounted" \in Seeded THEN @ ELSE @ + 1]
            /\ Jump(t, "in_next")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* guard.rs:1726-1735 (InsertUndo): the owner left since the scan; the node is taken out
\* again with what it displaced, which is walked here; taken by another exchange, counted.
InsertUndo(t) ==
    /\ At(t, "in_undo")
    /\ LET s == loc[t].s  e == Entry(loc[t].b, loc[t].s) IN
       IF first[s] = e
       THEN /\ first' = [first EXCEPT ![s] = INV]
            /\ IF loc[t].behind /= NULL
               THEN /\ loc' = [loc EXCEPT ![t].trav = loc[t].behind]
                    /\ Call(t, "tv_swap", "in_next")
               ELSE /\ Jump(t, "in_next")
                    /\ UNCHANGED loc
       ELSE /\ loc' = [loc EXCEPT ![t].adjs = @ + 1]
            /\ Jump(t, "in_next")
            /\ UNCHANGED first
    /\ UNCHANGED <<tblV, idV, epoch, era, tagged, nodeV, batV, errV, h, cliV>>

\* guard.rs:1740-1749: the count is adjusted by what was inserted; at zero the batch goes
\* onto this thread's cache.
InsertAdjust(t) ==
    /\ At(t, "in_adj")
    /\ LET b == loc[t].b IN
       /\ refs' = [refs EXCEPT ![b] = @ + loc[t].adjs]
       /\ adj' = [adj EXCEPT ![b] = TRUE]
       /\ IF refs[b] + loc[t].adjs = 0
          THEN /\ bSt' = [bSt EXCEPT ![b] = "cached"]
               /\ h' = [h EXCEPT ![t].cache = @ \cup {b}]
          ELSE /\ bSt' = [bSt EXCEPT ![b] = "placed"]
               /\ UNCHANGED h
    /\ loc' = [loc EXCEPT ![t].placed = TRUE]
    /\ Return(t)
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, nxt, bMin, bNodes, errV, cliV>>

\* ---------------------------------------------------------------------------
\* place_all, guard.rs:1916-1936; flush, guard.rs:1884-1909
\* ---------------------------------------------------------------------------

\* guard.rs:1920-1921: the thread's batch is taken and submitted padded.
PlaceLoop(t) ==
    /\ At(t, "pa_loop")
    /\ IF h[t].batch /= NULL
       THEN /\ loc' = [loc EXCEPT ![t].b = h[t].batch, ![t].pad = TRUE, ![t].placed = FALSE]
            /\ bSt' = [bSt EXCEPT ![h[t].batch] = "submitted"]
            /\ h' = [h EXCEPT ![t].batch = NULL, ![t].bCount = 0]
            /\ Call(t, "tr_start", "pa_adv")
       ELSE /\ Jump(t, "pa_drain")
            /\ UNCHANGED <<loc, bSt, h>>
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, nxt, refs, adj, bMin, bNodes, errV, cliV>>

\* guard.rs:1926-1929: the epoch advances after a placed batch, or, when the caller had no
\* ID to give, only the thread's births are refreshed.
PlaceAdvance(t) ==
    /\ At(t, "pa_adv")
    /\ Advance(t, loc[t].adv /= NULL)
    /\ Jump(t, "pa_drain")
    /\ UNCHANGED <<tblV, idV, slotV, nodeV, batV, errV, loc, cliV>>

\* guard.rs:1931: the cache is drained.
PlaceDrain(t) ==
    /\ At(t, "pa_drain")
    /\ IF h[t].cache /= {} THEN Call(t, "dr", "pa_check") ELSE Jump(t, "pa_check")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

\* guard.rs:1932-1934: once more only for what the destructors retired.
PlaceCheck(t) ==
    /\ At(t, "pa_check")
    /\ IF h[t].batch = NULL THEN Return(t) ELSE Jump(t, "pa_loop")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

OpFlush(t) ==
    /\ Own(t) /\ phase[t] \in {"run", "post"}
    /\ Jump(t, "fl_start")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

\* What a flush leaves with the thread (h.kept): it is to return "holding no retired node"
\* (guard.rs:1858).
Keeps(t) == h[t].batch /= NULL \/ h[t].cache /= {}

\* guard.rs:1890-1904: a thread with no ID and nothing to place returns, and so does one whose
\* exit is over, and a flush inside a reclamation, which submits what a destructor retires
\* itself. Otherwise the thread's ID, claimed when it has none; with every ID in use the flush
\* goes on without. (Before, in_reclaim was set ahead of a claim that panicked then: D-4.)
FlushStart(t) ==
    /\ At(t, "fl_start")
    /\ IF Reclaiming(t) \/ (h[t].tid = NULL /\ (h[t].batch = NULL \/ h[t].sentinel = "gone"))
       THEN /\ h' = [h EXCEPT ![t].kept = @ \/ (DtorFrame(t) = 0 /\ Keeps(t))]
            /\ Finish(t)
            /\ UNCHANGED loc
       ELSE IF h[t].tid = NULL
            THEN /\ h' = [h EXCEPT ![t].recl = "flush_claim_panics" \in Seeded]
                 /\ Claim(t, "flush", "fl_place")
            ELSE /\ Jump(t, "fl_place")
                 /\ UNCHANGED <<loc, h>>
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, cliV>>

\* guard.rs:1905-1906. No flush runs inside another (FlushStart), but for a defect that clears
\* in_reclaim there (exit_inside): the outer place_all keeps the ID it was given.
FlushPlace(t) ==
    /\ At(t, "fl_place")
    /\ h' = [h EXCEPT ![t].recl = TRUE]
    /\ loc' = [loc EXCEPT ![t].adv = h[t].tid, ![t].oadv = OuterAdv(t)]
    /\ Call(t, "pa_loop", "fl_done")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, cliV>>

\* guard.rs:1907-1908: exit_if_owed is the last step.
FlushDone(t) ==
    /\ At(t, "fl_done")
    /\ h' = [h EXCEPT ![t].recl = FALSE, ![t].kept = @ \/ Keeps(t)]
    /\ loc' = [loc EXCEPT ![t].adv = loc[t].oadv, ![t].oadv = NULL]
    /\ EndOwed(t, FALSE)
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, cliV>>

====
