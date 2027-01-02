---- MODULE kovan_firstuse ----
(****************************************************************************)
(* The first use: the table (global), thread IDs (try_alloc_tid and who     *)
(* calls it) and the pages of slots, built in place and published. The      *)
(* code that pull request #53 changed (kovan/src/slot.rs), and what a claim *)
(* that finds every ID in use does since 1d063ea and a4fc2de.               *)
(****************************************************************************)
EXTENDS kovan_state

\* Seeded (empty in every configuration but the MC_seeded_* ones) plants one defect, so
\* that each invariant is shown to catch a defect of its kind (all of them: kovan_state.tla).
\* Those of the first use: "table_store" and "page_store" (a plain store where the code has
\* a compare-exchange), "no_zero" (a group's bytes are not zeroed), "short_page" (the last
\* group of a page is not written), "id_before_page" (an ID is handed out before its page
\* is published), "claim_stale" (a released ID is taken without the fetch_and's check),
\* "fresh_store" (next_tid stored, not compare-exchanged).
AfterPage == IF "id_before_page" \in Seeded THEN "ct_done" ELSE "at_cas"

\* ---------------------------------------------------------------------------
\* global(): once_cell::race::OnceBox::get_or_init(ASMRState::boxed), slot.rs:933-935
\* ---------------------------------------------------------------------------

\* The load of the published pointer.
GlobalLoad(t) ==
    /\ At(t, "gl_load")
    /\ IF table /= NULL
       THEN /\ h' = [h EXCEPT ![t].global = table]
            /\ Return(t)
       ELSE /\ Jump(t, "gl_build")
            /\ UNCHANGED h
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, cliV>>

\* ASMRState::boxed, slot.rs:684-716: Box::new_zeroed (slot.rs:701), a table of zero
\* bytes, private to its builder. Zero bytes are the state a process starts with: every
\* page pointer null, no ID handed out, none released. Nothing is written to a table
\* before it is published, so its fields are the variables pagePtr, nextTid and released,
\* which only a thread that has the published table reaches (TableZeroUntilPublished).
TableBuild(t) ==
    /\ At(t, "gl_build")
    /\ tableSt' = [tableSt EXCEPT ![t] = "private"]
    /\ Jump(t, "gl_cas")
    /\ UNCHANGED <<table, pagePtr, pageSt, pageMem, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

\* The compare-exchange that publishes; the loser drops its table and takes the winner's.
TablePublish(t) ==
    /\ At(t, "gl_cas")
    /\ IF table = NULL \/ "table_store" \in Seeded
       THEN /\ table' = t
            /\ tableSt' = [tableSt EXCEPT ![t] = "published"]
            /\ h' = [h EXCEPT ![t].global = t]
       ELSE /\ tableSt' = [tableSt EXCEPT ![t] = "freed"]
            /\ h' = [h EXCEPT ![t].global = table]
            /\ UNCHANGED table
    /\ Return(t)
    /\ UNCHANGED <<pagePtr, pageSt, pageMem, idV, epoch, slotV, nodeV, batV, errV, loc, cliV>>

\* ---------------------------------------------------------------------------
\* The claim of a thread ID: guard.rs:276-322, 357-362; try_alloc_tid, slot.rs:799-892
\* ---------------------------------------------------------------------------

\* With no released ID, and every ID handed out (next), none is free. A claim that takes the
\* last one shows that moment to every claim in progress (loc.dry).
NoneFree(rel, next) == rel = {} /\ next = MaxIds
ShowDry(l, rel, next) ==
    [u \in Threads |-> IF NoneFree(rel, next) /\ pc[u] \in ClaimLabels
                       THEN [l[u] EXCEPT !.dry = TRUE] ELSE l[u]]

\* try_claim, guard.rs:297: self.global() first.
ClaimStart(t) ==
    /\ At(t, "ct_start")
    /\ IF h[t].global = NULL THEN Call(t, "gl_load", "at_handed") ELSE Jump(t, "at_handed")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

\* slot.rs:800: the IDs handed out so far.
TidLoadHandedOut(t) ==
    /\ At(t, "at_handed")
    /\ loc' = [loc EXCEPT ![t].handed = nextTid, ![t].w = 0, ![t].saw = FALSE, ![t].re = FALSE,
                          ![t].dry = NoneFree(released, nextTid),
                          ![t].e0 = IF loc[t].how \in {"retire", "flush", "exit"} THEN epoch ELSE 0]
    /\ Jump(t, "at_word")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* Who panics when no ID is left (Handle::tid, no_id): a pin and what runs under its guard.
\* A retire, a flush and an exit take the None of try_tid.
ClaimPanics(how) ==
    \/ how \in {"pin", "drop", "load"}
    \/ how = "retire" /\ "retire_claim_panics" \in Seeded
    \/ how = "flush"  /\ "flush_claim_panics"  \in Seeded
    \/ how = "exit"   /\ "exit_claim_panics"   \in Seeded

\* The panic (no_id, guard.rs:319-322): the pin count goes back to 0 first. The caller of the
\* public operation catches it; in a destructor the free that runs it does (reclaim.rs:338-343,
\* feature std), and goes on. The exit runs in the destructor of a thread-local, where a panic
\* ends the process.
Panic(t) ==
    LET how == loc[t].how
        d   == DtorFrame(t) IN
    /\ h' = [h EXCEPT ![t].panicked = how, ![t].missed = @ \/ ~loc[t].dry,
                      ![t].pin = IF how \in {"pin", "drop", "load"} /\ "pin_count_kept" \notin Seeded
                                 THEN 0 ELSE @]
    /\ IF how = "exit"
       THEN /\ pc' = [pc EXCEPT ![t] = "aborted"]
            /\ stack' = [stack EXCEPT ![t] = <<>>]
            /\ aborted' = TRUE
       ELSE /\ pc' = [pc EXCEPT ![t] = IF d = 0 THEN "idle" ELSE "dr"]
            /\ stack' = [stack EXCEPT ![t] = IF d = 0 THEN <<>> ELSE SubSeq(@, d + 1, Len(@))]
            /\ UNCHANGED aborted

\* The claim found no ID: the caller panics, or goes on with none.
NoIdLeft(t) ==
    /\ IF ClaimPanics(loc[t].how)
       THEN Panic(t)
       ELSE /\ Return(t)
            /\ h' = [h EXCEPT ![t].missed = @ \/ ~loc[t].dry]
            /\ UNCHANGED aborted
    /\ UNCHANGED loc

\* claim_reused (TidRescan), slot.rs:887-896: with every ID handed out, one more pass, over all
\* of them.
Rescan(t) ==
    /\ loc' = [loc EXCEPT ![t].handed = MaxIds, ![t].w = 0, ![t].saw = FALSE, ![t].re = TRUE]
    /\ Jump(t, "at_word")
    /\ UNCHANGED <<h, aborted>>

\* claim_released (TidClaim), slot.rs:840-863: one load of a word of released bits, or the pass
\* is over.
\* Then the next ID never handed out is tried, or, in the repeated passes, the claim goes
\* round again when this pass loaded a released ID and gives up when it loaded none.
TidLoadWord(t) ==
    /\ At(t, "at_word")
    /\ IF loc[t].w * WordBits < loc[t].handed
       THEN LET seen == released \cap WordIds(loc[t].w) IN
            /\ loc' = [loc EXCEPT ![t].seen = seen, ![t].saw = @ \/ seen /= {}]
            /\ Jump(t, "at_claim")
            /\ UNCHANGED <<h, aborted>>
       ELSE IF ~loc[t].re
            THEN /\ Jump(t, "at_fresh")
                 /\ UNCHANGED <<loc, h, aborted>>
            ELSE IF loc[t].saw THEN Rescan(t) ELSE NoIdLeft(t)
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, nullDeref, badTrav, cliV>>

\* claim_released: one fetch_and for the lowest bit the load saw.
TidClaim(t) ==
    /\ At(t, "at_claim")
    /\ IF loc[t].seen = {}
       THEN /\ loc' = [loc EXCEPT ![t].w = @ + 1]
            /\ Jump(t, "at_word")
            /\ UNCHANGED released
       ELSE LET b == Lowest(loc[t].seen) IN
            IF b \in released \/ "claim_stale" \in Seeded
            THEN /\ released' = released \ {b}
                 /\ loc' = ShowDry([loc EXCEPT ![t].seen = @ \ {b}, ![t].tid = b],
                                   released \ {b}, nextTid)
                 /\ Jump(t, "ct_done")
            ELSE /\ loc' = [loc EXCEPT ![t].seen = @ \ {b}]
                 /\ Jump(t, "at_claim")
                 /\ UNCHANGED released
    /\ UNCHANGED <<tblV, nextTid, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* slot.rs:807-812 (TidFresh): the next ID never handed out, or, when there is none, the
\* repeated passes over the released ones. (Before, the claim gave up here: D-6.)
TidFreshLoad(t) ==
    /\ At(t, "at_fresh")
    /\ IF PageOf(nextTid) >= NumPages
       THEN IF "one_pass_claim" \in Seeded THEN NoIdLeft(t) ELSE Rescan(t)
       ELSE /\ loc' = [loc EXCEPT ![t].cur = nextTid]
            /\ Jump(t, IF "id_before_page" \in Seeded THEN "at_cas" ELSE "pg_load")
            /\ UNCHANGED <<aborted, h>>
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, nullDeref, badTrav, cliV>>

\* ensure_page, slot.rs:720: the load of the page pointer.
PageLoad(t) ==
    /\ At(t, "pg_load")
    /\ IF pagePtr[PageOf(loc[t].cur)] = NULL THEN Jump(t, "pg_build") ELSE Jump(t, AfterPage)
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

\* SlotPage::boxed, slot.rs:395-396: Box::new_uninit, the memory of a page, private to
\* its builder, nothing of it written.
PageAlloc(t) ==
    /\ At(t, "pg_build")
    /\ LET pg == <<t, PageOf(loc[t].cur)>> IN
       /\ pageSt' = [pageSt EXCEPT ![pg] = "private"]
       /\ pageMem' = [pageMem EXCEPT ![pg] = [g \in Groups |-> GroupRaw]]
    /\ loc' = [loc EXCEPT ![t].g = 0]
    /\ Jump(t, "pg_zero")
    /\ UNCHANGED <<table, tableSt, pagePtr, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* SlotPage::write_inactive, slot.rs:379-388, one group after the other, each by
\* ThreadSlots::write_inactive, slot.rs:569-589. First, slot.rs:582: every byte of the
\* group zero, the bytes between its words too.
GroupZero(t) ==
    /\ At(t, "pg_zero")
    /\ pageMem' = IF "no_zero" \in Seeded THEN pageMem
                   ELSE [pageMem EXCEPT ![<<t, PageOf(loc[t].cur)>>][loc[t].g] = GroupZeroed]
    /\ Jump(t, "pg_pairs")
    /\ UNCHANGED <<table, tableSt, pagePtr, pageSt, idV, epoch, slotV, nodeV, batV, errV,
                   loc, h, cliV>>

\* slot.rs:583-584: the list words (INVPTR) and the era words (ERA_INACTIVE) moved to
\* their places.
GroupPairs(t) ==
    /\ At(t, "pg_pairs")
    /\ pageMem' = [pageMem EXCEPT ![<<t, PageOf(loc[t].cur)>>][loc[t].g].pairs = "set"]
    /\ Jump(t, "pg_help")
    /\ UNCHANGED <<table, tableSt, pagePtr, pageSt, idV, epoch, slotV, nodeV, batV, errV,
                   loc, h, cliV>>

\* slot.rs:585-587: the words of each help state moved to their places, one by one
\* (HelpState::write_words, slot.rs:518-535); the bytes between them stay as they are.
\* After the last group the page is whole (assume_init, slot.rs:401).
GroupHelp(t) ==
    /\ At(t, "pg_help")
    /\ pageMem' = [pageMem EXCEPT ![<<t, PageOf(loc[t].cur)>>][loc[t].g].help = "set"]
    /\ IF loc[t].g + 1 < SlotsPerPage - (IF "short_page" \in Seeded THEN 1 ELSE 0)
       THEN /\ loc' = [loc EXCEPT ![t].g = @ + 1]
            /\ Jump(t, "pg_zero")
       ELSE /\ Jump(t, "pg_cas")
            /\ UNCHANGED loc
    /\ UNCHANGED <<table, tableSt, pagePtr, pageSt, idV, epoch, slotV, nodeV, batV, errV,
                   h, cliV>>

\* slot.rs:722-735: the compare-exchange that publishes the page; the loser frees its own.
PagePublish(t) ==
    /\ At(t, "pg_cas")
    /\ LET p == PageOf(loc[t].cur) IN
       IF pagePtr[p] = NULL \/ "page_store" \in Seeded
       THEN /\ pagePtr' = [pagePtr EXCEPT ![p] = <<t, p>>]
            /\ pageSt' = [pageSt EXCEPT ![<<t, p>>] = "published"]
            /\ UNCHANGED pageMem
       ELSE /\ pageSt' = [pageSt EXCEPT ![<<t, p>>] = "freed"]
            /\ pageMem' = [pageMem EXCEPT ![<<t, p>>] = PageNone]
            /\ UNCHANGED pagePtr
    /\ Jump(t, AfterPage)
    /\ UNCHANGED <<table, tableSt, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

\* slot.rs:822-828: the compare-exchange of next_tid; retried when another thread took the ID.
TidFreshCas(t) ==
    /\ At(t, "at_cas")
    /\ IF nextTid = loc[t].cur \/ "fresh_store" \in Seeded
       THEN /\ nextTid' = loc[t].cur + 1
            /\ loc' = ShowDry([loc EXCEPT ![t].tid = loc[t].cur], released, loc[t].cur + 1)
            /\ Jump(t, IF "id_before_page" \in Seeded THEN "pg_load" ELSE "ct_done")
       ELSE /\ Jump(t, "at_fresh")
            /\ UNCHANGED <<nextTid, loc>>
    /\ UNCHANGED <<tblV, released, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* try_claim, guard.rs:299-309: the handle takes the ID and the address of its slots
\* (thread_slots loads the page pointer, slot.rs:744). The exit sentinel is registered, or,
\* when it is gone, the exit that gives this ID back is owed. (Before, the exit's own claim
\* owed none: D-7.)
ClaimDone(t) ==
    /\ At(t, "ct_done")
    /\ nullDeref' = (nullDeref \/ pagePtr[PageOf(loc[t].tid)] = NULL)
    /\ h' = [h EXCEPT ![t].tid = loc[t].tid,
                      ![t].late = \/ @
                                  \/ /\ h[t].sentinel = "gone"
                                     /\ ~(loc[t].how = "exit" /\ "exit_stays_owed" \in Seeded),
                      ![t].sentinel = IF @ = "none" THEN "registered" ELSE @]
    /\ Return(t)
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, badTrav, aborted, loc, cliV>>

====
