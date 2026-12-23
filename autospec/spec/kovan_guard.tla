---- MODULE kovan_guard ----
(***************************************************************************)
(* The reservation: activation of a slot, traversal, pin and the publication *)
(* of an epoch, the protected load, and the drop of a guard.               *)
(***************************************************************************)
EXTENDS kovan_firstuse

\* ---------------------------------------------------------------------------
\* ThreadSlots::activate, slot.rs:606-619
\* ---------------------------------------------------------------------------

\* slot.rs:607-617: the tag of the era word is cleared (the era it held stays).
ActClearTag(t) ==
    /\ At(t, "ac_tag")
    /\ tagged' = [tagged EXCEPT ![h[t].tid] = FALSE]
    /\ Jump(t, "ac_xchg")
    /\ UNCHANGED <<tblV, idV, epoch, first, era, nodeV, batV, errV, loc, h, cliV>>

\* slot.rs:618: the exchange of the list word to 0 takes what it held.
ActExchange(t) ==
    /\ At(t, "ac_xchg")
    /\ loc' = [loc EXCEPT ![t].cap = first[h[t].tid]]
    /\ first' = [first EXCEPT ![h[t].tid] = EMPTY]
    /\ Return(t)
    /\ UNCHANGED <<tblV, idV, epoch, era, tagged, nodeV, batV, errV, h, cliV>>

\* ---------------------------------------------------------------------------
\* reclaim::traverse, reclaim.rs:260-299, from the entry loc.trav
\* ---------------------------------------------------------------------------

\* reclaim.rs:279-283: the swap of the entry's next to INVPTR.
TravSwap(t) ==
    /\ At(t, "tv_swap")
    /\ LET e == loc[t].trav IN
       /\ loc' = [loc EXCEPT ![t].tnext = nxt[e]]
       /\ badTrav' = (badTrav \/ nxt[e] = INV)
       /\ nxt' = [nxt EXCEPT ![e] = INV]
    /\ Jump(t, "tv_dec")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, refs, adj, bMin, bSt, bNodes,
                   nullDeref, aborted, h, cliV>>

\* reclaim.rs:290-297: the batch's count goes down by one; at zero the batch goes onto
\* this thread's cache. Then the walk goes on with the entry behind, or ends.
TravDec(t) ==
    /\ At(t, "tv_dec")
    /\ LET b == loc[t].trav[1] IN
       /\ refs' = [refs EXCEPT ![b] = @ - 1]
       /\ IF refs[b] = 1
          THEN /\ bSt' = [bSt EXCEPT ![b] = "cached"]
               /\ h' = [h EXCEPT ![t].cache = @ \cup {b}]
          ELSE UNCHANGED <<bSt, h>>
    /\ IF IsEnt(loc[t].tnext)
       THEN /\ loc' = [loc EXCEPT ![t].trav = loc[t].tnext]
            /\ Jump(t, "tv_swap")
       ELSE /\ UNCHANGED loc
            /\ Return(t)
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, nxt, adj, bMin, bNodes, errV, cliV>>

\* ---------------------------------------------------------------------------
\* pin, enter, transition, do_update: guard.rs:631-712, 568-605
\* ---------------------------------------------------------------------------

\* guard.rs:631-643: the count goes up; the outermost pin enters (claiming an ID at the
\* thread's first), a nested one returns its guard at once.
OpPin(t) ==
    /\ At(t, "idle") /\ phase[t] \in {"run", "post"}
    /\ IF h[t].pin = 0
       THEN /\ h' = [h EXCEPT ![t].pin = 1]
            /\ IF h[t].tid = NULL
               THEN Claim(t, TRUE, "en_act")              \* slots(), guard.rs:276-291
               ELSE Jump(t, "en_act") /\ UNCHANGED loc
            /\ UNCHANGED guards
       ELSE /\ h' = [h EXCEPT ![t].pin = @ + 1, ![t].nTok = @ + 1]
            /\ guards' = [guards EXCEPT ![t] = @ \cup {h[t].nTok + 1}]
            /\ UNCHANGED <<pc, stack, loc>>
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, held, phase>>

\* guard.rs:662: the activation of the thread's slot.
EnterActivate(t) ==
    /\ At(t, "en_act")
    /\ Call(t, "ac_tag", "en_epoch")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

\* guard.rs:664-669: the global epoch, read after the activation.
EnterReadEpoch(t) ==
    /\ At(t, "en_epoch")
    /\ loc' = [loc EXCEPT ![t].curr = epoch]
    /\ IF IsEnt(loc[t].cap) \/ epoch /= h[t].cEpoch
       THEN /\ Jump(t, "en_cold")
            /\ UNCHANGED h
       ELSE /\ h' = [h EXCEPT ![t].cBirth = epoch]
            /\ Jump(t, "en_done")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, cliV>>

\* guard.rs:675-680: what the activation took is walked.
EnterCold(t) ==
    /\ At(t, "en_cold")
    /\ IF IsEnt(loc[t].cap)
       THEN /\ loc' = [loc EXCEPT ![t].trav = loc[t].cap]
            /\ Call(t, "tv_swap", "en_cold2")
       ELSE /\ Jump(t, "en_cold2")
            /\ UNCHANGED loc
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* guard.rs:681-685: a moved epoch is published.
EnterCold2(t) ==
    /\ At(t, "en_cold2")
    /\ IF loc[t].curr /= h[t].cEpoch
       THEN /\ Call(t, "up_first", "en_done")
            /\ UNCHANGED h
       ELSE /\ h' = [h EXCEPT ![t].cBirth = loc[t].curr]
            /\ Jump(t, "en_done")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, cliV>>

\* guard.rs:639-642: the guard.
EnterDone(t) ==
    /\ At(t, "en_done")
    /\ h' = [h EXCEPT ![t].nTok = @ + 1]
    /\ guards' = [guards EXCEPT ![t] = @ \cup {h[t].nTok + 1}]
    /\ Jump(t, "idle")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, held, phase>>

\* do_update, guard.rs:575-576: the slot's own list word.
UpdLoadFirst(t) ==
    /\ At(t, "up_first")
    /\ IF first[h[t].tid] /= EMPTY THEN Call(t, "ac_tag", "up_act") ELSE Jump(t, "up_store")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

\* guard.rs:577-584: what that activation took is walked.
UpdActivated(t) ==
    /\ At(t, "up_act")
    /\ IF IsEnt(loc[t].cap)
       THEN /\ loc' = [loc EXCEPT ![t].trav = loc[t].cap]
            /\ Call(t, "tv_swap", "up_epoch")
       ELSE /\ Jump(t, "up_epoch")
            /\ UNCHANGED loc
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* guard.rs:586: the epoch, read again after the walk.
UpdReadEpoch(t) ==
    /\ At(t, "up_epoch")
    /\ loc' = [loc EXCEPT ![t].curr = epoch]
    /\ Jump(t, "up_store")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* guard.rs:587/590 and 601-603: the publication of the era, mirrored in the handle.
UpdStoreEra(t) ==
    /\ At(t, "up_store")
    /\ era' = [era EXCEPT ![h[t].tid] = loc[t].curr]
    /\ tagged' = [tagged EXCEPT ![h[t].tid] = FALSE]
    /\ h' = [h EXCEPT ![t].cEpoch = loc[t].curr, ![t].cBirth = loc[t].curr]
    /\ Jump(t, "tn_epoch")
    /\ UNCHANGED <<tblV, idV, epoch, first, nodeV, batV, errV, loc, cliV>>

\* transition, guard.rs:705-708: stable, or once more. (The 16th attempt's slow path is
\* out of the model: unreachable while the epoch moves fewer than 16 times.)
TransReadEpoch(t) ==
    /\ At(t, "tn_epoch")
    /\ IF epoch = loc[t].curr
       THEN /\ Return(t)
            /\ UNCHANGED loc
       ELSE /\ loc' = [loc EXCEPT ![t].curr = epoch]
            /\ Jump(t, "up_first")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* ---------------------------------------------------------------------------
\* protect_load, guard.rs:344-415, through a guard token the thread holds
\* ---------------------------------------------------------------------------

OpLoad(t, g) ==
    /\ At(t, "idle") /\ phase[t] \in {"run", "post"}
    /\ g \in guards[t]
    /\ loc' = [loc EXCEPT ![t].tok = g]
    /\ Jump(t, "ld_ptr")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* guard.rs:357.
LoadPtr(t) ==
    /\ At(t, "ld_ptr")
    /\ loc' = [loc EXCEPT ![t].ptr = cell]
    /\ Jump(t, "ld_epoch")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* guard.rs:360-375: the epoch against the handle's cache; the cold path claims an ID
\* when the handle has none (guard.rs:383).
LoadEpoch(t) ==
    /\ At(t, "ld_epoch")
    /\ IF epoch <= h[t].cEpoch
       THEN /\ held' = [held EXCEPT ![t] = @ \cup {<<loc[t].tok, loc[t].ptr>>}]
            /\ Jump(t, "idle")
            /\ UNCHANGED loc
       ELSE /\ IF h[t].tid = NULL
               THEN /\ pc' = [pc EXCEPT ![t] = "ct_start"]
                    /\ stack' = [stack EXCEPT ![t] = <<"lc_store">> \o @]
                    /\ loc' = [loc EXCEPT ![t].viaTid = TRUE, ![t].curr = epoch]
               ELSE /\ loc' = [loc EXCEPT ![t].curr = epoch]
                    /\ Jump(t, "lc_store")
            /\ UNCHANGED held
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, guards, phase>>

\* guard.rs:402-404: the era is published on the thread's slot.
ColdStoreEra(t) ==
    /\ At(t, "lc_store")
    /\ era' = [era EXCEPT ![h[t].tid] = loc[t].curr]
    /\ tagged' = [tagged EXCEPT ![h[t].tid] = FALSE]
    /\ h' = [h EXCEPT ![t].cEpoch = loc[t].curr]
    /\ Jump(t, "lc_ptr")
    /\ UNCHANGED <<tblV, idV, epoch, first, nodeV, batV, errV, loc, cliV>>

\* guard.rs:406.
ColdLoadPtr(t) ==
    /\ At(t, "lc_ptr")
    /\ loc' = [loc EXCEPT ![t].ptr = cell]
    /\ Jump(t, "lc_epoch")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* guard.rs:409-413: converged, or once more. (Escalation after 16 attempts is out of
\* the model, as the slow path is.)
ColdReadEpoch(t) ==
    /\ At(t, "lc_epoch")
    /\ IF epoch = loc[t].curr
       THEN /\ held' = [held EXCEPT ![t] = @ \cup {<<loc[t].tok, loc[t].ptr>>}]
            /\ Jump(t, "idle")
            /\ UNCHANGED loc
       ELSE /\ loc' = [loc EXCEPT ![t].curr = epoch]
            /\ Jump(t, "lc_store")
            /\ UNCHANGED held
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, guards, phase>>

\* ---------------------------------------------------------------------------
\* Guard drop: unpin, leave, leave_slot: guard.rs:437-529; ThreadSlots::leave, slot.rs:628-640
\* ---------------------------------------------------------------------------

\* guard.rs:437-445 and 482-487: the count at 1 leaves (a late section ends as an exit
\* does); otherwise the count goes down, never below 0.
OpDrop(t, g) ==
    /\ At(t, "idle") /\ phase[t] \in {"run", "post"}
    /\ g \in guards[t]
    /\ guards' = [guards EXCEPT ![t] = @ \ {g}]
    /\ held' = [held EXCEPT ![t] = {x \in @ : x[1] /= g}]
    /\ IF h[t].pin = 1
       THEN IF h[t].late
            THEN /\ h' = [h EXCEPT ![t].pin = 0, ![t].late = FALSE]
                 /\ Call(t, "cu_start", "idle")
                 /\ UNCHANGED loc
            ELSE /\ h' = [h EXCEPT ![t].pin = 0]
                 /\ IF h[t].tid = NULL                     \* slots(), guard.rs:521
                    THEN /\ pc' = [pc EXCEPT ![t] = "ct_start"]
                         /\ stack' = [stack EXCEPT ![t] = <<"lv_mark", "dp_left">> \o @]
                         /\ loc' = [loc EXCEPT ![t].viaTid = TRUE]
                    ELSE /\ Call(t, "lv_mark", "dp_left")
                         /\ UNCHANGED loc
       ELSE /\ h' = [h EXCEPT ![t].pin = IF @ = 0 THEN 0 ELSE @ - 1]
            /\ UNCHANGED <<pc, stack, loc>>
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, phase>>

\* slot.rs:629-638 (LeaveMark): the era word is tagged.
LeaveMark(t) ==
    /\ At(t, "lv_mark")
    /\ tagged' = [tagged EXCEPT ![h[t].tid] = TRUE]
    /\ Jump(t, "lv_xchg")
    /\ UNCHANGED <<tblV, idV, epoch, first, era, nodeV, batV, errV, loc, h, cliV>>

\* slot.rs:639 (Leave): the exchange of the list word to INVPTR takes what it held.
LeaveExchange(t) ==
    /\ At(t, "lv_xchg")
    /\ loc' = [loc EXCEPT ![t].cap = first[h[t].tid]]
    /\ first' = [first EXCEPT ![h[t].tid] = INV]
    /\ Return(t)
    /\ UNCHANGED <<tblV, idV, epoch, era, tagged, nodeV, batV, errV, h, cliV>>

\* guard.rs:489-491, 505-509: what the leave took is walked.
DropLeft(t) ==
    /\ At(t, "dp_left")
    /\ IF IsEnt(loc[t].cap)
       THEN /\ loc' = [loc EXCEPT ![t].trav = loc[t].cap]
            /\ Call(t, "tv_swap", "dp_drain")
       ELSE /\ Jump(t, "dp_drain")
            /\ UNCHANGED loc
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, h, cliV>>

\* guard.rs:510-512: the cache is drained.
DropDrain(t) ==
    /\ At(t, "dp_drain")
    /\ IF h[t].cache /= {} THEN Call(t, "dr", "idle") ELSE Jump(t, "idle")
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, loc, h, cliV>>

\* drain_free_list, guard.rs:1714-1733, and free_batch_list, reclaim.rs:310-352: one
\* batch of the cache is freed, the destructors of its values run.
Drain(t) ==
    /\ At(t, "dr")
    /\ IF h[t].cache = {}
       THEN /\ Return(t)
            /\ UNCHANGED <<h, bSt, nodeSt>>
       ELSE \E b \in h[t].cache :
            /\ h' = [h EXCEPT ![t].cache = @ \ {b}]
            /\ bSt' = [bSt EXCEPT ![b] = "freed"]
            /\ nodeSt' = [n \in NodeIds |-> IF n \in bNodes[b] THEN "freed" ELSE nodeSt[n]]
            /\ UNCHANGED <<pc, stack>>
    /\ UNCHANGED <<tblV, idV, epoch, slotV, cell, nodeBirth, nxt, refs, adj, bMin, bNodes,
                   errV, loc, cliV>>

====
