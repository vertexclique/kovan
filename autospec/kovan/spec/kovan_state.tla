---- MODULE kovan_state ----
(***************************************************************************)
(* The state of the model of kovan core (base.tla): constants, variables,  *)
(* the initial state, and the helpers every part uses for control flow.    *)
(***************************************************************************)
EXTENDS Naturals, Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Threads,        \* the threads of the process (strings)
    MaxIds,         \* MAX_THREADS, slot.rs:345 (65,536 in the code)
    SlotsPerPage,   \* SLOTS_PER_PAGE, slot.rs:333 (128)
    WordBits,       \* bits of a word of the released bitmap, slot.rs:656 (64)
    RetireFreq,     \* RETIRE_FREQ, slot.rs:407 (64)
    EpochFreq,      \* EPOCH_FREQ, slot.rs:410 (128)
    MaxNodes,       \* values one thread makes at most
    MaxBatches,     \* batches one thread starts at most
    NULL,           \* a null pointer, None
    INV,            \* INVPTR, retired.rs:19: a left slot's list word, a walked entry's next
    EMPTY,          \* 0: an active slot's empty list word
    DtorNodes,      \* which of the values a thread makes, by their number, have a destructor
                    \* that calls kovan, inside the free that runs it (DtorNext)
    DtorLen,        \* the operations such a destructor starts at most
    Built,          \* TRUE: the table and its pages are there from the start (made by Before), for
                    \* a configuration that is not about the first use
    Seeded          \* defects planted in the model, to check the checks; empty unless a
                    \* configuration says otherwise

ASSUME MaxIds % SlotsPerPage = 0
ASSUME Seeded \subseteq
    \* Of the first use (kovan_firstuse.tla).
    {"table_store", "page_store", "no_zero", "short_page", "id_before_page", "claim_stale", "fresh_store",
     \* Of a retire (kovan_retire.tla).
     "insert_uncounted",     \* a node put in a live slot is not counted
     \* What the code did, by the finding of ../confirmed-bugs.md it was.
     "pin_count_kept",       \* D-1: a pin that panicked leaves the pin count at 1
     "retire_claim_panics",  \* D-4: a retire that needs the epoch advanced panics with no ID left
     "flush_claim_panics",   \* D-4: a flush sets in_reclaim, then panics with no ID left
     "exit_claim_panics",    \* D-5: an exit with a batch panics with no ID left
     "exit_ends_section",    \* D-2, D-3: an exit ends the section of a guard that is live
     "one_pass_claim",       \* D-6: a claim gives up after one pass over the released IDs
     "exit_stays_owed",      \* D-7: an exit that is done leaves `late` set
     "exit_drops_kept",      \* D-8: an exit gives the ID back under a guard a destructor kept
     "exit_inside",          \* D-9: a drop inside a reclamation runs the exit it owes there
     \* What the steps that fix them could do wrong.
     "noid_exit_skips",      \* the exit of a thread with no ID does not place its batch
     "noid_frees",           \* the batch of a thread with no ID is freed and never placed
     "noid_stale_birth",     \* the births of a thread with no ID keep the epoch it first read
     "noid_birth_ahead",     \* or take the epoch an advance would have made
     "owed_exit_forgotten"}  \* an exit put off by a drop inside a reclamation never runs

\* REFC_PROTECT, retired.rs:27: what a batch's count starts at.
PROT == 1000

Ids      == 0..(MaxIds - 1)
NumPages == MaxIds \div SlotsPerPage
PageOf(i) == i \div SlotsPerPage                 \* tid >> PAGE_SHIFT, slot.rs:742
WordIds(w) == {i \in Ids : i \div WordBits = w}

Groups    == 0..(SlotsPerPage - 1)

\* What the bytes of one slot group of a page hold: its word pairs (the list words and
\* the era words), the words of its help states, and the bytes between those words.
\* "none": no memory. "raw": allocated and not written (whatever the allocator left).
\* "zero": zero bytes. "set": the words of an inactive group (ThreadSlots::new).
GroupNone == [pairs |-> "none", help |-> "none", pad |-> "none"]
GroupRaw  == [pairs |-> "raw",  help |-> "raw",  pad |-> "raw"]
GroupZeroed == [pairs |-> "zero", help |-> "zero", pad |-> "zero"]
GroupWhole(m) == m.pairs = "set" /\ m.help = "set" /\ m.pad = "zero"
PageNone  == [g \in Groups |-> GroupNone]
PageWhole == [g \in Groups |-> [pairs |-> "set", help |-> "set", pad |-> "zero"]]

InitNode == <<"init", 0>>
NodeIds  == (Threads \X (1..MaxNodes)) \cup {InitNode}
Batches  == Threads \X (1..MaxBatches)
Before   == "before"                           \* who made what is there from the start (Built)
Builders == Threads \cup {Before}
PageIds  == Builders \X (0..(NumPages - 1))

\* An entry of a slot's list: the node batch b placed in slot s (one per batch and slot).
Entry(b, s) == <<b, s>>
IsEnt(x)    == x \notin {NULL, INV, EMPTY}

VARIABLES
    \* The table and its pages (slot.rs:643-737, 919-935)
    table,      \* GLOBAL: NULL, or the builder whose table is published
    tableSt,    \* per builder, the table it built: "none", "private", "published", "freed"
    pagePtr,    \* pages[p]: NULL or the page published there
    pageSt,     \* per page built: "none", "private", "published", "freed"
    pageMem,    \* per page built, per slot group: what its bytes hold
    \* Thread IDs (slot.rs:651-656)
    nextTid, released,
    \* The global epoch (slot.rs:665)
    epoch,
    \* Slot 0 of every ID (slot.rs:543-547): the list word, the era, its tag
    first, era, tagged,
    \* One shared pointer and the values it has pointed to
    cell, nodeBirth, nodeSt,
    \* Batches and their entries
    nxt,        \* per entry made: NULL (not linked), INV (walked), or the entry behind it
    refs,       \* per batch: its count (retired.rs:88)
    adj,        \* per batch: the retire's adjustment is applied (guard.rs:1740)
    bMin,       \* per batch: its smallest birth epoch
    bSt,        \* per batch: "none", "open", "submitted", "placed", "cached", "freed"
    bNodes,     \* per batch: its values
    \* What must never happen
    nullDeref,  \* a slot of a page that is not published was reached (slot.rs:741-750)
    badTrav,    \* an entry was walked twice (reclaim.rs:279-283)
    aborted,    \* a panic inside a thread-local destructor (guard.rs:2039-2040)
    \* Threads
    pc, stack, loc,
    h,          \* the thread's Handle (guard.rs:126-203)
    guards,     \* the guard tokens a thread holds
    held,       \* <<token, value>>: what a thread loaded through a guard it holds
    phase       \* "run", "post" (thread-local destructors after kovan's exit), "done"

tblV  == <<table, tableSt, pagePtr, pageSt, pageMem>>
idV   == <<nextTid, released>>
slotV == <<first, era, tagged>>
nodeV == <<cell, nodeBirth, nodeSt>>
batV  == <<nxt, refs, adj, bMin, bSt, bNodes>>
errV  == <<nullDeref, badTrav, aborted>>
cliV  == <<guards, held, phase>>
vars  == <<tblV, idV, epoch, slotV, nodeV, batV, errV, pc, stack, loc, h, cliV>>

Lowest(S) == CHOOSE x \in S : \A y \in S : x <= y

\* A thread's scratch fields: what the operation it is in has read so far.
LocInit == [ how |-> "pin",       \* who claims an ID (Claim below)
             e0 |-> 0,            \* history: the epoch when the last claim began
             adv |-> NULL,        \* the ID place_all was given (guard.rs:1916)
             oadv |-> NULL,       \* the same, of the place_all a nested one runs in (exit_inside)
             give |-> FALSE,      \* the value unlinked goes to another thread, which retires it
             dn |-> 0,            \* operations a destructor may still start (DtorNext)
             sav |-> NULL,        \* the thread's own handle while a retire after the exit runs
             saw |-> FALSE,       \* the pass over the released IDs loaded one (claim_released)
             re |-> FALSE,        \* the claim is in its repeated passes (claim_reused)
             dry |-> FALSE,       \* history: no ID was free at some moment since the claim began
             handed |-> 0, w |-> 0, seen |-> {}, cur |-> 0, g |-> 0, tid |-> NULL,
             cap |-> NULL, trav |-> NULL, tnext |-> NULL,
             curr |-> 0, ptr |-> NULL, tok |-> 0, node |-> NULL,
             b |-> NULL, pad |-> FALSE, placed |-> FALSE,
             max |-> 0, i |-> 0, own |-> <<>>, fill |-> <<>>, ins |-> <<>>,
             s |-> NULL, prev |-> NULL, behind |-> NULL, adjs |-> 0 ]

HInit == [ global |-> NULL, tid |-> NULL, pin |-> 0, cEpoch |-> 0, cBirth |-> 0,
           late |-> FALSE, exited |-> FALSE,
           recl |-> FALSE,       \* in_reclaim
           panicked |-> NULL,    \* history: who panicked for want of an ID (loc.how)
           missed |-> FALSE,     \* history: a claim found no ID although one was free all the while
           kept |-> FALSE,       \* history: a flush returned and something retired was left
           batch |-> NULL, bCount |-> 0, aCount |-> 0, cache |-> {},
           sentinel |-> "none", nNodes |-> 0, nBatches |-> 0, nTok |-> 0,
           exitTok |-> 0 ]   \* history: the guards the thread had made when it ended

Init ==
    /\ table = IF Built THEN Before ELSE NULL
    /\ tableSt = [b \in Builders |-> IF Built /\ b = Before THEN "published" ELSE "none"]
    /\ pagePtr = [p \in 0..(NumPages - 1) |-> IF Built THEN <<Before, p>> ELSE NULL]
    /\ pageSt = [pg \in PageIds |-> IF Built /\ pg[1] = Before THEN "published" ELSE "none"]
    /\ pageMem = [pg \in PageIds |-> IF Built /\ pg[1] = Before THEN PageWhole ELSE PageNone]
    /\ nextTid = 0
    /\ released = {}
    /\ epoch = 1                                              \* slot.rs:665
    /\ first = [i \in Ids |-> INV]                            \* slot.rs:555
    /\ era = [i \in Ids |-> 0]                                \* slot.rs:556
    /\ tagged = [i \in Ids |-> TRUE]
    /\ cell = InitNode
    /\ nodeBirth = [n \in NodeIds |-> IF n = InitNode THEN 1 ELSE 0]
    /\ nodeSt = [n \in NodeIds |-> IF n = InitNode THEN "linked" ELSE "none"]
    /\ nxt = [e \in {} |-> NULL]
    /\ refs = [b \in Batches |-> 0]
    /\ adj = [b \in Batches |-> FALSE]
    /\ bMin = [b \in Batches |-> 0]
    /\ bSt = [b \in Batches |-> "none"]
    /\ bNodes = [b \in Batches |-> {}]
    /\ nullDeref = FALSE
    /\ badTrav = FALSE
    /\ aborted = FALSE
    /\ pc = [t \in Threads |-> "idle"]
    /\ stack = [t \in Threads |-> <<>>]
    /\ loc = [t \in Threads |-> LocInit]
    /\ h = [t \in Threads |-> HInit]
    /\ guards = [t \in Threads |-> {}]
    /\ held = [t \in Threads |-> {}]
    /\ phase = [t \in Threads |-> "run"]

\* ---------------------------------------------------------------------------
\* Control
\* ---------------------------------------------------------------------------

At(t, l)       == pc[t] = l /\ ~aborted

\* The thread runs code of its own: its body and the destructors of its thread-locals
\* ("idle"), or the destructor of a value that a free of its runs ("dt_op"). Every operation
\* starts there; one that a destructor starts returns to it ("dt_next").
Own(t)         == At(t, "idle") \/ At(t, "dt_op")
Back(t)        == IF pc[t] = "dt_op" THEN <<"dt_next">> ELSE <<>>

Jump(t, l)     == /\ pc' = [pc EXCEPT ![t] = l]
                  /\ stack' = [stack EXCEPT ![t] = Back(t) \o @]
Call(t, f, r)  == /\ pc' = [pc EXCEPT ![t] = f]
                  /\ stack' = [stack EXCEPT ![t] = <<r>> \o Back(t) \o @]
Return(t)      == /\ pc' = [pc EXCEPT ![t] = Head(stack[t])]
                  /\ stack' = [stack EXCEPT ![t] = Tail(@)]

\* era_covers, slot.rs:446-448: false for a tagged (left) slot.
Covers(i, min) == ~tagged[i] /\ era[i] >= min

\* The end of an operation: back to the thread's own code, or to the operation that runs this
\* one. An operation of one step (Stay). An operation whose last part is f (EndWith).
Finish(t)      == IF stack[t] = <<>> THEN Jump(t, "idle") ELSE Return(t)
Stay(t)        == /\ pc' = [pc EXCEPT ![t] = IF @ = "dt_op" THEN "dt_next" ELSE @]
                  /\ UNCHANGED stack
EndWith(t, f)  == IF stack[t] = <<>> /\ pc[t] /= "dt_op" THEN Call(t, f, "idle") ELSE Jump(t, f)

\* The innermost destructor the thread runs an operation for: its place on the stack, or 0.
DtorFrame(t) ==
    LET F == {k \in 1..Len(stack[t]) : stack[t][k] = "dt_next"} IN
    IF F = {} THEN 0 ELSE Lowest(F)
\* What the place_all that runs that destructor was given.
OuterAdv(t) == IF DtorFrame(t) = 0 THEN NULL ELSE loc[t].adv

\* in_reclaim: set by a flush (guard.rs:1905), by the exit (guard.rs:1961) and by every drain,
\* which puts back what it found (guard.rs:1830-1848).
Reclaiming(t) == h[t].recl

\* Handle::exit_over, guard.rs:236-238.
ExitOver(t) == h[t].exited /\ ~h[t].late /\ ~Reclaiming(t)

\* A claim of a thread ID by a handle that has none, and who makes it (how):
\*   "pin", "drop"  the outermost pin, the outermost drop: claim_slots, guard.rs:357-361
\*   "load"         a protected load: tid(), guard.rs:276-281
\*   "retire", "flush", "exit"  try_tid(), or try_claim() in the exit, guard.rs:287-311, 2045:
\*                  they go on without an ID when none is left
\* rs is where the caller goes on, l its scratch fields. A claim is at one of ClaimLabels
\* from there to its end.
ClaimLabels ==
    {"ct_start", "gl_load", "gl_build", "gl_cas", "at_handed", "at_word", "at_claim", "at_fresh",
     "pg_load", "pg_build", "pg_zero", "pg_pairs", "pg_help", "pg_cas", "at_cas", "ct_done"}
ClaimWith(t, how, rs, l) ==
    /\ pc' = [pc EXCEPT ![t] = "ct_start"]
    /\ stack' = [stack EXCEPT ![t] = rs \o Back(t) \o @]
    /\ loc' = [loc EXCEPT ![t] = [l EXCEPT !.how = how]]
Claim(t, how, r) == ClaimWith(t, how, <<r>>, loc[t])

====
