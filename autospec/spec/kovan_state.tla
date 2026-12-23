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
    Seeded          \* defects planted in the model, to check the checks (kovan_firstuse.tla);
                    \* empty unless a configuration says otherwise

ASSUME MaxIds % SlotsPerPage = 0
ASSUME Seeded \subseteq {"table_store", "page_store", "no_zero", "short_page", "id_before_page",
                         "claim_stale", "fresh_store"}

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

InitNode == <<"init", 0>>
NodeIds  == (Threads \X (1..MaxNodes)) \cup {InitNode}
Batches  == Threads \X (1..MaxBatches)
PageIds  == Threads \X (0..(NumPages - 1))

\* An entry of a slot's list: the node batch b placed in slot s (one per batch and slot).
Entry(b, s) == <<b, s>>
IsEnt(x)    == x \notin {NULL, INV, EMPTY}

VARIABLES
    \* The table and its pages (slot.rs:643-737, 854-863)
    table,      \* GLOBAL: NULL, or the thread whose table is published
    tableSt,    \* per thread, the table it built: "none", "private", "published", "freed"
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
    adj,        \* per batch: the retire's adjustment is applied (guard.rs:1625)
    bMin,       \* per batch: its smallest birth epoch
    bSt,        \* per batch: "none", "open", "submitted", "placed", "cached", "freed"
    bNodes,     \* per batch: its values
    \* What must never happen
    nullDeref,  \* a slot of a page that is not published was reached (slot.rs:741-750)
    badTrav,    \* an entry was walked twice (reclaim.rs:279-283)
    aborted,    \* a panic inside a thread-local destructor (guard.rs:1821-1823)
    \* Threads
    pc, stack, loc,
    h,          \* the thread's Handle (guard.rs:104-176)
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

LocInit == [ viaTid |-> FALSE, handed |-> 0, w |-> 0, seen |-> {}, cur |-> 0, g |-> 0, tid |-> NULL,
             cap |-> NULL, trav |-> NULL, tnext |-> NULL,
             curr |-> 0, ptr |-> NULL, tok |-> 0, node |-> NULL,
             b |-> NULL, pad |-> FALSE, placed |-> FALSE,
             max |-> 0, i |-> 0, own |-> <<>>, fill |-> <<>>, ins |-> <<>>,
             s |-> NULL, prev |-> NULL, behind |-> NULL, adjs |-> 0 ]

HInit == [ global |-> NULL, tid |-> NULL, pin |-> 0, cEpoch |-> 0, cBirth |-> 0,
           late |-> FALSE, exited |-> FALSE, panicked |-> FALSE,
           batch |-> NULL, bCount |-> 0, aCount |-> 0, cache |-> {},
           sentinel |-> "none", nNodes |-> 0, nBatches |-> 0, nTok |-> 0,
           exitTok |-> 0 ]   \* history: the guards the thread had made when it ended

Init ==
    /\ table = NULL
    /\ tableSt = [t \in Threads |-> "none"]
    /\ pagePtr = [p \in 0..(NumPages - 1) |-> NULL]
    /\ pageSt = [pg \in PageIds |-> "none"]
    /\ pageMem = [pg \in PageIds |-> [g \in Groups |-> GroupNone]]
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
Jump(t, l)     == pc' = [pc EXCEPT ![t] = l] /\ UNCHANGED stack
Call(t, f, r)  == pc' = [pc EXCEPT ![t] = f] /\ stack' = [stack EXCEPT ![t] = <<r>> \o @]
Return(t)      == pc' = [pc EXCEPT ![t] = Head(stack[t])] /\ stack' = [stack EXCEPT ![t] = Tail(@)]

\* era_covers, slot.rs:446-448: false for a tagged (left) slot.
Covers(i, min) == ~tagged[i] /\ era[i] >= min

\* Handle::exit_over, guard.rs:209-211 (in_reclaim is not modeled).
ExitOver(t) == h[t].exited /\ ~h[t].late

\* A claim of a thread ID, entered from `tid()` (guard.rs:247-261, viaTid) or from
\* `claim_tid` directly (the exit, guard.rs:1822); r is where the caller goes on.
Claim(t, viaTid, r) ==
    /\ pc' = [pc EXCEPT ![t] = "ct_start"]
    /\ stack' = [stack EXCEPT ![t] = <<r>> \o @]
    /\ loc' = [loc EXCEPT ![t].viaTid = viaTid]

====
