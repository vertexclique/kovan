---- MODULE MC ----
(****************************************************************************)
(* Model checking of base.tla: each thread's own choices (which operation   *)
(* it starts next) are counted and bounded; every step inside an operation  *)
(* is left free. The limits and the two switches below select a scenario of *)
(* ../modeling-brief.md; see brief-coverage.md for which file checks what.  *)
(****************************************************************************)
EXTENDS base

CONSTANTS
    PinLimit,       \* pin() calls a thread makes at most, before its exit begins
    LoadLimit,      \* protected loads
    ReplaceLimit,   \* a value swapped out and retired
    OwnLimit,       \* a value never shared, retired
    FlushLimit,     \* flush() calls
    Late,           \* the threads that start operations once their exit has begun: from the
                    \* destructors it runs, and from thread-local destructors after it
    PostLimit,      \* how many such a thread starts there, of every kind together
    GuardPastExit,  \* TRUE: such a thread may keep a guard in a thread-local that is destroyed
                    \* after kovan's exit. FALSE: it drops its guards before it ends. (A guard
                    \* that is never dropped is one a thread keeps to its end.)
    Retirers,       \* the threads that retire and flush (the others pin, load and exit)
    Givers,         \* the threads that swap a value out and leave its retire to a retirer
    LocalFirst,     \* TRUE: a thread at a private step takes it before any thread moves
    DEAD            \* what no step can use (Forget)

VARIABLE cnt
mcVars == <<vars, cnt>>

MCInit ==
    /\ Init
    /\ cnt = [t \in Threads |->
                [pins |-> 0, loads |-> 0, reps |-> 0, owns |-> 0, flushes |-> 0, post |-> 0]]

\* One more operation: before the exit one of the kind f, n of which a thread starts at most;
\* from the exit on one of PostLimit. (What a thread was given to retire is limited by those
\* who give.)
Starts(t, f, n) ==
    IF phase[t] = "post"
    THEN t \in Late /\ cnt[t].post < PostLimit /\ cnt' = [cnt EXCEPT ![t].post = @ + 1]
    ELSE IF f = "given" THEN UNCHANGED cnt
    ELSE cnt[t][f] < n /\ cnt' = [cnt EXCEPT ![t][f] = @ + 1]

MCOp(t) ==
    \/ Starts(t, "pins", PinLimit) /\ OpPin(t)
    \/ \E g \in guards[t] :
          \/ Starts(t, "loads", LoadLimit) /\ OpLoad(t, g)
          \/ /\ t \in Retirers \cup Givers /\ Starts(t, "reps", ReplaceLimit)
             /\ OpReplace(t, g, t \in Givers)
          \/ OpDrop(t, g) /\ UNCHANGED cnt
    \/ t \in Retirers /\ Starts(t, "owns", OwnLimit) /\ OpRetireOwn(t)
    \/ t \in Retirers /\ Starts(t, "given", 0) /\ OpRetireGiven(t)
    \/ t \in Retirers /\ Starts(t, "flushes", FlushLimit) /\ OpFlush(t)
    \/ /\ guards[t] = {} \/ (GuardPastExit /\ t \in Late)
       /\ OpExit(t) /\ UNCHANGED cnt
    \/ /\ OpEnd(t) /\ UNCHANGED cnt

\* The steps that commute with every step of another thread, and that no invariant can see the
\* wait for. Taking such a step at once leaves out only interleavings that end in the same
\* states, so at most one thread is at one of them. (RESULTS.txt has the comparison with every
\* interleaving searched, the .full lines.)
\*   - Control flow; the writes to a table or a page that is not published; a new value's birth
\*     taken from the handle; the reads of what no thread changes any more (a table or a page
\*     that is published). A claim that finds no ID ends at once, which is when an ID that is
\*     free counts as missed.
\*   - Where no other thread retires (Alone): what a thread does with its own slot, and its
\*     reads of the epoch. Another thread reaches them only in a retire, a flush, or an exit
\*     with a batch. The same for the shared pointer, where no other thread swaps it.
Alone(t) == Retirers \subseteq {t}
OnOwnSlot(t) ==
    \/ pc[t] \in {"ac_tag", "ac_xchg", "en_epoch", "up_first", "up_epoch", "up_store", "tn_epoch",
                 "ld_epoch", "lc_store", "lc_epoch", "lv_mark", "lv_xchg"}
    \/ pc[t] \in {"sc_first", "sc_era"} /\ loc[t].i = h[t].tid
    \/ pc[t] \in {"in_first", "in_era", "in_xchg", "in_tag"} /\ loc[t].s = h[t].tid
Private(t) ==
    \/ Control(t)
    \/ pc[t] \in {"gl_build", "pg_build", "pg_zero", "pg_pairs", "pg_help"}
    \/ pc[t] = "gl_load" /\ table /= NULL
    \/ pc[t] = "pg_load" /\ pagePtr[PageOf(loc[t].cur)] /= NULL
    \/ pc[t] = "ct_done" /\ pagePtr[PageOf(loc[t].tid)] /= NULL
    \/ pc[t] \in {"rp_new", "ro_new"} /\ (h[t].cBirth /= 0 \/ Alone(t))
    \/ Alone(t) /\ OnOwnSlot(t)
    \/ (Retirers \cup Givers) \subseteq {t} /\ pc[t] \in {"ld_ptr", "lc_ptr"}

\* What an operation read is overwritten with DEAD when the operation has ended, and what a claim
\* of an ID went through when the claim has (Forget), before any thread takes another step. No
\* step reads it any more (brief-coverage.md, "How the search is made smaller"), so this changes
\* no behaviour, and states that differ in nothing else become one.
\* Kept: a destructor's operations left to start, the handle that waits while a retire after the
\* exit runs, and what place_all was given, which goes on around a destructor.
LocDead == [f \in DOMAIN LocInit |-> DEAD]
Kept(t) ==
    CASE pc[t] \in ClaimLabels -> loc[t]
      [] pc[t] = "idle" ->
            [LocDead EXCEPT !.sav = loc[t].sav, !.adv = loc[t].adv, !.oadv = loc[t].oadv]
      [] pc[t] \in {"dt_next", "dt_op"} ->
            [LocDead EXCEPT !.sav = loc[t].sav, !.adv = loc[t].adv, !.oadv = loc[t].oadv,
                            !.dn = loc[t].dn]
      [] OTHER ->
            [loc[t] EXCEPT !.handed = DEAD, !.w = DEAD, !.seen = DEAD, !.saw = DEAD, !.re = DEAD,
                           !.dry = DEAD, !.cur = DEAD, !.g = DEAD, !.tid = DEAD]
Forget(t) ==
    /\ loc' = [loc EXCEPT ![t] = Kept(t)]
    /\ UNCHANGED <<tblV, idV, epoch, slotV, nodeV, batV, errV, pc, stack, h, cliV, cnt>>

MCNext ==
    LET ended  == {t \in Threads : loc[t] /= Kept(t)}
        first1 == {t \in Threads : LocalFirst /\ Private(t)} IN
    IF ended /= {}
    THEN \E t \in ended : Forget(t)
    ELSE IF first1 /= {}
    THEN \E t \in first1 : Internal(t) /\ UNCHANGED cnt
    ELSE \E t \in Threads : (Internal(t) /\ UNCHANGED cnt) \/ MCOp(t)

MCSpec == MCInit /\ [][MCNext]_mcVars

\* For a hunt only (CONSTRAINT): the retirers do nothing until every other thread has
\* used up its operations after its exit and holds one guard. It leaves behaviours out,
\* so it serves to look for a violation and never to conclude that there is none.
Untouched(t) ==
    /\ cnt[t] = [pins |-> 0, loads |-> 0, reps |-> 0, owns |-> 0, flushes |-> 0, post |-> 0]
    /\ phase[t] = "run" /\ pc[t] = "idle"
KeeperReady(t) ==
    phase[t] = "post" /\ pc[t] = "idle" /\ cnt[t].post = PostLimit /\ Cardinality(guards[t]) = 1
RetirersLast ==
    (\A r \in Retirers : Untouched(r)) \/ (\A k \in Threads \ Retirers : KeeperReady(k))

\* For a hunt only, as RetirersLast: a retirer's section after its exit has one guard, which
\* only a destructor drops, and one value at a time waits in its batch. That destructor runs
\* the last two operations, once its thread no longer has the ID of the flush that runs it.
\* The other threads only pin, inside that flush.
OthersInside ==
    /\ \A k \in Threads \ Retirers :
          \/ Untouched(k)
          \/ /\ pc[k] = "idle" => guards[k] /= {}
             /\ \E r \in Retirers : cnt[r].post >= PostLimit - 2 /\ loc[r].adv /= NULL
    /\ \A r \in Retirers :
          /\ Cardinality(guards[r]) <= 1 /\ h[r].bCount <= 1
          /\ (pc[r] = "idle" /\ cnt[r].post > 0) => guards[r] /= {}
          /\ cnt[r].post > PostLimit - 2 => h[r].tid /= loc[r].adv

\* Threads of one role are interchangeable.
Role(t) == <<t \in Retirers, t \in Givers, t \in Late>>
Symm == {p \in Permutations(Threads) : \A t \in Threads : Role(p[t]) = Role(t)}

\* Depth guard for simulation runs.
Finite == TLCGet("level") < 2000

====
