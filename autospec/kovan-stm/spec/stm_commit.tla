---- MODULE stm_commit ----
(***************************************************************************)
(* Transaction::commit with something stored (transaction.rs:275-370),     *)
(* Write::commit (67-83), unlock (89-93), and the end of an attempt         *)
(* (113-124, lib.rs:139-178). Line references are to kovan-stm/src/.        *)
(***************************************************************************)
EXTENDS stm_run

\* ---------------------------------------------------------------------------
\* The order of the commit's phases
\* ---------------------------------------------------------------------------
\* In the code: every lock, the clock, every read entry, then for each variable swap,
\* retire, unlock. The switches of stm_state.tla change that order.

\* The first step of publishing x.
Publish(f, x) ==
    [f EXCEPT !.x = x,
              !.pc = CASE "publish_first" \in Seeded -> "unlock"
                       [] "retire_linked" \in Seeded -> "retire"
                       [] OTHER -> "swap"]

StartPublish(f) == Publish(f, Min(f.ws))

\* Every variable is published.
Published(f) ==
    [f EXCEPT !.x = 0,
              !.pc = CASE f.olds /= {} -> "retire"                               \* RetireLast
                       [] "late_abort" \in Seeded /\ f.todo /= {} -> "val"
                       [] OTHER -> "fin"]

\* What follows x: the next variable of the write set (357), or the end.
NextVar(f, x) ==
    LET rest == {y \in f.ws : y > x}
    IN IF rest = {} THEN Published(f) ELSE Publish(f, Min(rest))

AfterVal(f) ==
    CASE ClockLate -> [f EXCEPT !.pc = "clk"]
      [] "late_abort" \in Seeded -> [f EXCEPT !.pc = "fin"]
      [] OTHER -> StartPublish(f)

AfterClock(f) ==
    CASE "early_clock" \in Seeded -> [f EXCEPT !.pc = "lk_load", !.x = Min(f.ws)]
      [] ClockLate \/ f.todo = {} \/ "late_abort" \in Seeded -> StartPublish(f)
      [] OTHER -> [f EXCEPT !.pc = "val"]

AfterLocks(f) ==
    CASE ~ClockLate /\ "early_clock" \notin Seeded -> [f EXCEPT !.pc = "clk", !.x = 0]
      [] f.todo /= {} -> [f EXCEPT !.pc = "val", !.x = 0]
      [] ClockLate -> [f EXCEPT !.pc = "clk", !.x = 0]
      [] OTHER -> StartPublish(f)

\* The commit fails: the locks taken are given back, then the attempt ends.
GiveUp(f) == [f EXCEPT !.pc = IF f.held = {} THEN "rb" ELSE "undo", !.x = 0, !.seen = 0, !.todo = {}]

\* The commit hooks run (364-367). Planted "hooks_first": before the variables are unlocked.
CommitHooks(f) == IF f.held /= {} THEN {"a commit hook ran under a lock"} ELSE {}
Decided(f) == IF "hooks_first" \in Seeded THEN CommitHooks(f) ELSE {}

\* The rollback hooks run (transaction.rs:113-124).
RollbackHooks(f, committed) ==
    IF committed \/ \E x \in Vars : \E i \in 1..Len(chain[x]) : chain[x][i] = f.id
    THEN {"a rollback hook ran after a commit"} ELSE {}

\* ---------------------------------------------------------------------------
\* 1. The locks, transaction.rs:276-308
\* ---------------------------------------------------------------------------

\* A lock that another commit holds ends this one: 280-286. The locks of the variables
\* before x are given back; before 0f88841 they were kept ("keep_locks").
MeetLock(f) == IF "keep_locks" \in Seeded THEN [GiveUp(f) EXCEPT !.pc = "rb"] ELSE GiveUp(f)

\* 278: the word of x.
LockLoad(t) ==
    /\ At(t, "lk_load")
    /\ LET f == Top(t)
           w == word[f.x]
       IN IF w.lock
          THEN SetTop(t, MeetLock(f)) /\ odd' = odd \cup Blame(t, f, f.x)
          ELSE SetTop(t, [f EXCEPT !.pc = "lk_cas", !.seen = w.ver]) /\ UNCHANGED odd
    /\ UNCHANGED <<shared, made, inner, over, owner, hist>>

\* 287-307: the compare-exchange. When it fails the word it found is looked at again (294,
\* then 280); a spurious failure changes nothing and is left out. When it succeeds and the
\* transaction read x, the version locked is compared with the version read (299-307).
LockCas(t) ==
    /\ At(t, "lk_cas")
    /\ LET f == Top(t)
           x == f.x
           w == word[x]
           g == [f EXCEPT !.held = @ \cup {x}, !.seen = 0]
           rest == {y \in f.ws : y > x}
           older == x \in DOMAIN f.rs /\ w.ver > f.rs[x].ver /\ "no_lock_check" \notin Seeded
       IN IF (w.lock \/ w.ver /= f.seen) /\ "blind_lock" \notin Seeded
          THEN /\ IF w.lock
                  THEN SetTop(t, MeetLock(f)) /\ odd' = odd \cup Blame(t, f, x)
                  ELSE SetTop(t, [f EXCEPT !.seen = w.ver]) /\ UNCHANGED odd
               /\ UNCHANGED <<word, owner>>
          ELSE /\ word' = [word EXCEPT ![x].lock = TRUE]
               /\ owner' = [owner EXCEPT ![x] = f.id]
               /\ IF older
                  THEN SetTop(t, GiveUp(g)) /\ odd' = odd \cup Blame(t, f, x)
                  ELSE /\ SetTop(t, IF rest = {} THEN AfterLocks(g)
                                    ELSE [g EXCEPT !.pc = "lk_load", !.x = Min(rest)])
                       /\ UNCHANGED odd
    /\ UNCHANGED <<clock, chain, gone, made, inner, over, hist>>

\* unlock, 89-93: one variable, in address order; the version stays.
AbortUnlock(t) ==
    /\ At(t, "undo")
    /\ LET f == Top(t)
           x == Min(f.held)
       IN /\ word' = [word EXCEPT ![x].lock = FALSE]
          /\ owner' = [owner EXCEPT ![x] = NULL]
          /\ SetTop(t, [f EXCEPT !.held = @ \ {x}, !.pc = IF f.held = {x} THEN "rb" ELSE "undo"])
    /\ UNCHANGED <<clock, chain, gone, made, inner, over, hist, odd>>

\* ---------------------------------------------------------------------------
\* 2. The clock, transaction.rs:323-324
\* ---------------------------------------------------------------------------

ClockBump(t) ==
    /\ At(t, "clk")
    /\ LET e  == EngineOf[t]
           wv == clock[e] + 1
           f  == AfterClock([Top(t) EXCEPT !.wv = wv])
           st == [stack EXCEPT ![t][1] = f]
           r  == Ranked(word, st, wv)
       IN /\ IF Track
             THEN /\ clock' = [clock EXCEPT ![e] = IF "clock_stuck" \in Seeded THEN @ ELSE wv]
                  /\ stack' = st
                  /\ UNCHANGED word
             ELSE clock' = [clock EXCEPT ![e] = r.clock] /\ stack' = r.stack /\ word' = r.word
          /\ odd' = odd \cup (IF f.pc \in {"swap", "unlock", "retire"} THEN Decided(f) ELSE {})
    /\ UNCHANGED <<chain, gone, made, inner, over, owner, hist>>

\* ---------------------------------------------------------------------------
\* 3. The read entries, transaction.rs:331-354
\* ---------------------------------------------------------------------------

\* One entry the transaction did not store to (334), in address order: its word must be
\* unlocked and no newer than what was read (343).
Validate(t) ==
    /\ At(t, "val")
    /\ LET f == Top(t)
           x == Min(f.todo)
           w == word[x]
           g == [f EXCEPT !.todo = @ \ {x}]
       IN IF (w.lock \/ w.ver > f.rs[x].ver) /\ "skip_validation" \notin Seeded
          THEN SetTop(t, GiveUp(f)) /\ odd' = odd \cup Blame(t, f, x)
          ELSE /\ SetTop(t, IF g.todo = {} THEN AfterVal(g) ELSE g)
               /\ odd' = odd \cup (IF g.todo = {} THEN Decided(f) ELSE {})
    /\ UNCHANGED <<shared, made, inner, over, owner, hist>>

\* ---------------------------------------------------------------------------
\* 4. The variables, transaction.rs:357-359: Write::commit, 67-83
\* ---------------------------------------------------------------------------

\* 72-74: the new node goes in, the node it replaces comes out.
Swap(t) ==
    /\ At(t, "swap")
    /\ LET f   == Top(t)
           x   == f.x
           old == Cur(x)
           g   == [f EXCEPT !.olds = IF "retire_linked" \in Seeded THEN {} ELSE @ \cup {<<x, old>>}]
       IN /\ chain' = IF Track THEN [chain EXCEPT ![x] = Append(@, f.id)] ELSE chain
          /\ SetTop(t, IF RetireLast \/ "retire_linked" \in Seeded THEN [g EXCEPT !.pc = "unlock"]
                       ELSE [g EXCEPT !.pc = "retire"])
          /\ odd' = odd \cup (IF Track /\ x \in DOMAIN f.rs /\ f.rs[x].node /= old
                              THEN {"an update was lost"} ELSE {})
    /\ UNCHANGED <<clock, word, gone, made, inner, over, owner, hist>>

\* 75-80: the replaced node is handed to kovan.
Retire(t) ==
    /\ At(t, "retire")
    /\ LET f   == Top(t)
           o   == IF "retire_linked" \in Seeded THEN <<f.x, Cur(f.x)>>
                  ELSE CHOOSE y \in f.olds : \A z \in f.olds : y[1] <= z[1]
           g   == [f EXCEPT !.olds = @ \ {o}]
           next == CASE "retire_twice" \in Seeded /\ o \notin gone -> f
                     [] "retire_linked" \in Seeded -> [g EXCEPT !.pc = "swap"]
                     [] "publish_first" \in Seeded -> NextVar(g, f.x)
                     [] RetireLast -> IF g.olds = {} THEN [g EXCEPT !.pc = "fin"] ELSE g
                     [] OTHER -> [g EXCEPT !.pc = "unlock"]
       IN /\ gone' = IF Track THEN gone \cup {o} ELSE gone
          /\ odd' = odd \cup (IF Track /\ o \in gone THEN {"retired twice"} ELSE {})
                        \cup (IF Track /\ o[2] = Cur(o[1]) THEN {"retired while linked"} ELSE {})
          /\ SetTop(t, next)
    /\ UNCHANGED <<clock, word, chain, made, inner, over, owner, hist>>

\* The commit is inside a call of kovan's that can run destructors: the retire of 79, which
\* has handed over its node, or the one of var.rs:63, when the entry just published held the
\* last reference to its variable (68; the entry's fields drop at 83).
InKovan(f) ==
    IF RetireLast THEN f.pc \in {"retire", "fin"}
    ELSE f.pc = "unlock" \/ (f.pc = "swap" /\ f.held /= f.ws)

\* kovan runs the destructors of values it frees before such a call returns
\* (kovan/src/guard.rs:1258-1260), on this thread, one after the other. One of them runs a
\* transaction: a new frame on top of this one.
Destructor(t) ==
    /\ DtorProg /= {} /\ inner[t] < MaxInner
    /\ stack[t] /= <<>> /\ InKovan(Top(t)) /\ Turn(t)
    /\ stack' = [stack EXCEPT ![t] = <<NewFrame("dtor")>> \o @]
    /\ inner' = [inner EXCEPT ![t] = @ + 1]
    /\ UNCHANGED <<shared, made, over, owner, hist, odd>>

\* One of them panics, and the panic leaves the call (kovan/src/reclaim.rs:344-347): the
\* loop at 357-359 stops where it is, the transaction's drop runs the rollback hooks
\* (committed is not set yet, 362), and the call to atomically unwinds. In the repair every
\* variable is published before the first retire, and committed is set by then.
RetirePanics(t) ==
    /\ PanicCrosses
    /\ stack[t] /= <<>> /\ InKovan(Top(t)) /\ Top(t).kind = "top" /\ Turn(t)
    /\ LET f == Top(t) IN
       /\ stack' = [stack EXCEPT ![t] = Tail(@)]
       /\ over' = [over EXCEPT ![t] = @ + 1]
       /\ hist' = Ended(f, RetireLast)
       /\ odd' = odd \cup (IF Track /\ ~RetireLast THEN RollbackHooks(f, FALSE) ELSE {})
    /\ UNCHANGED <<shared, made, inner, owner>>

\* 82: the new version, and with it the lock bit clear.
Unlock(t) ==
    /\ At(t, "unlock")
    /\ LET f == Top(t)
           x == f.x
           g == [f EXCEPT !.held = @ \ {x}]
       IN /\ word' = [word EXCEPT ![x] = [lock |-> FALSE, ver |-> f.wv]]
          /\ owner' = [owner EXCEPT ![x] = NULL]
          /\ SetTop(t, IF "publish_first" \in Seeded THEN [g EXCEPT !.pc = "swap"] ELSE NextVar(g, x))
          /\ odd' = odd \cup (IF Track /\ f.wv <= word[x].ver THEN {"a version did not grow"} ELSE {})
    /\ UNCHANGED <<clock, chain, gone, made, inner, over, hist>>

\* ---------------------------------------------------------------------------
\* The end of an attempt
\* ---------------------------------------------------------------------------

\* transaction.rs:362-369 and lib.rs:158: marked committed, the commit hooks run, the
\* transaction and then the guard drop, the call returns.
CommitEnd(t) ==
    /\ At(t, "fin")
    /\ LET f == Top(t) IN
       /\ stack' = [stack EXCEPT ![t] = Tail(@)]
       /\ over' = IF (f.kind = "top" \/ "inner_counts" \in Seeded) /\ t \notin Forever
                  THEN [over EXCEPT ![t] = @ + 1] ELSE over
       /\ hist' = Ended(f, TRUE)
       /\ odd' = odd \cup CommitHooks(f)
                     \cup (IF "rollback_too" \in Seeded THEN RollbackHooks(f, TRUE) ELSE {})
    /\ UNCHANGED <<shared, made, inner, owner>>

\* transaction.rs:113-124, then lib.rs:139-152 or 178: the transaction's drop runs the
\* rollback hooks, the guard drops, and the call starts again. (After Err(User) or a panic
\* it does not, lib.rs:156; the thread's next transaction then takes this one's place.)
AbortEnd(t) ==
    /\ At(t, "rb")
    /\ LET f == Top(t) IN
       /\ stack' = IF f.kind = "top" THEN [stack EXCEPT ![t] = Tail(@)]
                   ELSE [stack EXCEPT ![t][1] = NewFrame(f.kind)]
       /\ hist' = Ended(f, FALSE)
       /\ odd' = odd \cup (IF Track THEN RollbackHooks(f, FALSE) ELSE {})
    /\ UNCHANGED <<shared, made, inner, over, owner>>

====
