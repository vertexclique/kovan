---- MODULE stm_run ----
(***************************************************************************)
(* An attempt up to the end of its closure: the begin, the loads, the ways  *)
(* a closure can end, a transaction started inside it (lib.rs:115-180,      *)
(* transaction.rs:127-255). Line references are to kovan-stm/src/.          *)
(***************************************************************************)
EXTENDS stm_state

\* ---------------------------------------------------------------------------
\* The begin: lib.rs:125-132
\* ---------------------------------------------------------------------------

\* lib.rs:129 pins the attempt's guard, transaction.rs:131 loads the clock. One step: a node
\* retired between the two was unlinked before, so this attempt cannot load it.
Started(t, kind) ==
    [ NewFrame(kind) EXCEPT
        !.pc = "run",
        !.id = IF Track THEN <<t, made[t] + 1>>
               ELSE <<t, IF stack[t] = <<>> THEN 1 ELSE Len(stack[t])>>,
        !.rv = IF "stale_rv" \in Seeded /\ made[t] > 0 THEN 0 ELSE clock[EngineOf[t]],
        !.bf = DOMAIN hist ]

Begin(t) ==
    /\ made[t] < MaxAttempts[t]
    /\ \/ /\ stack[t] = <<>> /\ over[t] < Len(Prog[t]) /\ Turn(t)
          /\ stack' = [stack EXCEPT ![t] = <<Started(t, "top")>>]
       \/ /\ At(t, "begin")
          /\ SetTop(t, Started(t, Top(t).kind))
    /\ made' = IF Track THEN [made EXCEPT ![t] = @ + 1] ELSE made
    \* Without history the inner transactions are counted for each run of the closure.
    /\ inner' = IF ~Track /\ stack[t] = <<>> THEN [inner EXCEPT ![t] = 0] ELSE inner
    /\ UNCHANGED <<shared, over, owner, hist, odd>>

\* ---------------------------------------------------------------------------
\* Transaction::load, transaction.rs:174-231
\* ---------------------------------------------------------------------------

\* The closure can turn out to be a program that reads what it has read, and x.
\* A load of a variable the closure has stored answers from the write set and touches
\* nothing shared (transaction.rs:182-188): stores are private, and are folded into the
\* choice of the write set at the closure's end.
MayLoad(t, f, x) ==
    /\ f.n < MaxLoads
    /\ Reread \/ x \notin DOMAIN f.rs
    /\ \E p \in Programs(t, f) : DOMAIN f.rs \cup {x} \subseteq p.r

\* A load answers Err(Retry). The closure returns it (`?`); where a closure may go on, it
\* decides that in EndFail.
Refused(t, f, x) ==
    /\ SetTop(t, [f EXCEPT !.pc = IF GoOn THEN "run" ELSE "rb",
                           !.x = 0, !.seen = 0, !.ptr = NULL])
    /\ odd' = odd \cup Blame(t, f, x)

\* transaction.rs:192-197: the lock word, first look.
LoadWord(t, x) ==
    /\ At(t, "run")
    /\ LET f == [Top(t) EXCEPT !.n = @ + 1]
           w == word[x]
       IN /\ MayLoad(t, Top(t), x)
          /\ IF w.lock \/ (w.ver > f.rv /\ "no_rv_check" \notin Seeded)      \* 195-197
             THEN Refused(t, f, x)
             ELSE /\ SetTop(t, [f EXCEPT !.pc = "ld_ptr", !.x = x, !.seen = w.ver])
                  /\ UNCHANGED odd
    /\ UNCHANGED <<shared, made, inner, over, owner, hist>>

\* transaction.rs:200: the node pointer, under the attempt's guard. kovan protects a node
\* that is loaded under a live guard before it is retired.
LoadPtr(t) ==
    /\ At(t, "ld_ptr")
    /\ LET f == Top(t) IN
       /\ SetTop(t, [f EXCEPT !.pc = "ld_again", !.ptr = IF Track THEN Cur(f.x) ELSE NULL])
       /\ odd' = odd \cup (IF <<f.x, Cur(f.x)>> \in gone THEN {"loaded a retired node"} ELSE {})
    /\ UNCHANGED <<shared, made, inner, over, owner, hist>>

\* transaction.rs:203-230: the lock word again (204-206), the read entry (209-224), the
\* clone (227-230). The clone reads a node that never changes and that the guard holds, so
\* it is no step of its own.
LoadAgain(t) ==
    /\ At(t, "ld_again")
    /\ LET f       == Top(t)
           x       == f.x
           w       == word[x]
           again   == x \in DOMAIN f.rs
           blind   == again /\ "reread_unvalidated" \in Seeded
           changed == w.lock \/ (w.ver /= f.seen /\ "no_post_check" \notin Seeded)      \* 204
           differs == again /\ f.rs[x].ver /= f.seen                                    \* 210
       IN IF ~blind /\ (changed \/ differs)
          THEN Refused(t, f, x)
          ELSE /\ SetTop(t, [f EXCEPT !.pc = "run", !.x = 0, !.seen = 0, !.ptr = NULL,
                                      !.rs = IF again THEN @
                                             ELSE @ @@ (x :> [ver |-> f.seen, node |-> f.ptr])])
               /\ odd' = odd \cup (IF again /\ f.rs[x].node /= f.ptr
                                   THEN {"two values of one variable"} ELSE {})
    /\ UNCHANGED <<shared, made, inner, over, owner, hist>>

\* ---------------------------------------------------------------------------
\* The end of the closure
\* ---------------------------------------------------------------------------

\* An attempt ends: what the history keeps of it. An attempt that read nothing and did not
\* commit is in no dependency.
Ended(f, ok) ==
    IF Track /\ (ok \/ DOMAIN f.rs /= {})
    THEN hist @@ (f.id :> [ rd |-> [x \in DOMAIN f.rs |-> f.rs[x].node], ok |-> ok, bf |-> f.bf ])
    ELSE hist

\* The closure returns Ok having stored to W (lib.rs:137). transaction.rs:262-273: with
\* nothing stored the transaction is committed, with no validation: its hooks run, the call
\* returns. Otherwise the commit starts with the variable at the lowest address (276).
EndOk(t, W) ==
    /\ At(t, "run")
    /\ LET f == Top(t) IN
       /\ \E p \in Programs(t, f) : p.r = DOMAIN f.rs /\ p.w = W
       /\ IF W = {}
          THEN /\ stack' = [stack EXCEPT ![t] = Tail(@)]
               /\ over' = IF f.kind = "top" /\ t \notin Forever THEN [over EXCEPT ![t] = @ + 1] ELSE over
               /\ hist' = Ended(f, TRUE)
          ELSE /\ SetTop(t, [f EXCEPT !.pc = IF "early_clock" \in Seeded THEN "clk" ELSE "lk_load",
                                      !.ws = W, !.todo = DOMAIN f.rs \ W, !.x = Min(W),
                                      !.rv = 0, !.n = 0])
               /\ UNCHANGED <<over, hist>>
    /\ UNCHANGED <<shared, made, inner, owner, odd>>

\* The closure returns Err(Retry) or Err(User), or panics (lib.rs:139-156, or unwinding from
\* 135). The three do the same here: no lock is held, the transaction's drop runs the
\* rollback hooks, then the guard drops. An inner transaction starts again after it, so for
\* one of those only Err(Retry) is modeled.
EndFail(t) ==
    /\ MayFail \/ GoOn
    /\ At(t, "run")
    /\ SetTop(t, [Top(t) EXCEPT !.pc = "rb", !.n = 0])
    /\ UNCHANGED <<shared, made, inner, over, owner, hist, odd>>

\* The closure calls atomically: an independent transaction starts on the same thread
\* (nothing in lib.rs:115-180 looks for one under way).
Nest(t) ==
    /\ At(t, "run") /\ NestProg /= {} /\ inner[t] < MaxInner
    /\ stack' = [stack EXCEPT ![t] = <<NewFrame("nested")>> \o @]
    /\ inner' = [inner EXCEPT ![t] = @ + 1]
    /\ UNCHANGED <<shared, made, over, owner, hist, odd>>

====
