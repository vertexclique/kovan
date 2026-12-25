---- MODULE stm_state ----
(***************************************************************************)
(* The state of the model of kovan-stm (base.tla): constants, variables,   *)
(* the initial state, and the helpers every part uses.                     *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Threads,        \* the threads that run transactions
    NVars,          \* how many variables there are; numbered in the order of their addresses,
                    \* which is the order of a BTreeMap keyed by TVarId (transaction.rs:20, 104)
    Engines,        \* the Stm values (lib.rs:31), each with its own clock
    EngineOf,       \* [Threads -> Engines]: the engine whose atomically a thread calls
    Prog,           \* [Threads -> Seq(set of programs)]: the transactions of a thread, one
                    \* after the other. A program is [r |-> variables read, w |-> variables
                    \* stored]; the closure decides among the programs of the set as it goes
    NestProg,       \* the programs of a transaction started inside a closure ({}: none is)
    DtorProg,       \* the programs of a transaction that a destructor runs ({}: none does)
    Forever,        \* the threads that run their first transaction again and again
    MaxAttempts,    \* [Threads -> number]: attempts a thread starts at most, those of inner
                    \* transactions included
    MaxLoads,       \* loads of one attempt at most
    MaxInner,       \* inner transactions (nested, destructors') one thread starts at most
    Reread,         \* TRUE: a closure may load a variable it has loaded
    GoOn,           \* TRUE: a closure may go on after a load that answered Err(Retry)
    MayFail,        \* TRUE: a closure may end with Err or with a panic
    PanicCrosses,   \* TRUE: a destructor's panic leaves the retire (kovan without `std`)
    RetireLast,     \* TRUE: the repair proposed for STM-1: every variable is published and
                    \* unlocked before the first replaced node is retired
    ClockLate,      \* TRUE: the order proposed at transaction.rs:321: the clock moves after
                    \* the validation
    Track,          \* TRUE: attempts have names and the history is kept (safety). FALSE:
                    \* neither, and the clock's numbers are renamed to their ranks (liveness)
    PrivateFirst,   \* TRUE: the private steps of a thread are taken first (a reduction of the
                    \* search, see Private below)
    NULL,           \* nothing
    Fresh,          \* the node a variable was created with
    Seeded          \* defects planted in the model, to check the checks; empty unless a
                    \* configuration says otherwise

ASSUME Seeded \subseteq
    {"no_rv_check", "no_post_check", "reread_unvalidated", "skip_validation", "no_lock_check",
     "keep_locks", "blind_lock", "publish_first", "early_clock", "clock_stuck", "late_abort",
     "retire_linked", "retire_twice", "hooks_first", "rollback_too", "stale_rv", "inner_counts"}

Vars == 1..NVars

VARIABLES
    clock,      \* per engine: global_clock (lib.rs:35), counted in steps of one (2 in the code)
    word,       \* per variable: version_lock (var.rs:28), the lock bit and the version apart
    chain,      \* per variable: the attempts whose node a commit swapped into `data`
                \* (var.rs:32), oldest first; `data` points to the last one's
    gone,       \* the nodes handed to kovan: <<variable, the attempt that made the node>>
    stack,      \* per thread: its attempts under way, the innermost first
    made,       \* per thread: attempts started
    inner,      \* per thread: inner transactions started
    over,       \* per thread: transactions finished
    \* History, for the invariants only
    owner,      \* per variable: the attempt that set its lock bit, or NULL
    hist,       \* the attempts that have ended: [rd |-> what was read, ok |-> it committed,
                \* bf |-> the attempts that had ended when it began]
    odd         \* what went wrong at a step, by name (see the invariants in base.tla)

shared == <<clock, word, chain, gone>>
vars   == <<clock, word, chain, gone, stack, made, inner, over, owner, hist, odd>>

Min(S) == CHOOSE x \in S : \A y \in S : x <= y

\* The node `data` points to, named by the attempt that made it.
Cur(x) == IF chain[x] = <<>> THEN Fresh ELSE chain[x][Len(chain[x])]

\* An attempt: the Transaction (transaction.rs:96-111) and where its thread is in it.
\*   kind  "top": called by the thread. "nested": called in a closure. "dtor": called by a
\*         destructor that kovan runs inside a retire
\*   pc    "begin", "run" (in the closure, between two loads), "ld_ptr", "ld_again" (in a
\*         load), "lk_load", "lk_cas" (taking the lock of x), "clk", "val", "swap", "retire",
\*         "unlock" (publishing x), "undo" (giving back locks), "fin" (committed), "rb"
\*         (rolled back)
\*   rv    read_version       rs   read_set: variable -> version, and the node seen
\*   ws    write_set's keys   wv   write_version
\*   x     the variable of the step under way; seen, ptr: what was loaded of it
\*   held  the locks taken    todo the read entries still to validate
\*   olds  nodes swapped out and not retired yet
\*   n     loads made         bf   the attempts that had ended at the begin
NewFrame(kind) ==
    [ kind |-> kind, pc |-> "begin", id |-> NULL, rv |-> 0, rs |-> <<>>, ws |-> {}, wv |-> 0,
      x |-> 0, seen |-> 0, ptr |-> NULL, held |-> {}, todo |-> {}, olds |-> {}, n |-> 0, bf |-> {} ]

\* The next step of thread t touches nothing another thread can see: the hooks and the end of
\* an attempt, and the retire of a node, which is unlinked by then. With PrivateFirst such a
\* step is taken before any other thread moves. Nothing is lost by that: the step commutes
\* with every step of another thread, except that taken early it makes more attempts count as
\* ended when another one begins, and more nodes as retired when another one loads. Both only
\* ask more of the invariants. (Planted defects can break the reason, so not with one.)
Private(t) == stack[t] /= <<>> /\ stack[t][1].pc \in {"fin", "rb"} \cup (IF Seeded = {} THEN {"retire"} ELSE {})
Turn(t)    == PrivateFirst => Private(t) \/ \A u \in Threads : ~Private(u)

Top(t)       == stack[t][1]
At(t, l)     == stack[t] /= <<>> /\ stack[t][1].pc = l /\ Turn(t)
SetTop(t, f) == stack' = [stack EXCEPT ![t][1] = f]

\* The programs the closure of f may turn out to be.
Programs(t, f) ==
    CASE f.kind = "top"    -> Prog[t][over[t] + 1]
      [] f.kind = "nested" -> NestProg
      [] f.kind = "dtor"   -> DtorProg

\* Every attempt under way.
Live == UNION { {stack[t][i] : i \in 1..Len(stack[t])} : t \in Threads }
LiveIds == {f.id : f \in Live} \ {NULL}

Init ==
    /\ clock = [e \in Engines |-> 0]                              \* lib.rs:42
    /\ word = [x \in Vars |-> [lock |-> FALSE, ver |-> 0]]        \* var.rs:38
    /\ chain = [x \in Vars |-> <<>>]
    /\ gone = {}
    /\ stack = [t \in Threads |-> <<>>]
    /\ made = [t \in Threads |-> 0]
    /\ inner = [t \in Threads |-> 0]
    /\ over = [t \in Threads |-> 0]
    /\ owner = [x \in Vars |-> NULL]
    /\ hist = <<>>
    /\ odd = {}

\* ---------------------------------------------------------------------------
\* Why an attempt gives up
\* ---------------------------------------------------------------------------

\* Attempt f of thread t gives up at variable x, whose word it just looked at: because the
\* word is locked, or because its version is newer than what f may see. That is as it should
\* be when a transaction of another thread that overlaps f is the reason. Otherwise:
\*   "without cause"      the lock belongs to no attempt under way, or the version was there
\*                        before f began
\*   "blocked by itself"  the lock is held by an attempt of t itself, further out
\*   "undone by itself"   the version was written by a transaction t ran inside f
Blame(t, f, x) ==
    IF ~Track THEN {}
    ELSE IF word[x].lock
         THEN IF owner[x] \notin LiveIds THEN {"without cause"}
              ELSE IF owner[x][1] = t THEN {"blocked by itself"} ELSE {}
         ELSE IF Cur(x) \in f.bf \cup {Fresh} THEN {"without cause"}
              ELSE IF Cur(x)[1] = t THEN {"undone by itself"} ELSE {}

\* ---------------------------------------------------------------------------
\* Ranks, for the configurations without history
\* ---------------------------------------------------------------------------

\* Every decision of the code compares two of its version numbers. Renaming each number in
\* use to its rank keeps every comparison, and keeps the clock from growing for good in a run
\* that aborts for good. 0 is always in use (it stands for "none" in a frame's fields).
Numbers(w, st, e) ==
    {0, e} \cup {w[x].ver : x \in Vars}
           \cup UNION { UNION { {st[t][i].rv, st[t][i].wv, st[t][i].seen}
                                \cup {st[t][i].rs[x].ver : x \in DOMAIN st[t][i].rs}
                              : i \in 1..Len(st[t]) } : t \in Threads }

Ranked(w, st, e) ==
    LET used == Numbers(w, st, e)
        R == [n \in used |-> Cardinality({m \in used : m < n})]
    IN [ word  |-> [x \in Vars |-> [w[x] EXCEPT !.ver = R[@]]],
         clock |-> R[e],
         stack |-> [t \in Threads |-> [i \in 1..Len(st[t]) |->
                      [st[t][i] EXCEPT !.rv = R[@], !.wv = R[@], !.seen = R[@],
                                       !.rs = [x \in DOMAIN @ |-> [@[x] EXCEPT !.ver = R[@]]]]]] ]

====
