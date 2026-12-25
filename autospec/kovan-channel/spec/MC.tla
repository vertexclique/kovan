---- MODULE MC ----
(***************************************************************************)
(* Model checking of base.tla. A configuration names a case of MC_cases:    *)
(* the channels, and per party the operations it does, one after the other.  *)
(* Which party moves next, whether a deadline has passed, and whether a       *)
(* pending future is polled again or dropped, is left free.                  *)
(***************************************************************************)
EXTENDS MC_cases

VARIABLES
    ip,     \* per party, the index of its next operation
    xp      \* per party, the extra polls its operation has had

mcVars == <<vars, ip, xp>>

MCInit ==
    /\ Init
    /\ ip = [t \in Threads |-> 1]
    /\ xp = [t \in Threads |-> 0]

Over(t) == ip[t] > Len(Prog[t])
Cur(t)  == Prog[t][ip[t] - 1]
Opt(o, f) == IF f \in DOMAIN o THEN o[f] ELSE 0

\* The value a party sends with its i-th operation.
Filled(t, i) ==
    LET o == Prog[t][i] IN IF o.op \in Sends THEN o @@ [v |-> Radix * t + i] ELSE o

Start(t) ==
    /\ ~Over(t)
    /\ OpStart(t, Filled(t, ip[t]))
    /\ ip' = [ip EXCEPT ![t] = @ + 1]
    /\ xp' = [xp EXCEPT ![t] = 0]

\* A pending future: polled again once its waker was woken; or before that, with the same
\* waker (`again` times at most) or with another (`extra` times at most); or dropped, where
\* the case allows it.
Resume(t) ==
    \/ wok[t] /\ OpPoll(t, wkr[t]) /\ UNCHANGED <<ip, xp>>
    \/ /\ pc[t] = "pending"
       /\ \/ xp[t] < Opt(Cur(t), "again") /\ OpPoll(t, wkr[t])
          \/ xp[t] < Opt(Cur(t), "extra") /\ OpPoll(t, wkr[t] + 1)
       /\ xp' = [xp EXCEPT ![t] = @ + 1]
       /\ UNCHANGED ip
    \/ /\ pc[t] = "pending" /\ Opt(Cur(t), "drop") = 1
       /\ OpDrop(t)
       /\ UNCHANGED <<ip, xp>>

Step(t) ==
    \/ Internal(t) /\ UNCHANGED <<ip, xp>>
    \/ OpReturn(t) /\ UNCHANGED <<ip, xp>>
    \/ Start(t)
    \/ Resume(t)

\* The loads of the two flags. A flag that is set stays set, and one that no program of the
\* case sets never is.
LoadsGone == {"us_gone", "bs_gone", "bs_again2", "ws_gone", "ws_again2", "sa_gone", "pt_gone"}
LoadsDisc == {"rv_disc", "rv_disc2", "rv_disc3", "ra_disc", "sl_disc", "sl_reg", "sl_disc2"}
Drops(op, c) == \E t \in Threads : \E i \in DOMAIN Prog[t] : Prog[t][i].op = op /\ Prog[t][i].c = c
FlagStays(t) ==
    \/ pc[t] \in LoadsGone /\ (gone[loc[t].c] \/ ~Drops("drop_rx", loc[t].c))
    \/ pc[t] \in LoadsDisc /\ (disc[loc[t].c] \/ ~Drops("drop_tx", loc[t].c))

\* A step with one outcome whatever the others do before it: an exchange that has lost already
\* (the head, the tail and the count of values taken only move on, a link is written once, and
\* an entry has a ticket of its own: what the exchange compares with does not come back); a
\* load of a link that is there, of a count of values taken that is past the ticket, of a
\* signal that waits no more, of a slot without an entry of this party (nobody else puts one
\* there); a load of the tail once it has left the head this party loaded (it is never behind
\* the head: TailAhead), of which no more than that is used; and a step on a signal of this
\* party that no slot and no other party refers to. A planted defect may break what this rests
\* on, so with one no step counts as settled.
Private(t) ==
    /\ \A l \in Lists : loc[t].sg \notin SlotRefs(l)
    /\ \A u \in Threads \ {t} : loc[t].sg \notin LocRefs(u)
Settled(t) ==
    LET r  == loc[t]
        at == pc[t]
        Holds(i, e) == slot[r.l][i] = e
        Mine(i) == slot[r.l][i] /= NULL /\ slot[r.l][i].sg = r.sg
    IN /\ Seeded = {}
       /\ CASE at \in {"tr_tail", "ie_tail"} -> tail[r.c] /= r.h
            [] at \in {"tr_next", "ie_next"} -> nxt[r.c][r.h] /= NULL
            [] at = "tr_take" -> head[r.c] /= r.h
            [] at \in {"qs_next", "qs_link"} -> nxt[r.c][r.tl] /= NULL
            [] at \in {"qs_swing", "qs_help", "tr_help"} -> tail[r.c] /= r.tl
            [] at \in {"ws_taken", "ws_again", "pt_taken"} -> taken[r.c] > r.tkt
            [] at = "rg_state" -> State(r.cur.sg) /= "W"
            [] at = "rg_take" -> r.cur /= NULL /\ ~Holds(r.i, r.cur)
            [] at = "no_take" -> ~Holds(r.old.i, r.old.e)
            [] at = "no_try" -> State(r.ws) /= "W"
            [] at = "ab_load" -> ~Mine(r.at)
            [] at = "ab_take" -> ~Holds(r.at, r.cur)
            [] at = "un_slot" -> ~Mine(r.i)
            [] at = "un_take" -> ~Holds(r.i, r.cur)
            [] at \in {"po_begin", "ar_check"} -> State(r.sg) = "N"
            [] at = "wt_state" -> State(r.sg) /= "W"
            [] at \in {"ab_cancel", "sl_cancel"} -> State(r.sg) /= "W" \/ Private(t)
            [] at \in {"aw_take", "aw_back", "aw_deliver"} -> Private(t)
            [] OTHER -> FALSE

\* A step of one party that no other can tell from its absence (base.tla, LocalLabels; the
\* load of a flag that no longer changes; a settled step; the clock of a deadline, which may
\* have passed at any time; the start and the return of an operation) is taken before anything
\* else happens. It commutes with every step of the others, so no behaviour the invariants can
\* tell apart is lost, and the interleavings that differ only in where such a step falls are
\* looked at once.
Alone(t) ==
    \/ IsLocal(t) \/ FlagStays(t) \/ pc[t] \in {"wt_clock", "op_end"} \/ (pc[t] = "idle" /\ ~Over(t))
    \/ Settled(t)

MCNext ==
    IF \E t \in Threads : Alone(t)
    THEN Step(CHOOSE t \in Threads : Alone(t))
    ELSE \E t \in Threads : Step(t)

MCSpec == MCInit /\ [][MCNext]_mcVars

\* Every step where it falls: to compare the reduction with (reduction.sh), and, with each
\* party going on as long as it can (weak fairness), for the temporal property.
FullSpec == MCInit /\ [][\E t \in Threads : Step(t)]_mcVars
LiveSpec == FullSpec /\ \A t \in Threads : WF_mcVars(Step(t))

\* ---------------------------------------------------------------------------
\* At rest: every party is through with its operations or waits for good (an optional poll
\* or drop may still come, and need not).
\* ---------------------------------------------------------------------------

AtRest == \A t \in Threads : Waiting(t) \/ (pc[t] = "idle" /\ Over(t))

\* No lost wakeup, as a safety property: at rest no party waits for what is already there.
NoLostWakeup == AtRest => \A t \in Threads : Waiting(t) => ~ConditionHolds(t)

\* At rest a channel without a receiver holds no value but those linked by a send that
\* passed its look at the flag before the last receiver went.
NothingKept == AtRest => \A c \in Chans : gone[c] => InQueue(c) \subseteq lateV

\* Every operation of every party ends (for a case whose operations all can).
Done    == \A t \in Threads : pc[t] = "idle" /\ Over(t)
AllDone == <>Done

\* Premise checks: these are violated when what they deny is reached.
NeverDone == ~Done

\* ---------------------------------------------------------------------------
\* Which states are the same: a signal nothing refers to, a node behind the head that nobody
\* holds, the size of a ticket (only the order of tickets is read), and which node a tail is
\* that was loaded and is not the head loaded, make no difference to what can follow or to an
\* invariant. Nor does the number of a signal: the view has, for each, whose it is and where it
\* is referred to. Nor do the names of parties that have the same program (their handles are
\* only counted): of the states that differ in those names alone, one stands for all. The name
\* of a party is in the values it sends and in its signals.
\* ---------------------------------------------------------------------------

LOCAL INSTANCE TLCExt

\* The renamings, each as <<the new name of a party, the party with a new name>>.
Twins == {x \in Threads \X Threads : x[1] < x[2] /\ Prog[x[1]] = Prog[x[2]]}
Renamings ==
    {<<p, [t \in Threads |-> CHOOSE u \in Threads : p[u] = t]>> :
        p \in {f \in Permutations(Threads) : \A t \in Threads : Prog[f[t]] = Prog[t]}}
\* Those that put the twins in the order of a number made of what has no name in it: the
\* same ones, but for the names, in every state that differs in names alone; mostly one.
Ordering ==
    LET key == [t \in Threads |-> TLCFP(<<pc[t], stack[t], tok[t], wok[t], loc[t].i, loc[t].seen>>)]
    IN {r \in Renamings : \A x \in Twins : key[r[2][x[1]]] <= key[r[2][x[2]]]}

TailView(t) ==
    IF pc[t] \in {"tr_next", "ie_next", "tr_take"} /\ loc[t].tl /= loc[t].h THEN NULL ELSE loc[t].tl
NodesHeld(c) ==
    (UNION {{loc[t].h, TailView(t), loc[t].n} : t \in {u \in Threads : loc[u].c = c}}) \ {NULL}

Registering(t) ==
    pc[t] \in {"rg_slot", "rg_state", "rg_take", "rg_chunk", "rg_link", "rg_uncount", "rg_late"}
UsedTickets(l) ==
    {slot[l][i].tk : i \in Entries(l)}
      \cup {loc[t].tk : t \in {u \in Threads : loc[u].l = l /\ Registering(u)}}
      \cup {loc[t].cur.tk : t \in {u \in Threads : loc[u].l = l /\ loc[u].cur /= NULL}}
      \cup {loc[t].old.e.tk : t \in {u \in Threads : loc[u].l = l /\ loc[u].old /= NULL}}

\* The signals the locals of a party refer to, by place.
Held(t) == << loc[t].sg, loc[t].ws, IF loc[t].cur = NULL THEN NULL ELSE loc[t].cur.sg,
              IF loc[t].old = NULL THEN NULL ELSE loc[t].old.e.sg >>

View ==
    LET queue == [c \in Chans |-> From(c, head[c])]
        ahead == [c \in Chans |-> {queue[c][i] : i \in DOMAIN queue[c]}]
        used  == [l \in Lists |-> UsedTickets(l)]
        held  == [t \in Threads |-> Held(t)]
        spots == UNION {{l} \X Entries(l) : l \in Lists}
        As(r) ==
            LET Party(f)  == [t \in Threads |-> f[r[2][t]]]
                Value(v)  == IF v = NULL \/ v = 0 THEN v ELSE Radix * r[1][v \div Radix] + (v % Radix)
                Signal(s) ==
                    << r[1][s[1]], sig[s], {x \in spots : slot[x[1]][x[2]].sg = s},
                       {<<r[1][x[1]], x[2]>> :
                           x \in {y \in Threads \X (1..4) : held[y[1]][y[2]] = s}} >>
                Rank(l, k)  == Cardinality({j \in used[l] : j < k})
                Entry(l, e) == IF e = NULL THEN NULL ELSE Rank(l, e.tk)
                Local(t) ==
                    LET l == loc[t].l IN
                    [loc[t] EXCEPT
                        !.v = Value(@), !.msg = Value(@), !.got = {Value(v) : v \in @},
                        !.h = Value(@), !.tl = Value(TailView(t)), !.n = Value(@),
                        !.sg = NULL, !.ws = NULL,
                        !.tk = IF Registering(t) THEN Rank(l, @) ELSE 0,
                        !.cur = Entry(l, @),
                        !.old = IF @ = NULL THEN NULL ELSE <<@.i, Entry(l, @.e)>>]
            IN << [c \in Chans |->
                     << [i \in DOMAIN queue[c] |-> Value(queue[c][i])], Value(tail[c]),
                        {<<Value(n), Value(nxt[c][n])>> :
                            n \in (NodesHeld(c) \cap DOMAIN nxt[c]) \ ahead[c]} >>],
                  \* the nodes retired too early: RetiredOnce wants none
                  {<<x[1], Value(x[2])>> : x \in {y \in ret : y[2] \in ahead[y[1]]}},
                  roomV, handV, count,
                  [l \in Lists |-> [i \in DOMAIN slot[l] |-> Entry(l, slot[l][i])]],
                  {Signal(s) : s \in SigRefs},
                  Party(tok), Party(wok), Party(wkr),
                  {<<Value(v), vst[v]>> : v \in DOMAIN vst}, {Value(v) : v \in lateV}, err,
                  Party(pc), Party(stack), Party([t \in Threads |-> Local(t)]),
                  Party(ip), Party(xp) >>
    IN CHOOSE v \in {As(r) : r \in Ordering} : TRUE

\* For reduction.sh: the fingerprint of each state in which no such step is to be taken first.
ShowQuiet == (\E t \in Threads : Alone(t)) \/ PrintT(<<"QUIET", TLCFP(View)>>)

====
