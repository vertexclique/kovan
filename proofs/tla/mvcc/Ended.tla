------------------------------- MODULE Ended -------------------------------
(***************************************************************************)
(* The end of a transaction that cannot take its entry out of the active   *)
(* registry, and the walks that pass over such an entry and take it out:   *)
(* `Ending` of kovan-mvcc/src/percolator.rs, and of percolator/registry.rs *)
(* `ActiveTxnRegistry::{mark_ended, live, sweep, least, least_of}`.        *)
(*                                                                         *)
(* A transaction's entry is taken out by a call of the map, which pins,    *)
(* and a thread that gets no kovan thread ID panics there. The unwinding   *)
(* stores `ENDED`, above every timestamp, into the transaction's own word  *)
(* (EN1) and then sets the registry's flag (EN2): neither pins. A walk     *)
(* that finds the flag clears it (SW0), collects the marked entries (SW1)  *)
(* and removes each while it is marked (SW2). The walk for the least start *)
(* (WK) reads a marked entry as `ENDED`; an answer of `ENDED` is taken     *)
(* again without the marked entries.                                       *)
(*                                                                         *)
(* A transaction's id is its `start_ts`. `inmap[t]` is its entry in the    *)
(* map and `begun[t]` the word the entry points to. Each step is one call  *)
(* of the map or one load or store of a word; a walk reads an entry at a   *)
(* time, in any order.                                                     *)
(*                                                                         *)
(* Mvcc.tla has the registration of `begin`, the end that removes the      *)
(* entry (its UR and DR1) and the watermark beside readers. This module    *)
(* has the end that cannot remove it.                                      *)
(*                                                                         *)
(* `Mutation` puts back one wrong rule; see README.md.                     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Txns,       \* the transactions: each one's id is its start_ts
          NoId,       \* those that end on a thread with no thread ID
          Walkers,    \* the threads that ask for the least start
          Late,       \* the walker that begins when every other thread is done
          Hand,       \* {} or the embedder's thread, which registers an id again by hand
          HandTs,     \* the timestamp it registers at
          Mutation

None == 0
Ended == 99
ASSUME /\ NoId \subseteq Txns /\ Late \in Walkers
       /\ \A t \in Txns : None < t /\ t < Ended
       /\ None < HandTs /\ HandTs < Ended /\ HandTs \notin Txns

\* The lesser of two answers of a walk.
Least(a, b) == IF a = None \/ b < a THEN b ELSE a

(* --algorithm Ended {
variables inmap = [t \in Txns |-> TRUE],   \* the registry's entries
          begun = [t \in Txns |-> t],      \* each entry's word
          flag = FALSE,                    \* `ended`: a marked entry may be in the map
          found = [w \in Walkers |-> {}],  \* the marked entries each sweep collected
          open = [t \in Txns |-> TRUE],    \* ghost: the transaction has not begun to end
          byhand = {},                     \* ghost: registered by hand, not yet unregistered
          exact = FALSE,                   \* ghost: a walk was taken again
          late = FALSE;                    \* ghost: an entry was marked behind a sweep's walk

fair process (txn \in Txns)
{
E0: open[self] := FALSE;
    if (self \notin NoId) {
UR:   \* `unregister`: the map's remove.
      inmap[self] := FALSE;
    } else if (Mutation = "ended_stays") {
      skip;  \* The wrong rule: the unwinding leaves the entry as it is (0.2.6).
    } else if (Mutation = "flag_before_mark") {
ENa:  flag := TRUE;
ENb:  begun[self] := Ended;
    } else {
EN1:  begun[self] := Ended;
EN2:  flag := TRUE;
    }
}

fair process (walker \in Walkers)
variables pass = 1, todo = {}, least = None, answer = None, done = FALSE,
          sawOpen = {}, sawGone = {};
{
W0: await self # Late \/ \A p \in (Txns \cup Walkers \cup Hand) \ {Late} : pc[p] = "Done";
    sawOpen := {t \in Txns : open[t]};
    sawGone := {t \in Txns : pc[t] = "Done"};
LV: \* `live`: a sweep if one is due.
    if (flag) {
SW0:  if (Mutation # "sweep_clears_last") { flag := FALSE; };
      todo := Txns; found[self] := {};
SW1:  while (todo # {}) {
        with (t \in todo) {
          if (inmap[t] /\ begun[t] = Ended) { found[self] := found[self] \cup {t}; };
          todo := todo \ {t};
        }
      };
SW2:  while (found[self] # {}) {
        with (t \in found[self]) {
          \* `remove_if`: only while it is marked.
          if (inmap[t] /\ (begun[t] = Ended \/ Mutation = "sweep_removes_any")) {
            inmap[t] := FALSE;
          };
          found[self] := found[self] \ {t};
        }
      };
SW3:  if (Mutation = "sweep_clears_last") { flag := FALSE; };
    };
WK0: todo := Txns; least := None;
WK1: while (todo # {}) {
       with (t \in todo) {
         \* The second pass leaves the marked entries out.
         if (inmap[t] /\ ~(pass = 2 /\ begun[t] = Ended)) { least := Least(least, begun[t]); };
         todo := todo \ {t};
       }
     };
WK2: if (least = Ended /\ pass = 1 /\ Mutation # "ended_is_least") {
       pass := 2; exact := TRUE;
       goto LV;
     };
WK3: answer := least; done := TRUE;
     sawOpen := {t \in sawOpen : open[t]};
}

fair process (hand \in Hand)
variable id = None;
{
H0: \* `register` of the id of a transaction that is over: the store into its word if the
    \* entry is there, else an entry of its own.
    with (t \in {t \in Txns : pc[t] = "Done"}) {
      id := t;
      late := late \/ \E w \in Walkers : pc[w] \in {"SW1", "SW2"} /\ t \in found[w];
      inmap[t] := TRUE; begun[t] := HandTs; byhand := byhand \cup {t};
    };
H1: \* `unregister`
    inmap[id] := FALSE; byhand := byhand \ {id};
}
} *)
\* BEGIN TRANSLATION
VARIABLES inmap, begun, flag, found, open, byhand, exact, late, pc, pass, 
          todo, least, answer, done, sawOpen, sawGone, id

vars == << inmap, begun, flag, found, open, byhand, exact, late, pc, pass, 
           todo, least, answer, done, sawOpen, sawGone, id >>

ProcSet == (Txns) \cup (Walkers) \cup (Hand)

Init == (* Global variables *)
        /\ inmap = [t \in Txns |-> TRUE]
        /\ begun = [t \in Txns |-> t]
        /\ flag = FALSE
        /\ found = [w \in Walkers |-> {}]
        /\ open = [t \in Txns |-> TRUE]
        /\ byhand = {}
        /\ exact = FALSE
        /\ late = FALSE
        (* Process walker *)
        /\ pass = [self \in Walkers |-> 1]
        /\ todo = [self \in Walkers |-> {}]
        /\ least = [self \in Walkers |-> None]
        /\ answer = [self \in Walkers |-> None]
        /\ done = [self \in Walkers |-> FALSE]
        /\ sawOpen = [self \in Walkers |-> {}]
        /\ sawGone = [self \in Walkers |-> {}]
        (* Process hand *)
        /\ id = [self \in Hand |-> None]
        /\ pc = [self \in ProcSet |-> CASE self \in Txns -> "E0"
                                        [] self \in Walkers -> "W0"
                                        [] self \in Hand -> "H0"]

E0(self) == /\ pc[self] = "E0"
            /\ open' = [open EXCEPT ![self] = FALSE]
            /\ IF self \notin NoId
                  THEN /\ pc' = [pc EXCEPT ![self] = "UR"]
                  ELSE /\ IF Mutation = "ended_stays"
                             THEN /\ TRUE
                                  /\ pc' = [pc EXCEPT ![self] = "Done"]
                             ELSE /\ IF Mutation = "flag_before_mark"
                                        THEN /\ pc' = [pc EXCEPT ![self] = "ENa"]
                                        ELSE /\ pc' = [pc EXCEPT ![self] = "EN1"]
            /\ UNCHANGED << inmap, begun, flag, found, byhand, exact, late, 
                            pass, todo, least, answer, done, sawOpen, sawGone, 
                            id >>

UR(self) == /\ pc[self] = "UR"
            /\ inmap' = [inmap EXCEPT ![self] = FALSE]
            /\ pc' = [pc EXCEPT ![self] = "Done"]
            /\ UNCHANGED << begun, flag, found, open, byhand, exact, late, 
                            pass, todo, least, answer, done, sawOpen, sawGone, 
                            id >>

ENa(self) == /\ pc[self] = "ENa"
             /\ flag' = TRUE
             /\ pc' = [pc EXCEPT ![self] = "ENb"]
             /\ UNCHANGED << inmap, begun, found, open, byhand, exact, late, 
                             pass, todo, least, answer, done, sawOpen, sawGone, 
                             id >>

ENb(self) == /\ pc[self] = "ENb"
             /\ begun' = [begun EXCEPT ![self] = Ended]
             /\ pc' = [pc EXCEPT ![self] = "Done"]
             /\ UNCHANGED << inmap, flag, found, open, byhand, exact, late, 
                             pass, todo, least, answer, done, sawOpen, sawGone, 
                             id >>

EN1(self) == /\ pc[self] = "EN1"
             /\ begun' = [begun EXCEPT ![self] = Ended]
             /\ pc' = [pc EXCEPT ![self] = "EN2"]
             /\ UNCHANGED << inmap, flag, found, open, byhand, exact, late, 
                             pass, todo, least, answer, done, sawOpen, sawGone, 
                             id >>

EN2(self) == /\ pc[self] = "EN2"
             /\ flag' = TRUE
             /\ pc' = [pc EXCEPT ![self] = "Done"]
             /\ UNCHANGED << inmap, begun, found, open, byhand, exact, late, 
                             pass, todo, least, answer, done, sawOpen, sawGone, 
                             id >>

txn(self) == E0(self) \/ UR(self) \/ ENa(self) \/ ENb(self) \/ EN1(self)
                \/ EN2(self)

W0(self) == /\ pc[self] = "W0"
            /\ self # Late \/ \A p \in (Txns \cup Walkers \cup Hand) \ {Late} : pc[p] = "Done"
            /\ sawOpen' = [sawOpen EXCEPT ![self] = {t \in Txns : open[t]}]
            /\ sawGone' = [sawGone EXCEPT ![self] = {t \in Txns : pc[t] = "Done"}]
            /\ pc' = [pc EXCEPT ![self] = "LV"]
            /\ UNCHANGED << inmap, begun, flag, found, open, byhand, exact, 
                            late, pass, todo, least, answer, done, id >>

LV(self) == /\ pc[self] = "LV"
            /\ IF flag
                  THEN /\ pc' = [pc EXCEPT ![self] = "SW0"]
                  ELSE /\ pc' = [pc EXCEPT ![self] = "WK0"]
            /\ UNCHANGED << inmap, begun, flag, found, open, byhand, exact, 
                            late, pass, todo, least, answer, done, sawOpen, 
                            sawGone, id >>

SW0(self) == /\ pc[self] = "SW0"
             /\ IF Mutation # "sweep_clears_last"
                   THEN /\ flag' = FALSE
                   ELSE /\ TRUE
                        /\ flag' = flag
             /\ todo' = [todo EXCEPT ![self] = Txns]
             /\ found' = [found EXCEPT ![self] = {}]
             /\ pc' = [pc EXCEPT ![self] = "SW1"]
             /\ UNCHANGED << inmap, begun, open, byhand, exact, late, pass, 
                             least, answer, done, sawOpen, sawGone, id >>

SW1(self) == /\ pc[self] = "SW1"
             /\ IF todo[self] # {}
                   THEN /\ \E t \in todo[self]:
                             /\ IF inmap[t] /\ begun[t] = Ended
                                   THEN /\ found' = [found EXCEPT ![self] = found[self] \cup {t}]
                                   ELSE /\ TRUE
                                        /\ found' = found
                             /\ todo' = [todo EXCEPT ![self] = todo[self] \ {t}]
                        /\ pc' = [pc EXCEPT ![self] = "SW1"]
                   ELSE /\ pc' = [pc EXCEPT ![self] = "SW2"]
                        /\ UNCHANGED << found, todo >>
             /\ UNCHANGED << inmap, begun, flag, open, byhand, exact, late, 
                             pass, least, answer, done, sawOpen, sawGone, id >>

SW2(self) == /\ pc[self] = "SW2"
             /\ IF found[self] # {}
                   THEN /\ \E t \in found[self]:
                             /\ IF inmap[t] /\ (begun[t] = Ended \/ Mutation = "sweep_removes_any")
                                   THEN /\ inmap' = [inmap EXCEPT ![t] = FALSE]
                                   ELSE /\ TRUE
                                        /\ inmap' = inmap
                             /\ found' = [found EXCEPT ![self] = found[self] \ {t}]
                        /\ pc' = [pc EXCEPT ![self] = "SW2"]
                   ELSE /\ pc' = [pc EXCEPT ![self] = "SW3"]
                        /\ UNCHANGED << inmap, found >>
             /\ UNCHANGED << begun, flag, open, byhand, exact, late, pass, 
                             todo, least, answer, done, sawOpen, sawGone, id >>

SW3(self) == /\ pc[self] = "SW3"
             /\ IF Mutation = "sweep_clears_last"
                   THEN /\ flag' = FALSE
                   ELSE /\ TRUE
                        /\ flag' = flag
             /\ pc' = [pc EXCEPT ![self] = "WK0"]
             /\ UNCHANGED << inmap, begun, found, open, byhand, exact, late, 
                             pass, todo, least, answer, done, sawOpen, sawGone, 
                             id >>

WK0(self) == /\ pc[self] = "WK0"
             /\ todo' = [todo EXCEPT ![self] = Txns]
             /\ least' = [least EXCEPT ![self] = None]
             /\ pc' = [pc EXCEPT ![self] = "WK1"]
             /\ UNCHANGED << inmap, begun, flag, found, open, byhand, exact, 
                             late, pass, answer, done, sawOpen, sawGone, id >>

WK1(self) == /\ pc[self] = "WK1"
             /\ IF todo[self] # {}
                   THEN /\ \E t \in todo[self]:
                             /\ IF inmap[t] /\ ~(pass[self] = 2 /\ begun[t] = Ended)
                                   THEN /\ least' = [least EXCEPT ![self] = Least(least[self], begun[t])]
                                   ELSE /\ TRUE
                                        /\ least' = least
                             /\ todo' = [todo EXCEPT ![self] = todo[self] \ {t}]
                        /\ pc' = [pc EXCEPT ![self] = "WK1"]
                   ELSE /\ pc' = [pc EXCEPT ![self] = "WK2"]
                        /\ UNCHANGED << todo, least >>
             /\ UNCHANGED << inmap, begun, flag, found, open, byhand, exact, 
                             late, pass, answer, done, sawOpen, sawGone, id >>

WK2(self) == /\ pc[self] = "WK2"
             /\ IF least[self] = Ended /\ pass[self] = 1 /\ Mutation # "ended_is_least"
                   THEN /\ pass' = [pass EXCEPT ![self] = 2]
                        /\ exact' = TRUE
                        /\ pc' = [pc EXCEPT ![self] = "LV"]
                   ELSE /\ pc' = [pc EXCEPT ![self] = "WK3"]
                        /\ UNCHANGED << exact, pass >>
             /\ UNCHANGED << inmap, begun, flag, found, open, byhand, late, 
                             todo, least, answer, done, sawOpen, sawGone, id >>

WK3(self) == /\ pc[self] = "WK3"
             /\ answer' = [answer EXCEPT ![self] = least[self]]
             /\ done' = [done EXCEPT ![self] = TRUE]
             /\ sawOpen' = [sawOpen EXCEPT ![self] = {t \in sawOpen[self] : open[t]}]
             /\ pc' = [pc EXCEPT ![self] = "Done"]
             /\ UNCHANGED << inmap, begun, flag, found, open, byhand, exact, 
                             late, pass, todo, least, sawGone, id >>

walker(self) == W0(self) \/ LV(self) \/ SW0(self) \/ SW1(self) \/ SW2(self)
                   \/ SW3(self) \/ WK0(self) \/ WK1(self) \/ WK2(self)
                   \/ WK3(self)

H0(self) == /\ pc[self] = "H0"
            /\ \E t \in {t \in Txns : pc[t] = "Done"}:
                 /\ id' = [id EXCEPT ![self] = t]
                 /\ late' = (late \/ \E w \in Walkers : pc[w] \in {"SW1", "SW2"} /\ t \in found[w])
                 /\ inmap' = [inmap EXCEPT ![t] = TRUE]
                 /\ begun' = [begun EXCEPT ![t] = HandTs]
                 /\ byhand' = (byhand \cup {t})
            /\ pc' = [pc EXCEPT ![self] = "H1"]
            /\ UNCHANGED << flag, found, open, exact, pass, todo, least, 
                            answer, done, sawOpen, sawGone >>

H1(self) == /\ pc[self] = "H1"
            /\ inmap' = [inmap EXCEPT ![id[self]] = FALSE]
            /\ byhand' = byhand \ {id[self]}
            /\ pc' = [pc EXCEPT ![self] = "Done"]
            /\ UNCHANGED << begun, flag, found, open, exact, late, pass, todo, 
                            least, answer, done, sawOpen, sawGone, id >>

hand(self) == H0(self) \/ H1(self)

(* Allow infinite stuttering to prevent deadlock on termination. *)
Terminating == /\ \A self \in ProcSet: pc[self] = "Done"
               /\ UNCHANGED vars

Next == (\E self \in Txns: txn(self))
           \/ (\E self \in Walkers: walker(self))
           \/ (\E self \in Hand: hand(self))
           \/ Terminating

Spec == /\ Init /\ [][Next]_vars
        /\ \A self \in Txns : WF_vars(txn(self))
        /\ \A self \in Walkers : WF_vars(walker(self))
        /\ \A self \in Hand : WF_vars(hand(self))

Termination == <>(\A self \in ProcSet: pc[self] = "Done")

\* END TRANSLATION

\* No watermark passes a transaction that was open from the walk's first step to its last.
WatermarkSound ==
    \A w \in Walkers : done[w] => \A t \in sawOpen[w] : answer[w] # None /\ answer[w] <= t
\* No walk answers the start of a transaction that was over before the walk began.
PassesTheEnded == \A w \in Walkers : done[w] => answer[w] \notin sawGone[w]
\* A walk answers a start, or none: never the mark.
AnswerIsAStart == \A w \in Walkers : answer[w] # Ended
\* Once every thread is done and one more walk has run, no marked entry is in the map.
Swept == pc[Late] = "Done" => \A t \in Txns : ~(inmap[t] /\ begun[t] = Ended)
\* An entry registered by hand stays until it is unregistered by hand.
HandStays == \A t \in byhand : inmap[t] /\ begun[t] = HandTs
\* Witness: a walk finds only marked entries and is taken again.
NoExactW == ~exact
\* Witness: an entry a sweep collected is registered again by hand before the sweep removes it.
NoLateHandW == ~late
=============================================================================
