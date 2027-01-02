---- MODULE MC ----
(***************************************************************************)
(* Model checking of base.tla: the programs the threads run. The bounds     *)
(* are constants of stm_state.tla; every step inside an attempt is left     *)
(* free. brief-coverage.md says which configuration checks what.            *)
(***************************************************************************)
EXTENDS base

CONSTANT First      \* the thread with the first of two roles, where a configuration has roles

\* A closure that may do anything: load any variables, store any variables. (Not nothing: a
\* transaction that does nothing is in no dependency.)
Whatever    == [r : SUBSET Vars, w : SUBSET Vars] \ {[r |-> {}, w |-> {}]}
\* A closure that loads the variables of r and then stores to those of w.
Does(r, w)  == {[r |-> r, w |-> w]}
Same(s)     == [t \in Threads |-> s]
Roles(a, b) == [t \in Threads |-> IF t = First THEN a ELSE b]

\* The threads numbered 1 to 3, whatever they are called.
Place3(t) == (CHOOSE f \in [Threads -> 1..3] : \A a, b \in Threads : a /= b => f[a] /= f[b])[t]

Any1  == Same(<<Whatever>>)
Any3  == Same(<<Whatever, Whatever, Whatever>>)

\* A closure that turns out to be one of five.
Five  == Does({}, {1, 2}) \cup Does({1, 2}, {}) \cup Does({1, 2}, {1}) \cup Does({1, 2}, {2}) \cup Does({1}, {1})
Five1 == Same(<<Five>>)
\* The same with three variables: write sets that overlap pairwise.
Pairs  == (UNION {Does(p, p) : p \in {{1, 2}, {2, 3}, {1, 3}}}) \cup Does({}, Vars) \cup Does(Vars, {})
Pairs1 == Same(<<Pairs>>)

\* Everybody adds to variable 1, or moves something between variables 1 and 2.
Update1    == Same(<<Does({1}, {1})>>)
Transfer   == Same(<<Does({1, 2}, {1, 2})>>)
StoreBoth  == Same(<<Does({}, {1, 2})>>)
\* A commit of variables 1 and 2 against a transaction that reads both.
StoreRead  == Roles(<<Does({}, {1, 2})>>, <<Does({1, 2}, {})>>)
StoreRead2 == Roles(<<Does({}, {1, 2}), Does({}, {1, 2})>>, <<Does({1, 2}, {})>>)
StarvedReader == Roles(<<Does({1, 2}, {})>>, <<Does({}, {1, 2})>>)
\* One commit takes two locks, the other only the second of them.
StoreTwoOrOne == Roles(<<Does({}, {1, 2})>>, <<Does({}, {2})>>)
\* Two updates of variable 1 against one that only stores it.
UpdateStore == Roles(<<Does({1}, {1}), Does({1}, {1})>>, <<Does({}, {1})>>)
\* Each reads both variables and stores one: the write skew.
Skew       == Roles(<<Does({1, 2}, {1})>>, <<Does({1, 2}, {2})>>)
\* Each reads what the other stores and nothing it stores itself.
Cross      == Roles(<<Does({2}, {1})>>, <<Does({1}, {2})>>)
\* Three write sets that overlap pairwise: 1 and 2, 2 and 3, 1 and 3.
Ring == [t \in Threads |-> LET pair == {Place3(t), 1 + (Place3(t) % 3)} IN <<Does(pair, pair)>>]
\* One reads what the other stores, not the other way round.
OneSided   == Roles(<<Does({1}, {2})>>, <<Does({1}, {1})>>)
\* Two transactions of the first engine against one of the second, which first moves its own
\* clock with a variable nobody else uses.
Elsewhere  == Roles(<<Does({}, {1, 2})>>, <<Does({}, {3}), Does({1, 2}, {})>>)
\* A transaction of one variable, and then of the same variable on another engine.
OneThenOther == Roles(<<Does({1}, {1})>>, <<Does({1}, {1})>>)
\* The outer transaction of a nested one reads and stores variable 1.
Outer      == Same(<<Does({1}, {1})>>)
\* An outer transaction that stays away from variable 3.
On12       == [r : SUBSET {1, 2}, w : SUBSET {1, 2}]
OuterAny1  == Same(<<On12>>)
OuterAny2  == Same(<<On12, On12>>)

\* Inner transactions: on variable 1, on variable 2, on variable 3, on any.
In1   == Does({1}, {1})
In2   == Does({2}, {2})
In3   == [r : SUBSET {3}, w : SUBSET {3}]
InAny == Whatever

\* Attempts: the same number for every thread, or one number for the first and one for the rest.
Each(n)   == [t \in Threads |-> n]
Each1     == Each(1)
Each2     == Each(2)
Each3     == Each(3)
Each6     == Each(6)
Each9     == Each(9)
OneTwo    == Roles(1, 2)
TwoOne    == Roles(2, 1)

OneEngine  == [t \in Threads |-> CHOOSE e \in Engines : TRUE]
TwoEngines == [t \in Threads |-> IF t = First THEN 1 ELSE 2]

Symm == Permutations(Threads)

====
