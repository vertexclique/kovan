--------------------------- MODULE MC_HopscotchMap ---------------------------
(***************************************************************************)
(* The configurations' programs for HopscotchMap.tla. With a neighborhood  *)
(* of two slots and two buckets, key k's home is k % 2: keys 0 and 2 share *)
(* home 0 (slots 0 and 1), keys 1 and 3 home 1 (slots 1 and 2). With key 0 *)
(* in slot 0 and key 1 in slot 1, an insert of key 2 finds home 0's        *)
(* neighborhood full and moves key 1 from slot 1 to slot 2, the first free *)
(* slot, which is in key 1's neighborhood.                                 *)
(***************************************************************************)
EXTENDS HopscotchMap

Ins(k, v) == [op |-> "ins", k |-> k, v |-> v]
Iia(k, v) == [op |-> "iia", k |-> k, v |-> v]
Goi(k, v) == [op |-> "goi", k |-> k, v |-> v]
Rem(k) == [op |-> "rem", k |-> k, v |-> 0]
Frm(k) == [op |-> "frm", k |-> k, v |-> 0]
Get(k) == [op |-> "get", k |-> k, v |-> 0]
Iter == [op |-> "iter", k |-> 0, v |-> 0]
\* A compute's closure, as the map from the value it sees (None = 0) to the one it answers.
NoF == [x \in 0..3 |-> 0]
\* Absent: insert 1; present: remove.
Flip == [x \in 0..3 |-> IF x = 0 THEN 1 ELSE 0]
\* Absent: insert 1; present: the next value (3 wraps to 1).
Next1 == [x \in 0..3 |-> IF x = 3 THEN 1 ELSE x + 1]
\* The conditional writes: remove_if and replace_if take the values their predicate accepts,
\* compute its closure.
Rif(k, acc) == [op |-> "rif", k |-> k, v |-> 0, acc |-> acc, fx |-> NoF]
Rpi(k, v, acc) == [op |-> "rpi", k |-> k, v |-> v, acc |-> acc, fx |-> NoF]
Cmp(k, fx) == [op |-> "cmp", k |-> k, v |-> 0, acc |-> {}, fx |-> fx]
\* A compute whose closure panics.
Cmpx(k) == [op |-> "cmpx", k |-> k, v |-> 0, acc |-> {}, fx |-> NoF]

Grow == <<[kind |-> "resize", cap |-> 4]>>
Shrink == <<[kind |-> "resize", cap |-> 2]>>
Clear == <<[kind |-> "clear", cap |-> 0]>>
NoRz == <<>>

\* Key 0 in slot 0, key 1 in slot 1, slots 2 and 3 free (two buckets).
S_disp == <<<<0, 1>>, <<1, 1>>, <<>>, <<>>>>
\* Key 0 in slot 0 alone.
S_one == <<<<0, 1>>, <<>>, <<>>, <<>>>>
\* Keys 0 and 1 in four buckets, for a shrink back to two.
S_four == <<<<0, 1>>, <<1, 1>>, <<>>, <<>>, <<>>, <<>>>>

\* Four buckets and a neighborhood of three: key 0 in slot 0, key 2 in slot 2 (each in its home),
\* slots 1 and 3 to 6 free. A compute of key 1 (home 1) reserves slot 1; an insert of key 4
\* (home 0) then finds its neighborhood full, and slot 3 the first free one past it.
S_wide == <<<<0, 1>>, <<>>, <<2, 1>>, <<>>, <<>>, <<>>, <<>>>>
\* A compute of an absent key of home 1 and an insert of a key of home 0.
P_beside_compute == [w \in {1, 2} |-> IF w = 1 THEN <<Cmp(1, Flip)>> ELSE <<Ins(4, 1)>>]
\* Two buckets, both slots of each neighborhood taken (keys 0, 1 and 3): an insert of key 2
\* finds no room and asks for four buckets.
S_full == <<<<0, 1>>, <<1, 1>>, <<3, 1>>, <<>>>>
P_no_room == [w \in {1} |-> <<Ins(2, 1)>>]
\* Two grows, to four buckets and to eight.
GrowTwice == <<[kind |-> "resize", cap |-> 4], [kind |-> "resize", cap |-> 8]>>

\* A move (the insert of key 2 moves key 1) racing lookups of both keys.
P_disp_get == [w \in {1, 2} |-> IF w = 1 THEN <<Ins(2, 1)>> ELSE <<Get(1), Get(2)>>]
\* A move racing a remove of the moved key.
P_disp_rem == [w \in {1, 2} |-> IF w = 1 THEN <<Ins(2, 1)>> ELSE <<Rem(1)>>]
\* Two claims of the key whose insert moves another, and a claim of the moved key.
P_disp_claim == [w \in {1, 2, 3} |-> CASE w = 1 -> <<Iia(2, 1)>>
                                      [] w = 2 -> <<Goi(2, 2)>>
                                      [] w = 3 -> <<Iia(1, 2)>>]
\* A move racing a walk.
P_disp_iter == [w \in {1, 2} |-> IF w = 1 THEN <<Ins(2, 1)>> ELSE <<Iter>>]
\* A remove racing an insert into the same home (key 2's home is key 0's).
P_same_home == [w \in {1, 2} |-> IF w = 1 THEN <<Rem(0)>> ELSE <<Ins(2, 1), Get(2)>>]
\* A remove of a key and a force_remove racing an insert of it.
P_rem_ins == [w \in {1, 2} |-> IF w = 1 THEN <<Frm(0)>> ELSE <<Ins(0, 2), Iia(0, 1)>>]
\* A claim and a replace racing a grow.
P_claim_grow == [w \in {1, 2} |-> IF w = 1 THEN <<Iia(3, 1)>> ELSE <<Ins(0, 2)>>]
\* A remove and a re-claim racing a grow.
P_rem_grow == [w \in {1, 2} |-> IF w = 1 THEN <<Rem(0)>> ELSE <<Goi(0, 2), Get(1)>>]
\* A walk racing an insert and a grow (or a shrink).
P_iter_grow == [w \in {1, 2} |-> IF w = 1 THEN <<Iter>> ELSE <<Ins(3, 1)>>]
\* Writes and a lookup racing a clear.
P_clear == [w \in {1, 2} |-> IF w = 1 THEN <<Ins(3, 1)>> ELSE <<Iia(2, 1), Get(0)>>]
\* A claim racing a grow alone.
P_claim == [w \in {1} |-> <<Iia(3, 1)>>]
\* A move, a remove and a re-claim of the moved key, a lookup and a walk, and a grow.
P_big_disp == [w \in {1, 2, 3} |-> CASE w = 1 -> <<Ins(2, 1)>>
                                    [] w = 2 -> <<Rem(1), Iia(1, 2)>>
                                    [] w = 3 -> <<Get(1), Iter>>]
\* Two claims of the key whose insert moves another, a force_remove of a third, and a grow.
P_big_claims == [w \in {1, 2, 3} |-> CASE w = 1 -> <<Iia(2, 1)>>
                                      [] w = 2 -> <<Goi(2, 2)>>
                                      [] w = 3 -> <<Frm(0), Get(2)>>]
\* A remove and a re-claim of one key racing a lookup of it (a stale word names the slot).
P_stale == [w \in {1, 2} |-> IF w = 1 THEN <<Rem(1), Iia(1, 2)>> ELSE <<Get(1)>>]
\* A remove and a re-claim of one key racing a walk.
P_stale_iter == [w \in {1, 2} |-> IF w = 1 THEN <<Rem(1), Iia(1, 2)>> ELSE <<Iter>>]
\* A claim of a present key racing a remove of it: the claim's scan under its home guard reads
\* the key's entry without protecting it.
P_held_scan == [w \in {1, 2} |-> IF w = 1 THEN <<Rem(0)>> ELSE <<Iia(0, 2)>>]
\* A remove_if of a present key racing a remove of it: the remove_if's scan under its home guard
\* reads the key's entry without protecting it, and its predicate reads the entry later.
P_held_scan_cond == [w \in {1, 2} |-> IF w = 1 THEN <<Rem(0)>> ELSE <<Rif(0, {1})>>]

\* A remove_if racing a replace and a second remove_if of the same key.
P_cond_rem == [w \in {1, 2} |-> IF w = 1 THEN <<Rif(0, {1})>> ELSE <<Ins(0, 2), Rif(0, {2})>>]
\* A replace_if and a lookup racing a remove and a claim of the key.
P_cond_rpi == [w \in {1, 2} |-> IF w = 1 THEN <<Rpi(0, 3, {1}), Get(0)>> ELSE <<Rem(0), Iia(0, 1)>>]
\* Computes of one key, present then absent, racing a claim and a remove of it.
P_cond_cmp == [w \in {1, 2} |-> IF w = 1 THEN <<Cmp(0, Flip), Cmp(0, Next1)>>
                                          ELSE <<Iia(0, 2), Rem(0)>>]
\* A compute of key 2, whose home's neighborhood is full: it reserves the slot a move of key 1
\* frees, racing a lookup and a compute of key 1.
P_cond_disp == [w \in {1, 2} |-> IF w = 1 THEN <<Cmp(2, Flip)>> ELSE <<Get(1), Cmp(1, Next1)>>]
\* The same compute racing a lookup of its key, which meets the reserved slot.
P_cond_meet == [w \in {1, 2} |-> IF w = 1 THEN <<Cmp(2, Flip)>> ELSE <<Get(2)>>]
\* A compute whose closure panics after its reservation moved key 1, racing a lookup and a walk.
P_cond_unwind == [w \in {1, 2} |-> IF w = 1 THEN <<Cmpx(2)>> ELSE <<Get(1), Iter>>]
\* A compute of an absent key and a replace_if racing a grow.
P_cond_grow == [w \in {1, 2} |-> IF w = 1 THEN <<Cmp(3, Flip)>> ELSE <<Rpi(0, 2, {1})>>]
\* A compute, a remove_if and a lookup racing a clear.
P_cond_clear == [w \in {1, 2} |-> IF w = 1 THEN <<Cmp(2, Flip)>> ELSE <<Rif(0, {1}), Get(2)>>]
\* A compute that inserts and a remove_if of its key racing a walk.
P_cond_iter == [w \in {1, 2} |-> IF w = 1 THEN <<Cmp(2, Flip), Rif(2, {1})>> ELSE <<Iter>>]
\* Three writers: a compute of the key a displacement is for, a remove_if of the key it moves and
\* a claim, a replace_if and a lookup, and a grow.
P_cond_big == [w \in {1, 2, 3} |-> CASE w = 1 -> <<Cmp(2, Next1)>>
                                    [] w = 2 -> <<Rif(1, {1}), Iia(2, 3)>>
                                    [] w = 3 -> <<Rpi(2, 1, {1, 2}), Get(1)>>]

\* ---------------------------------------------------------------- the shrink threshold
\* Sixteen buckets (home k % 16), neighborhoods of two slots, eighteen slots with the padding:
\* keys 0 and 16 in slots 0 and 1 (both of home 0), key 5 in slot 5, key 8 in slot 8. A table
\* of sixteen is underfull below four entries (4 * 3 < 16) and may shrink (MinCap is 8). In a
\* table of eight, keys 0, 16 and 8 all have home 0, and its two-slot neighborhood holds two of
\* them: while all three are present, a shrink cannot fit, and it fails at three entries.
S_sparse == [i \in 1..18 |-> CASE i = 1 -> <<0, 1>>
                               [] i = 2 -> <<16, 1>>
                               [] i = 6 -> <<5, 1>>
                               [] i = 9 -> <<8, 1>>
                               [] OTHER -> <<>>]

\* A remove whose shrink fails at three entries (threshold 1), an insert and a remove at the same
\* population (no shrink asked), then removes down to an empty map, whose shrink is asked for
\* and fits.
P_shrink_fail == [w \in {1} |-> <<Rem(5), Ins(5, 1), Rem(5), Rem(8), Rem(16), Rem(0)>>]
\* The same failed shrink and churn racing an insert of another key and a lookup.
P_shrink_race == [w \in {1, 2} |-> IF w = 1 THEN <<Rem(5), Ins(5, 1), Rem(5)>>
                                            ELSE <<Ins(1, 1), Get(8)>>]
\* A remove_if whose shrink fails, then a compute that inserts the key and one that removes it
\* (no shrink asked), racing a lookup.
P_shrink_cond == [w \in {1, 2} |-> IF w = 1 THEN <<Rif(5, {1}), Cmp(5, Flip), Cmp(5, Flip)>>
                                            ELSE <<Get(16)>>]
\* A remove whose shrink fails, then (after the resizer's clear, at any point) two inserts and a
\* remove that leaves one entry: underfull, so after the clear it asks for a shrink, which fits.
P_shrink_clear == [w \in {1} |-> <<Rem(5), Ins(1, 1), Ins(2, 1), Rem(1)>>]
\* A remove that asks for a shrink racing an insert of another key.
P_shrink_insert == [w \in {1, 2} |-> IF w = 1 THEN <<Rem(5)>> ELSE <<Ins(1, 1)>>]
\* A remove whose shrink fails at three entries, then key 5 inserted and removed three more
\* times: each of those removes leaves three entries again (no shrink asked, with the threshold).
P_shrink_churn == [w \in {1} |-> <<Rem(5), Ins(5, 1), Rem(5), Ins(5, 1), Rem(5), Ins(5, 1),
                                    Rem(5)>>]
\* Two removers: worker 1 removes key 5 (three entries left: it asks), worker 2 inserts key 1
\* and removes it (three entries left again: it asks too when worker 1's shrink has not failed
\* yet), and worker 1 then inserts and removes key 5 again. Both shrinks can fail at the same
\* count, the second on an ask made before the first failed.
P_shrink_two == [w \in {1, 2} |-> IF w = 1 THEN <<Rem(5), Ins(5, 1), Rem(5)>>
                                           ELSE <<Ins(1, 1), Rem(1)>>]

\* Only the reader (worker 2) is scheduled fairly: a writer may stop anywhere, holding a home
\* guard or in the middle of a move, and the reader must still end (lookups and walks take no
\* guard and wait for nobody).
ReaderSpec == Spec /\ WF_vars(Worker(2))
ReaderEnds == <>(ts[2].pc = "done")
=============================================================================
