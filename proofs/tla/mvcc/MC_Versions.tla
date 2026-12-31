----------------------------- MODULE MC_Versions -----------------------------
(***************************************************************************)
(* The properties checked of Versions.tla, the fair specifications, the     *)
(* witnesses, and the configurations' seeds and programs.                   *)
(***************************************************************************)
EXTENDS Versions

AllDone == \A p \in ProcSet : pc[p] = "Done"
Unfrozen(s) == SelectSeq(s, LAMBDA n : ~fD[n])

\* No thread reads a version that was retired before its guard could protect it.
NoFreedRead == "freed" \notin errs
\* No version is retired twice.
RetiredOnce == "twice" \notin errs
\* Whatever a list's head leads to is not retired.
RetiredUnreachable == \A n \in Range(SeqR) \cup Range(SeqD) : st[n] = "live"
\* The two lists hold exactly what the calls that took effect put there and did not remove: each node
\* once, the records in descending commit_ts (the first of an equal run is the record there), the
\* data in descending start_ts, one live version each. A put is missing from its list only when a
\* collection that kept a newer version ran beside it.
ListIsStore ==
    LET R == SeqR
        D == SeqD
        U == Unfrozen(D)
    IN /\ "lost" \notin errs
       /\ Cardinality(Range(R)) = Len(R) /\ Cardinality(Range(D)) = Len(D)
       /\ \A i \in 1 .. Len(R) - 1 : cts[R[i]] >= cts[R[i + 1]]
       /\ \A i \in 1 .. Len(U) - 1 : sts[U[i]] > sts[U[i + 1]]
       /\ absR = {RecOf(R[i]) : i \in {i \in DOMAIN R : i = 1 \/ cts[R[i - 1]] # cts[R[i]]}}
       /\ absD = {[st |-> sts[n], val |-> val[n]] : n \in Range(U)}
\* Every answer of get_latest_write, get_latest_commit, get_data and read_committed is one the store
\* gave at some moment of the call: what was put before it began is seen, what was removed before is
\* not. The data a collection takes off the list is removed once that collection has returned: a
\* second one that keeps a newer version can return before it.
ReadsRight == "wrong" \notin errs
\* (Contract) A read at or above every watermark used that finds a Put finds its value.
DataKept == "gone" \notin errs
\* (Contract) It is never behind a cut.
AheadOfCuts == "behind" \notin errs
\* A collection keeps a commit at or below its watermark.
CutAtCommit == "cut" \notin errs
\* A read that answers "no value" for want of a commit had a moment, since it began, at which the
\* records held no commit at or below its timestamp, the collected ones counted.
NoSilentMiss == "silent" \notin errs
\* A read answers that its versions were collected only after a collection kept a commit with
\* records behind it to take.
NoFalseAlarm == "alarm" \notin errs
\* When every thread is done, each node is in the lists its state says, a deleted one in none, and a
\* node in neither was retired.
NoLeak ==
    AllDone =>
        /\ \A n \in Nodes : st[n] = "live" => (inR[n] \/ inD[n])
        /\ \A n \in Nodes : st[n] = "live" => ((inR[n] <=> n \in Range(SeqR))
                                               /\ (inD[n] <=> n \in Range(SeqD)))
        /\ \A n \in Range(SeqD) : ~fD[n]
\* The configuration has the nodes its program needs.
Enough == \A p \in Threads : pc[p] \in {"DI", "DR", "WP", "WI"} => me[p] # 0

\* Every thread's steps taken fairly.
FairSpec == Spec /\ \A p \in Threads : WF_vars(T(p))
\* Only the first thread's: every other one may stop anywhere, for good.
AloneSpec == Spec /\ WF_vars(T(1))
\* Its calls end all the same.
CallsEnd == <>(pc[1] = "Done")

\* Witnesses: each says a case never happens, so a counterexample proves the passing
\* configurations reach it.
\* A walk takes a deleted version of another thread's off the list.
NoHelpW == \A p \in Threads : ~(pc[p] = "DU" /\ fin[p] = 0)
\* put_write's claim finds the version it wants gone from the data list, or another record's.
NoLostClaimW == \A p \in Threads : ~(pc[p] = "WS" /\ (~inD[cur[p]] \/ inR[cur[p]]))
\* A put lands behind a cut, and goes with it.
NoLateRecordW == \A p \in Threads : ~(pc[p] = "WI" /\ nR[lnk[p]] = cur[p] /\ ~fR[lnk[p]] /\ ~OnR(lnk[p]))
NoLateDataW ==
    \A p \in Threads : ~(pc[p] = "DI" /\ lnk[p] # 0 /\ nD[lnk[p]] = cur[p] /\ ~fD[lnk[p]] /\ ~OnD(lnk[p]))
\* A read is behind a cut: it finds the end of the list there.
NoEndAtCutW == \A p \in Threads : ~(pc[p] = "RN" /\ Prog[p][oi[p]].op \in {"lw", "lc", "read"}
                                    /\ cur[p] # 0 /\ fR[cur[p]] /\ cts[cur[p]] > lo[p])
\* A put finds its place frozen, and starts over.
NoPlaceGoneW == \A p \in Threads : ~(pc[p] = "WI" /\ fR[lnk[p]])
\* A walk leaves a jump that goes below the floor.
NoFloorW == \A p \in Threads : ~(pc[p] = "RN" /\ cur[p] # 0 /\ fl[p] # NONE /\ jmp[cur[p]] # 0
                                 /\ cts[jmp[cur[p]]] > lo[p] /\ cts[jmp[cur[p]]] <= fl[p])
\* A collection finds the version of the commit it keeps gone from the data list.
NoWalkForCutW == \A p \in Threads : ~(pc[p] = "GL" /\ fD[kp[p]])
\* It finds the record it keeps behind another collection's cut.
NoCutUnderCutW == \A p \in Threads : ~(pc[p] = "KC" /\ ~OnR(kp[p]))
\* A read finds the version beside its record deleted or replaced, and asks the data list.
NoAsideW == \A p \in Threads : ~(pc[p] = "RV" /\ val[cur[p]] # NONE /\ fD[cur[p]])
\* A new head's jump goes past its predecessor's.
NoLongJumpW == \A n \in Nodes : ja[n] < 3
\* A read finds no commit at or below its timestamp under a floor above 0, and answers that its
\* versions were collected. No read the contract covers does: there it is an invariant.
NoToldW == \A p \in Threads : ~(pc[p] = "RC" /\ floor # 0)

\* ---------------------------------------------------------------- seeds and programs
\* A committed Put, a Delete and a Rollback record, and a prewrite's data without its record.
V(c, s) == [ts |-> c, st |-> s, kind |-> "put", val |-> s]
Dl(c, s) == [ts |-> c, st |-> s, kind |-> "del", val |-> NONE]
Rb(s) == [ts |-> s, st |-> s, kind |-> "rb", val |-> NONE]
Pend(s) == [ts |-> 0, st |-> s, kind |-> "none", val |-> s]

PutD(s) == [op |-> "putd", ts |-> 0, st |-> s, kind |-> "none", val |-> s]
PutV(s, v) == [op |-> "putd", ts |-> 0, st |-> s, kind |-> "none", val |-> v]
DelD(s) == [op |-> "deld", ts |-> 0, st |-> s, kind |-> "none", val |-> NONE]
PutW(c, s) == [op |-> "putw", ts |-> c, st |-> s, kind |-> "put", val |-> NONE]
DelW(c, s) == [op |-> "putw", ts |-> c, st |-> s, kind |-> "del", val |-> NONE]
RbW(c, s) == [op |-> "putw", ts |-> c, st |-> s, kind |-> "rb", val |-> NONE]
LW(b) == [op |-> "lw", ts |-> b, st |-> 0, kind |-> "none", val |-> NONE]
LC(b) == [op |-> "lc", ts |-> b, st |-> 0, kind |-> "none", val |-> NONE]
Rd(b) == [op |-> "read", ts |-> b, st |-> 0, kind |-> "none", val |-> NONE]
GetD(s) == [op |-> "getd", ts |-> 0, st |-> s, kind |-> "none", val |-> NONE]
GcW(w) == [op |-> "gcw", ts |-> w, st |-> 0, kind |-> "none", val |-> NONE]
GcD(w) == [op |-> "gcd", ts |-> w, st |-> 0, kind |-> "none", val |-> NONE]

\* The protocol: the transactions that hold the key's lock one after the other (a commit, a rollback,
\* a Delete, a commit), a collector that follows them, and readers.
S_one == <<V(2, 1)>>
P_protocol == <<
    <<PutD(3), PutW(5, 3), PutD(6), DelD(6), DelW(8, 7), PutD(9), PutW(11, 9)>>,
    <<GcW(5), GcD(5), GcW(9), GcD(9)>>,
    <<Rd(4), Rd(9)>>,
    <<Rd(6), Rd(12)>> >>

\* A commit and both collections beside a read below the watermark, and beside one of the data by
\* its start_ts.
P_below == << <<PutD(3), PutW(5, 3)>>, <<GcW(6), GcD(6)>>, <<Rd(4)>>, <<Rd(5)>> >>
P_below_data == << <<PutD(3), PutW(5, 3)>>, <<GcD(6), GcW(6)>>, <<GetD(1)>>, <<GetD(3)>> >>

\* Records put in any order by threads that hold no lock, a collection and a reader.
S_two == <<V(2, 1), V(6, 5)>>
P_order == << <<DelW(4, 3), DelW(8, 7)>>, <<DelW(5, 4)>>, <<GcW(6)>>, <<LC(5)>> >>

\* Data put and deleted in any order, a collection and a reader.
S_data == <<V(2, 1), V(6, 5), Pend(8)>>
P_data == << <<PutD(4), DelD(8)>>, <<DelD(5)>>, <<GcD(6)>>, <<GetD(4)>> >>
P_data_two == << <<PutD(7)>>, <<DelD(8)>>, <<DelD(5)>>, <<GetD(5)>> >>

\* A Put's record and data put while another thread deletes the data and a collection cuts it.
P_claim == << <<PutD(3), PutW(5, 3)>>, <<DelD(3), PutW(6, 3)>>, <<GcW(6), GcD(6)>>, <<Rd(5)>> >>

\* A version whose record is collected and whose data is not, a second record that names it, and a
\* read that stands on it meanwhile.
P_claim_again == << <<PutW(5, 3), DelW(8, 7), GcW(9)>>, <<PutW(6, 3)>>, <<LW(7), LW(9)>> >>

\* The data of a committed version put again, twice, and deleted; a read of it by its record after
\* one by its start_ts.
P_replace == << <<PutV(5, 51), DelD(5)>>, <<PutV(5, 52)>>, <<GetD(5), Rd(6)>> >>
\* The same beside a collection that cuts at that version.
P_replace_cut == << <<PutV(5, 51)>>, <<PutV(5, 52)>>, <<GcD(7), GcW(7)>>, <<Rd(6)>> >>

\* Two collections of one key at once, a record and a data version put beside them under both
\* watermarks, and a reader below them.
S_four == <<V(2, 1), V(4, 3), V(6, 5), V(8, 7)>>
P_collections == << <<GcW(5), GcD(5)>>, <<GcW(8), GcD(8)>>, <<Rd(3), Rd(9)>> >>
P_put_under == << <<GcW(5)>>, <<GcW(8)>>, <<DelW(3, 2)>>, <<LW(3)>> >>
P_put_data_under == << <<GcD(5)>>, <<GcD(8)>>, <<PutD(2)>>, <<GetD(1)>> >>

\* Seven records and their jumps, pushes that add longer ones, two collections, readers below and
\* above them.
S_seven == <<Dl(2, 1), Dl(4, 3), Dl(6, 5), Dl(8, 7), Dl(10, 9), Dl(12, 11), Dl(14, 13)>>
P_jumps == << <<DelW(16, 15), DelW(18, 17), DelW(20, 19)>>, <<GcW(9), GcW(15)>>, <<LW(3), LW(13)>> >>

\* A put and a read below everything, beside puts at the head and two collections.
S_deletes == <<Dl(2, 1), Dl(4, 3), Dl(6, 5)>>
P_far == << <<DelW(8, 7), DelW(10, 9)>>, <<GcW(5), GcW(11)>>, <<DelW(1, 1), LW(1)>> >>

\* A record put over another of the same commit_ts: a Rollback over a commit, then a commit over it.
P_equal == << <<RbW(6, 6), DelW(6, 4)>>, <<GcW(7), GcW(7)>>, <<LC(7)>>, <<LW(6)>> >>

\* Commits put above and below a Rollback record, out of order, beside a read that passes over it.
S_rb == <<V(2, 1), Rb(6)>>
P_rollback == << <<DelW(7, 5), DelW(5, 4)>>, <<LC(8), Rd(7)>>, <<GcW(8)>> >>

\* A read that passes over one Rollback record after the other, each cut away under it below a commit
\* it did not meet.
P_twice == << <<DelW(5, 4), RbW(6, 6), DelW(7, 7)>>, <<GcW(5), GcW(7)>>, <<LC(9)>> >>
S_low == <<V(2, 1), Rb(3)>>

\* A reader and a writer of the data, among threads that delete, replace and collect.
P_alone == << <<GetD(1), PutD(4), DelD(1)>>, <<DelD(5)>>, <<PutV(5, 51), GcD(6)>> >>

\* The mutations' own programs, no longer than they need.
S_pend == <<V(2, 1), Pend(8)>>
S_prewritten == <<V(2, 1), Pend(3)>>
S_three == <<V(2, 1), V(4, 3), V(6, 5)>>
\* A version deleted while another is put behind it.
P_unlink == << <<DelD(5)>>, <<PutD(3)>>, <<GetD(3)>> >>
\* A rollback's version deleted beside a read of the one under it.
P_retire == << <<DelD(8)>>, <<GetD(1)>> >>
\* A read at the watermark beside a collection.
P_cut == << <<GcW(5), GcD(5)>>, <<Rd(5)>> >>
P_cut_data == << <<GcD(5)>>, <<Rd(5)>> >>
\* A put below everything, whose place a collection freezes after two puts at the head.
P_far_put == << <<DelW(8, 7), DelW(10, 9), GcW(11)>>, <<DelW(1, 1)>> >>
\* A read below a collection of all but the three newest of seven.
P_jump == << <<GcW(11)>>, <<LW(3)>> >>
\* A put at the head beside a collection of all but its predecessor.
P_push == << <<GcW(7)>>, <<DelW(8, 7)>> >>
\* A record put under a watermark beside the collection, and a walk behind it.
P_behind_cut == << <<GcW(7)>>, <<DelW(3, 2)>> >>
P_through == << <<GcW(7)>>, <<DelW(3, 2)>>, <<LW(1)>> >>
\* The records collected, and the data asked for.
P_one_list == << <<GcW(7)>>, <<GetD(1)>> >>
\* Two records that name one version.
P_two_records == << <<PutW(5, 3)>>, <<PutW(6, 3)>> >>
\* A committed version's data put again, or deleted; two reads after one another.
P_replaced == << <<PutV(5, 51)>>, <<GetD(5), Rd(6)>> >>
P_deleted == << <<DelD(5)>>, <<GetD(5), Rd(6)>> >>
\* A Rollback put over a commit, and a read of the latest commit.
P_rolled == << <<RbW(6, 6)>>, <<LC(7)>> >>
\* A collection of all but the newest of four beside reads it did not wait for: of a commit it takes,
\* below every commit, and of the commit it keeps.
P_left_out == << <<GcW(9)>>, <<Rd(3), Rd(1)>>, <<Rd(8)>> >>
\* The same beside a Delete committed under the watermark.
P_left_out_put == << <<GcW(7)>>, <<DelW(3, 2)>>, <<Rd(3)>>, <<Rd(1)>> >>
\* A key first committed above a reader: the collection keeps that commit and has nothing to take.
S_late == <<V(6, 5)>>
P_first == << <<GcW(7)>>, <<Rd(3)>>, <<PutD(7), PutW(8, 7)>> >>
\* A Rollback record put over the commit a collection kept, which it hides, and reads at and above
\* it: they look under that record, where the floor is.
P_rolled_kept == << <<GcW(7), RbW(6, 6)>>, <<Rd(7)>>, <<Rd(5)>> >>
\* Collections and the readers they wait for.
P_waited == << <<GcW(5), GcW(7)>>, <<Rd(5), Rd(1)>>, <<Rd(3), Rd(7)>> >>
\* Two neighbours deleted, and a version put between them.
P_neighbours == << <<DelD(5)>>, <<DelD(3)>>, <<PutD(4)>> >>
=============================================================================
