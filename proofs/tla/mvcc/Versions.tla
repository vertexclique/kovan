------------------------------ MODULE Versions ------------------------------
(***************************************************************************)
(* The version store of kovan-mvcc's InMemoryStorage: the commit records    *)
(* and the data of one key, at the grain of their atomic steps.             *)
(*                                                                          *)
(* A key's chain is three words: the head of the list of records (newest    *)
(* commit_ts first), the head of the list of data (newest start_ts first),  *)
(* and the floor, the greatest commit_ts a collection of records kept. A    *)
(* version is one node with a link for each list. put_data puts it in the   *)
(* data list; put_write of a Put finds it at that list's head, claims it (a *)
(* compare-exchange of its state) and puts the same node in the records     *)
(* list, so a committed Put is one allocation and a read finds the value    *)
(* beside the record. A Delete, a Rollback, and a Put whose data is not at  *)
(* the head are nodes of the records list alone.                            *)
(*                                                                          *)
(* A link word is a pointer and one flag, FROZEN, which no compare-exchange *)
(* ever replaces. delete_data freezes the version's own data link (the      *)
(* version is gone from here on) and then takes the node off the list;      *)
(* put_data over a version of the same start_ts freezes that link naming    *)
(* the new version, in the same compare-exchange. A walk of the data list   *)
(* that meets a frozen link takes the node off the list and goes on. A node *)
(* never leaves the middle of the records list: a record put at a commit_ts *)
(* that has one goes in front of it, and every walk stops at the first.     *)
(*                                                                          *)
(* A collection cuts a list with one compare-exchange, of the kept          *)
(* version's link to null, then takes the nodes behind the cut in order: it *)
(* swaps each one's link for null, frozen, and releases the node. An insert *)
(* behind the cut lands before the swap reaches its place and goes with the *)
(* rest, or fails and starts over. A walk of the records that is behind the *)
(* cut finds the end of the list there, which is what the store holds below *)
(* its bound once the collection has cut; no read starts over.              *)
(*                                                                          *)
(* A record put at the head names an older one to jump to (Myers' skew      *)
(* binary jumps), so a walk to an old version is a logarithm of the chain's *)
(* length. A walk jumps only to a version above both its bound and the      *)
(* floor it loaded after its head: what a collection cut before is never    *)
(* read.                                                                    *)
(*                                                                          *)
(* A node is retired by whoever took it out of the last list it was in.     *)
(* Reclamation is modelled as kovan provides it: a load through the guard   *)
(* protects every node allocated and not retired by then, until the guard   *)
(* is dropped (the era the guard published covers their births); reading a  *)
(* retired node that is not protected so is an error (NoFreedRead). Retired *)
(* nodes are never handed out again, so no such read goes unnoticed.        *)
(*                                                                          *)
(* The map from a key to its chain is one step (the hopscotch family); the  *)
(* chain is never removed from it.                                          *)
(*                                                                          *)
(* `Mutation` puts back one wrong rule at a time; see README.md.            *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Threads,      \* the threads, integers from 1
    Prog,         \* each thread's calls in order: [op, ts, st, kind, val]
    Seed,         \* the versions there before the threads begin, oldest first: [ts, st, kind, val]
    NN,           \* the nodes there are
    Jumps,        \* whether records have jumps
    Contract,     \* whether reads and collections keep to the key's lock and to the watermark
    Mutation      \* "none", or one wrong rule put back

NONE == -1
\* u64::MAX
INF == 1000
Nodes == 1 .. NN
NSeed == Len(Seed)
NoRec == [ts |-> 0, st |-> 0, kind |-> "none"]
\* Beside the answers a read may give: the records no collection cut hold no commit it could answer.
Gap == [ts |-> -1, st |-> 0, kind |-> "gap"]
NoAsk == [q |-> "none", at |-> 0]
Max2(a, b) == IF a > b THEN a ELSE b
Range(s) == {s[i] : i \in DOMAIN s}

\* The seeded lists: the seed's records and its data, each in the seed's order.
RECURSIVE PrevR(_)
PrevR(i) == IF i <= 1 THEN 0 ELSE IF Seed[i - 1].ts # 0 THEN i - 1 ELSE PrevR(i - 1)
RECURSIVE PrevD(_)
PrevD(i) == IF i <= 1 THEN 0 ELSE IF Seed[i - 1].val # NONE THEN i - 1 ELSE PrevD(i - 1)
\* Their jumps, by the rule of a put at the head: [j, the class of the jump, the class of its
\* target's jump].
RECURSIVE SeedJump(_)
SeedJump(i) ==
    LET h == PrevR(i) IN
    IF ~Jumps \/ Seed[i].ts = 0 \/ h = 0 THEN [j |-> 0, a |-> 0, b |-> 0]
    ELSE LET H == SeedJump(h) IN
         IF H.j # 0 /\ H.a = H.b
         THEN LET G == SeedJump(H.j) IN [j |-> G.j, a |-> H.a + 1, b |-> G.b]
         ELSE [j |-> h, a |-> 1, b |-> H.a]

\* The store as its callers see it: the records by commit_ts, the data by start_ts.
PutRec(R, r) == {q \in R : q.ts # r.ts} \cup {r}
PutData(D, s, v) == {d \in D : d.st # s} \cup {[st |-> s, val |-> v]}
Latest(R, b, commits) ==
    LET S == {r \in R : r.ts <= b /\ (commits => r.kind # "rb")} IN
    IF S = {} THEN NoRec ELSE CHOOSE r \in S : \A q \in S : q.ts <= r.ts
DataAt(D, s) == IF \E d \in D : d.st = s THEN (CHOOSE d \in D : d.st = s).val ELSE NONE
Reading == {"w", "c", "d"}
Answer(a, R, D) ==
    CASE a.q = "w" -> Latest(R, a.at, FALSE)
      [] a.q = "c" -> Latest(R, a.at, TRUE)
      [] a.q = "d" -> DataAt(D, a.at)
\* What a call asks: get_latest_write and get_latest_commit at a timestamp, get_data at a start_ts;
\* read_committed asks the second, then the third of the start_ts it was answered.
AskOf(o) ==
    CASE o.op = "lw" -> [q |-> "w", at |-> o.ts]
      [] o.op \in {"lc", "read"} -> [q |-> "c", at |-> o.ts]
      [] o.op = "getd" -> [q |-> "d", at |-> o.st]
      [] o.op = "putw" -> [q |-> "putw", at |-> o.ts]
      [] o.op = "putd" -> [q |-> "putd", at |-> o.st]
      [] OTHER -> NoAsk

\* The nodes from n on along the links f, at most d of them.
RECURSIVE Chase(_, _, _)
Chase(f, n, d) == IF n = 0 \/ d = 0 THEN <<>> ELSE <<n>> \o Chase(f, f[n], d - 1)

\* unlink_without_mark: delete_data takes the node off the list and freezes nothing (ListIsStore).
MutNoFreeze == Mutation = "unlink_without_mark"
\* retire_before_unlink: delete_data releases the node, then takes it off the list (NoFreedRead).
MutEarlyRetire == Mutation = "retire_before_unlink"
\* insert_ignores_mark: an insert's compare-exchange looks at the pointer and not at the flag: it
\* lands behind a version that is deleted (ListIsStore).
MutIgnoreFlag == Mutation = "insert_ignores_mark"
\* cut_past_watermark: a collection keeps the newest commit there is, not the newest at or below the
\* watermark (ReadsRight; for the data, DataKept).
MutCutPast == Mutation = "cut_past_watermark"
\* jump_ignores_floor: a walk jumps wherever the target is above its bound (NoFreedRead).
MutNoFloor == Mutation = "jump_ignores_floor"
\* floor_kept_across_restart: a walk that starts over keeps the floor it loaded (NoFreedRead).
MutFloorKept == Mutation = "floor_kept_across_restart"
\* floor_after_release: a collection raises the floor when it is done (NoFreedRead).
MutFloorLate == Mutation = "floor_after_release"
\* push_ignores_floor: a put at the head reads its predecessor's jump target wherever it is
\* (NoFreedRead).
MutPushNoFloor == Mutation = "push_ignores_floor"
\* cut_without_freeze: a collection releases the nodes behind the cut and leaves their links as they
\* are: a version put there after it passed is in no list and never retired (NoLeak).
MutCutOpen == Mutation = "cut_without_freeze"
\* freeze_keeps_link: a collection sets the flag and leaves the pointer: a walk behind the cut follows
\* it to a version put after the walk's last load and collected since (NoFreedRead).
MutKeepLink == Mutation = "freeze_keeps_link"
\* release_ignores_other_list: a node is retired when it leaves either list (NoFreedRead).
MutOneList == Mutation = "release_ignores_other_list"
\* claim_without_check: put_write takes the version at the data list's head whatever its state is
\* (ListIsStore).
MutClaimAny == Mutation = "claim_without_check"
\* claim_again: put_write takes a version whose record a collection took from the list, and writes its
\* fields again under the walks that are still on it (ReadsRight).
MutClaimAgain == Mutation = "claim_again"
\* replace_in_two_steps: put_data over a version of the same start_ts puts the new one in front, then
\* deletes the old one (ReadsRight).
MutTwoSteps == Mutation = "replace_in_two_steps"
\* value_not_checked: a read takes the value beside the record without a look at its data link
\* (ReadsRight).
MutValue == Mutation = "value_not_checked"
\* rollback_hides_one: a walk that passes over a Rollback record goes on at the next node, which can
\* be the commit that record replaced (ReadsRight).
MutRbOne == Mutation = "rollback_hides_one"
\* rollback_passed_once: a read that passed over a Rollback record answers after one walk
\* (ReadsRight).
MutOnePass == Mutation = "rollback_passed_once"
\* rollback_end_alone: such a read answers when two walks in a row end at the same version, whatever
\* Rollback record they passed last (ReadsRight).
MutEndAlone == Mutation = "rollback_end_alone"
\* rollback_jumped_over: a walk leaves a Rollback record it passes over by the record's jump, and does
\* not count it as passed (ReadsRight).
MutRbJump == Mutation = "rollback_jumped_over"
\* frozen_waited_for: a walk of the data list that meets a frozen link starts over until whoever froze
\* it has taken the node off (CallsEnd).
MutWaitFrozen == Mutation = "frozen_waited_for"
\* unlink_not_finished: delete_data leaves a node whose unlink failed on the list (NoLeak).
MutNoFinish == Mutation = "unlink_not_finished"
\* none_without_floor: a read that finds no commit at or below its timestamp answers "no value"
\* whatever the floor (NoSilentMiss).
MutNoneAnyFloor == Mutation = "none_without_floor"
\* floor_from_walk: that read asks the floor its walk loaded after the head, where it loaded one, and
\* not the floor after the look (NoSilentMiss).
MutFloorOfWalk == Mutation = "floor_from_walk"
\* floor_without_cut: a collection raises the floor before it looked whether there is anything behind
\* the record it keeps (NoFalseAlarm).
MutFloorNoCut == Mutation = "floor_without_cut"

(* --algorithm Versions
variables
    \* the nodes: free, live or retired
    st = [n \in Nodes |-> IF n <= NSeed THEN "live" ELSE "free"],
    \* a version's fields, written before the compare-exchange that publishes them: commit_ts and kind
    \* (its record's), start_ts, value (NONE: a node that never was in the data list)
    cts = [n \in Nodes |-> IF n <= NSeed THEN Seed[n].ts ELSE 0],
    knd = [n \in Nodes |-> IF n <= NSeed THEN Seed[n].kind ELSE "none"],
    sts = [n \in Nodes |-> IF n <= NSeed THEN Seed[n].st ELSE 0],
    val = [n \in Nodes |-> IF n <= NSeed THEN Seed[n].val ELSE NONE],
    \* its state word: IN_RECORDS, IN_DATA (and the kind, none until a record claims the version)
    inR = [n \in Nodes |-> n <= NSeed /\ Seed[n].ts # 0],
    inD = [n \in Nodes |-> n <= NSeed /\ Seed[n].val # NONE],
    \* its two links, pointer and FROZEN flag
    nR = [n \in Nodes |-> IF n <= NSeed THEN PrevR(n) ELSE 0],
    fR = [n \in Nodes |-> FALSE],
    nD = [n \in Nodes |-> IF n <= NSeed THEN PrevD(n) ELSE 0],
    fD = [n \in Nodes |-> FALSE],
    \* its jump, the class of the jump, and the class of the jump's target
    jmp = [n \in Nodes |-> IF n <= NSeed THEN SeedJump(n).j ELSE 0],
    ja = [n \in Nodes |-> IF n <= NSeed THEN SeedJump(n).a ELSE 0],
    jb = [n \in Nodes |-> IF n <= NSeed THEN SeedJump(n).b ELSE 0],
    \* the chain
    hR = PrevR(NSeed + 1), hD = PrevD(NSeed + 1), floor = 0,
    \* the nodes each thread's guard protects
    prot = [p \in Threads |-> {}],
    \* each thread's call in progress, or its next
    oi = [p \in Threads |-> 1],
    \* the store, changed where a call takes effect; what each call asks of it, and every answer it
    \* gave to that since the call began
    absR = {[ts |-> Seed[n].ts, st |-> Seed[n].st, kind |-> Seed[n].kind] :
                n \in {n \in 1 .. NSeed : Seed[n].ts # 0}},
    absD = {[st |-> Seed[n].st, val |-> Seed[n].val] : n \in {n \in 1 .. NSeed : Seed[n].val # NONE}},
    ask = [p \in Threads |-> NoAsk],
    adm = [p \in Threads |-> {}],
    \* the greatest timestamp a collection kept since a put's call began; the data behind the place a
    \* collection cut, until its call returns; the bound of each read in progress; the greatest
    \* watermark used
    cut = [p \in Threads |-> 0],
    ling = [p \in Threads |-> {}],
    low = [p \in Threads |-> INF],
    wmax = 0,
    \* the records as they would be had no collection cut any; the greatest commit_ts a collection
    \* kept with records behind it to take
    everR = {[ts |-> Seed[n].ts, st |-> Seed[n].st, kind |-> Seed[n].kind] :
                 n \in {n \in 1 .. NSeed : Seed[n].ts # 0}},
    tk = 0,
    \* the checks that failed
    errs = {};

define
    Live == {n \in Nodes : st[n] = "live"}
    FreeNodes == {n \in Nodes : st[n] = "free"}
    Fresh == IF FreeNodes = {} THEN 0 ELSE CHOOSE n \in FreeNodes : \A m \in FreeNodes : n <= m
    \* Reading node n under a guard that protects the nodes P.
    Bad(P, n) == IF n # 0 /\ st[n] = "retired" /\ n \notin P THEN {"freed"} ELSE {}
    SeqR == Chase(nR, hR, NN + 1)
    SeqD == Chase(nD, hD, NN + 1)
    \* The data from node n on, the deleted versions left out.
    DataFrom(n) ==
        {[st |-> sts[m], val |-> val[m]] : m \in {m \in Range(Chase(nD, n, NN + 1)) : ~fD[m]}}
    \* Whether node n (0: the head) is on its list, neither off it nor behind a cut.
    OnR(n) == n = 0 \/ n \in Range(SeqR)
    OnD(n) == n = 0 \/ n \in Range(SeqD)
    RecOf(n) == [ts |-> cts[n], st |-> sts[n], kind |-> knd[n]]
    \* The answers given to each call once the store is R and D.
    Heard(R, D) == [p \in Threads |-> IF ask[p].q \in Reading
                                      THEN adm[p] \cup {Answer(ask[p], R, D)} ELSE adm[p]]
    \* A put behind a cut took effect before the collection did, which took it along. A walk that is
    \* behind the same cut may still meet it.
    HeardRec(r) == [p \in Threads |-> IF ask[p].q \in {"w", "c"} /\ r.ts <= ask[p].at
                                      THEN adm[p] \cup {r} ELSE adm[p]]
    HeardVal(s, v) == [p \in Threads |-> IF ask[p].q = "d" /\ ask[p].at = s
                                         THEN adm[p] \cup {v} ELSE adm[p]]
    \* Whether the records E, which no collection cut, hold a commit at or below timestamp b.
    NoCommit(E, b) == Latest(E, b, TRUE) = NoRec
    \* The answers A, and the gap for each call that asks a commit E does not hold.
    Gaps(A, E) == [p \in Threads |-> IF ask[p].q = "c" /\ NoCommit(E, ask[p].at)
                                     THEN A[p] \cup {Gap} ELSE A[p]]
    Lost(p, ts) == IF cut[p] > ts THEN {} ELSE {"lost"}
    Lingering(s) == {d.val : d \in {d \in UNION {ling[p] : p \in Threads} : d.st = s}}
    \* Whether a walk to bound b that loaded the floor f jumps at node n.
    Jumps1(n, b, f) == jmp[n] # 0 /\ cts[jmp[n]] > b /\ (cts[jmp[n]] > f \/ MutNoFloor)
    \* How a walk that passed over Rollback records ended: the last of them, and the version it answers.
    Ending(r, n) == IF MutEndAlone THEN <<n>> ELSE <<r, n>>
    \* The jump of a new head over node n: past the target of n's own jump where the two spans before
    \* it are equal, else to n.
    NewJump(n, f) ==
        IF ~Jumps \/ n = 0 THEN [j |-> 0, a |-> 0, b |-> 0]
        ELSE IF jmp[n] # 0 /\ ja[n] = jb[n] /\ (cts[jmp[n]] > f \/ MutPushNoFloor)
             THEN [j |-> jmp[jmp[n]], a |-> ja[n] + 1, b |-> jb[jmp[n]]]
             ELSE [j |-> n, a |-> 1, b |-> ja[n]]
    \* The nodes a new head's jump is computed from.
    JumpReads(n, f) == IF n # 0 /\ NewJump(n, f).j # n THEN {n, jmp[n]} ELSE {n}
    \* The calls not done yet.
    Left == UNION {{Prog[p][i] : i \in oi[p] .. Len(Prog[p])} : p \in Threads}
    \* When a call may begin under the contract: a read when every Put and Delete at or below its bound
    \* is there (its writer holds the key's lock until then, and the read waits for that), a collection
    \* when every transaction that began before its watermark is done (the registry).
    MayBegin(o) ==
        Contract =>
            /\ o.op \in {"read", "lw", "lc"} =>
                   ~\E q \in Left : q.op = "putw" /\ q.kind # "rb" /\ q.ts <= o.ts
            /\ o.op \in {"gcw", "gcd"} =>
                   ~\E q \in Left : q.op \in {"putd", "deld", "putw"} /\ q.st < o.ts
    \* A call the contract leaves out: a read below a watermark used, or a collection above the bound
    \* of a read in progress.
    LeftOut(o) == Contract /\ \/ o.op \in {"read", "lw", "lc"} /\ o.ts < wmax
                              \/ o.op \in {"gcw", "gcd"} /\ \E p \in Threads : low[p] < o.ts
end define;

macro Answered(a) begin
    \* The answer of a read: one the store gave since the call (or the question) began.
    errs := errs \cup (IF a \in adm[self] THEN {} ELSE {"wrong"});
end macro;

\* put_data(start_ts, value), delete_data(start_ts), get_data(start_ts), put_write(commit_ts, start_ts
\* and kind), get_latest_write(ts), get_latest_commit(ts), read_committed(ts), gc_writes(watermark),
\* gc_data(watermark)
process T \in Threads
variables me = 0, cur = 0, lnk = 0, nx = 0, kp = 0, fl = NONE, lo = 0, sk = 0, fin = 0,
          pas = 0, sig = <<>>;
begin
OP: \* the last call's guard is dropped, and the next call begins: pin(); put_data, and a put_write of a
    \* Delete or a Rollback, allocate their version
    if oi[self] > Len(Prog[self]) then
        me := 0 || cur := 0 || lnk := 0 || nx := 0 || kp := 0 || fl := NONE || lo := 0 || sk := 0
            || fin := 0 || pas := 0 || sig := <<>>;
        prot[self] := {} || ask[self] := NoAsk || adm[self] := {} || cut[self] := 0
            || ling[self] := {} || low[self] := INF;
        goto Done;
    else
        await MayBegin(Prog[self][oi[self]]);
        with o = Prog[self][oi[self]], out = LeftOut(o),
             new = IF ~out /\ (o.op = "putd" \/ (o.op = "putw" /\ o.kind # "put")) THEN Fresh ELSE 0 do
            me := new || cur := 0 || lnk := 0 || nx := 0 || kp := 0 || fl := NONE || lo := 0
                || sk := o.st || fin := 0 || pas := 0 || sig := <<>>;
            prot[self] := {} || cut[self] := 0 || ling[self] := {}
                || ask[self] := IF out THEN NoAsk ELSE AskOf(o)
                || adm[self] := IF ~out /\ AskOf(o).q \in Reading
                                THEN {Answer(AskOf(o), absR, absD)}
                                         \cup (IF o.op = "getd" THEN Lingering(o.st) ELSE {})
                                         \cup (IF AskOf(o).q = "c" /\ NoCommit(everR, o.ts)
                                               THEN {Gap} ELSE {})
                                ELSE {}
                || low[self] := IF ~out /\ o.op \in {"read", "lw", "lc"} THEN o.ts ELSE INF
                || wmax := IF ~out /\ o.op \in {"gcw", "gcd"} THEN Max2(wmax, o.ts) ELSE wmax;
            if new # 0 then
                st[new] := "live" || sts[new] := o.st || val[new] := o.val
                    || cts[new] := IF o.op = "putw" THEN o.ts ELSE 0
                    || knd[new] := o.kind || inR[new] := (o.op = "putw") || inD[new] := (o.op = "putd");
            end if;
            if out then
                oi[self] := oi[self] + 1;
                goto OP;
            elsif o.op \in {"putd", "deld", "getd"} then
                goto DH;
            elsif o.op = "putw" /\ o.kind = "put" then
                goto WC;
            else
                goto RH;
            end if;
        end with;
    end if;

\* ---------------------------------------------------------------- the data list: find(sk)
DH: \* data.load()
    cur := hD || lnk := 0;
    errs := errs \cup Bad(prot[self], hD);
    prot[self] := prot[self] \cup Live;
    if Prog[self][oi[self]].op = "getd" /\ fin = 0 /\ hD # 0 /\ sts[hD] > sk then
        \* get_data of a version that is not the newest: the record above start_ts first
        goto RH;
    end if;
DN: \* cur's data link: frozen, cur is deleted or behind a cut; else the walk ends at the first version
    \* of start_ts sk or below
    with o = Prog[self][oi[self]], t = IF cur = 0 THEN 0 ELSE nD[cur], z = cur # 0 /\ fD[cur],
         hit = cur # 0 /\ sts[cur] = sk do
        if cur # 0 then prot[self] := prot[self] \cup Live; end if;
        nx := t;
        if z then
            errs := errs \cup Bad(prot[self], cur);
            if MutWaitFrozen then goto DH; else goto DU; end if;
        elsif cur # 0 /\ sts[cur] > sk then
            errs := errs \cup Bad(prot[self], cur) \cup Bad(prot[self], t);
            lnk := cur || cur := t;
            goto DN;
        elsif o.op \in {"getd", "read"} then
            errs := errs \cup Bad(prot[self], cur)
                \cup (IF (IF hit THEN val[cur] ELSE NONE) \in adm[self] THEN {} ELSE {"wrong"})
                \cup (IF ~hit /\ Contract /\ o.op = "read" THEN {"gone"} ELSE {});
            oi[self] := oi[self] + 1;
            goto OP;
        elsif fin # 0 then
            \* put_data's or delete_data's second walk: the node it deleted is off the list
            errs := errs \cup Bad(prot[self], cur);
            oi[self] := oi[self] + 1;
            goto OP;
        elsif o.op = "putd" then
            errs := errs \cup Bad(prot[self], cur);
            if hit /\ ~MutTwoSteps then goto DR; else goto DI; end if;
        elsif o.op = "deld" /\ hit then
            errs := errs \cup Bad(prot[self], cur);
            goto DX;
        elsif o.op = "gcd" /\ cur # 0 then
            errs := errs \cup Bad(prot[self], cur);
            goto GC;
        else
            errs := errs \cup Bad(prot[self], cur);
            oi[self] := oi[self] + 1;
            goto OP;
        end if;
    end with;
DU: \* the link that leads to cur, compare-exchanged from cur to the version cur's frozen link names
    with ok = IF lnk = 0 THEN hD = cur ELSE nD[lnk] = cur /\ (~fD[lnk] \/ MutIgnoreFlag) do
        errs := errs \cup Bad(prot[self], lnk);
        if ok then
            if lnk = 0 then hD := nx; else nD[lnk] := nx; end if;
            if MutEarlyRetire /\ fin = 1 then
                oi[self] := oi[self] + 1;
                goto OP;
            end if;
        elsif fin = 1 /\ (MutNoFinish \/ MutEarlyRetire) then
            oi[self] := oi[self] + 1;
            goto OP;
        else
            \* another walk took it off, or changed the link: the walk starts over (after its own
            \* deletion, to see that node off)
            fin := IF fin = 1 THEN 2 ELSE fin;
            goto DH;
        end if;
    end with;
DO: \* release(cur, IN_DATA): the state's fetch_and; the last list a version leaves retires it
    inD[cur] := FALSE;
    if ~inR[cur] \/ MutOneList then
        errs := errs \cup (IF st[cur] = "retired" THEN {"twice"} ELSE {});
        st[cur] := "retired";
    end if;
    if MutEarlyRetire /\ fin = 1 then
        goto DU;
    elsif fin = 1 then
        oi[self] := oi[self] + 1;
        goto OP;
    else
        cur := nx;
        goto DN;
    end if;

DI: \* put_data: the link that leads to cur, compare-exchanged from cur to the new version
    with s = Prog[self][oi[self]].st, v = Prog[self][oi[self]].val,
         ok = IF lnk = 0 THEN hD = cur ELSE nD[lnk] = cur /\ (~fD[lnk] \/ MutIgnoreFlag) do
        if ok then
            if lnk = 0 then
                hD := me || nD[me] := cur;
            else
                nD[me] := cur || nD[lnk] := me;
            end if;
            if OnD(lnk) then
                absD := PutData(absD, s, v) || adm := Heard(absR, PutData(absD, s, v));
                errs := errs \cup Bad(prot[self], lnk);
            else
                adm := HeardVal(s, v);
                errs := errs \cup Bad(prot[self], lnk) \cup Lost(self, s);
            end if;
            if MutTwoSteps /\ cur # 0 /\ sts[cur] = s then
                lnk := me;
                goto DT;
            else
                oi[self] := oi[self] + 1;
                goto OP;
            end if;
        else
            errs := errs \cup Bad(prot[self], lnk);
            goto DH;
        end if;
    end with;
DT: \* (replace_in_two_steps) then the old version's data link frozen
    if ~fD[cur] then
        fD[cur] := TRUE || nx := nD[cur];
        fin := 1;
        goto DU;
    else
        oi[self] := oi[self] + 1;
        goto OP;
    end if;
DR: \* put_data over a live version of its start_ts: that version's data link, compare-exchanged from nx
    \* to the new version, frozen: the one is deleted and the other put in one step
    with s = Prog[self][oi[self]].st, v = Prog[self][oi[self]].val do
        errs := errs \cup Bad(prot[self], cur)
            \cup (IF nD[cur] = nx /\ ~fD[cur] /\ ~OnD(cur) THEN Lost(self, s) ELSE {});
        if nD[cur] = nx /\ ~fD[cur] then
            fD[cur] := TRUE || nD[cur] := me || nD[me] := nx;
            if OnD(cur) then
                absD := PutData(absD, s, v) || adm := Heard(absR, PutData(absD, s, v));
            else
                adm := HeardVal(s, v);
            end if;
            nx := me;
            fin := 1;
            goto DU;
        else
            goto DH;
        end if;
    end with;
DX: \* delete_data: the version's data link, compare-exchanged from nx to nx, frozen (unlink_without_mark:
    \* no such step)
    with s = Prog[self][oi[self]].st do
        errs := errs \cup Bad(prot[self], cur);
        if MutNoFreeze \/ (nD[cur] = nx /\ ~fD[cur]) then
            if ~MutNoFreeze then fD[cur] := TRUE; end if;
            if OnD(cur) then
                absD := {d \in absD : d.st # s} || adm := Heard(absR, {d \in absD : d.st # s});
            end if;
            fin := 1;
            if MutEarlyRetire then goto DO; else goto DU; end if;
        else
            goto DH;
        end if;
    end with;

\* ---------------------------------------------------------------- the records list: seek(lo)
RH: \* records.load(): the walk from the head (over again where a put's compare-exchange failed, or a
    \* read passed over Rollback records)
    cur := hR || lnk := 0 || pas := 0 || fl := IF MutFloorKept THEN fl ELSE NONE
        || lo := IF Prog[self][oi[self]].op = "getd" THEN sk
                 ELSE IF MutCutPast /\ Prog[self][oi[self]].op \in {"gcw", "gcd"} THEN INF
                 ELSE Prog[self][oi[self]].ts;
    errs := errs \cup Bad(prot[self], hR);
    prot[self] := prot[self] \cup Live;
RN: \* the first record at or below the bound (past the Rollback records, where the call asks for a
    \* commit), or one move towards it: the jumps that stay above the bound and the floor, then the link
    with o = Prog[self][oi[self]],
         rb = cur # 0 /\ cts[cur] <= lo /\ knd[cur] = "rb" /\ o.op \in {"lc", "read", "gcw", "gcd"},
         b = IF rb THEN (IF MutRbOne THEN lo ELSE cts[cur] - 1) ELSE lo do
        if cur = 0 \/ (cts[cur] <= lo /\ ~rb) then
            if o.op = "putw" then
                if lnk # 0 then goto WI;
                elsif Jumps /\ cur # 0 /\ jmp[cur] # 0 /\ ja[cur] = jb[cur] /\ fl = NONE then goto WF;
                else goto WP;
                end if;
            elsif o.op \in {"gcw", "gcd"} then
                if cur = 0 then
                    oi[self] := oi[self] + 1;
                    goto OP;
                else
                    kp := cur || sk := sts[cur] - 1;
                    if o.op = "gcw" then goto KL;
                    elsif val[cur] # NONE then goto GL;
                    else goto DH;
                    end if;
                end if;
            elsif o.op = "getd" then
                if lnk # 0 /\ sts[lnk] = sk /\ val[lnk] # NONE then
                    cur := lnk;
                    goto RV;
                else
                    fin := 2;
                    goto DH;
                end if;
            elsif pas # 0 /\ Ending(pas, cur) # sig /\ ~MutOnePass then
                \* the walk passed over Rollback records: it is made again until two in a row end alike,
                \* behind the same Rollback record at the same version (or none)
                sig := Ending(pas, cur);
                goto RH;
            elsif o.op = "read" /\ cur = 0 then
                \* no commit at or below the timestamp: value_at asks the floor before it answers
                goto RC;
            else
                errs := errs \cup (IF (IF cur = 0 THEN NoRec ELSE RecOf(cur)) \in adm[self]
                                   THEN {} ELSE {"wrong"});
                if o.op = "read" /\ cur # 0 /\ knd[cur] = "put" then
                    ask[self] := [q |-> "d", at |-> sts[cur]]
                        || adm[self] := {DataAt(absD, sts[cur])} \cup Lingering(sts[cur]);
                    sk := sts[cur];
                    goto RV;
                else
                    oi[self] := oi[self] + 1;
                    goto OP;
                end if;
            end if;
        elsif Jumps /\ fl = NONE /\ (~rb \/ MutRbJump) /\ Jumps1(cur, b, 0) then
            goto RF;
        elsif (~rb \/ MutRbJump) /\ Jumps1(cur, b, fl) then
            \* cur.jump, a word that never changes (a Rollback record passed over is left by its link: its
            \* jump can lead to the commit it replaced)
            errs := errs \cup Bad(prot[self], jmp[cur]);
            cur := jmp[cur] || lo := b;
            goto RN;
        else
            \* cur's link; one a collection froze is null, the end of the list
            errs := errs \cup Bad(prot[self], cur) \cup Bad(prot[self], nR[cur])
                \cup (IF fR[cur] /\ Contract /\ o.op \in {"lw", "lc", "read"} THEN {"behind"} ELSE {});
            prot[self] := prot[self] \cup Live;
            pas := IF rb THEN cur ELSE pas;
            lnk := cur || cur := nR[cur] || lo := b;
            goto RN;
        end if;
    end with;
RF: \* floor.load(), once in a walk, after its head
    fl := floor;
    goto RN;
RC: \* value_at, for a read that found no commit: floor.load(), after the walk. A floor above 0: a
    \* collection took records of the key, the commit of the read's timestamp may be among them,
    \* and the read answers that its versions were collected. Else the key held no commit there.
    with f = IF MutFloorOfWalk /\ fl # NONE THEN fl ELSE floor do
        errs := errs \cup Bad(prot[self], pas)
            \cup (IF f # 0 /\ ~MutNoneAnyFloor
                  THEN (IF tk # 0 THEN {} ELSE {"alarm"})
                  ELSE (IF Gap \in adm[self] THEN {} ELSE {"silent"}));
    end with;
    oi[self] := oi[self] + 1;
    goto OP;
RV: \* read_committed: the record's version, and its data link: not frozen, its value is the key's at
    \* that start_ts; else (deleted, replaced or collected, or a record without its data) get_data
    if val[cur] # NONE /\ (~fD[cur] \/ MutValue) then
        errs := errs \cup Bad(prot[self], cur)
            \cup (IF val[cur] \in adm[self] THEN {} ELSE {"wrong"});
        oi[self] := oi[self] + 1;
        goto OP;
    else
        errs := errs \cup Bad(prot[self], cur);
        fin := 2;
        goto DH;
    end if;

\* ---------------------------------------------------------------- put_write
WC: \* a Put: data.load(), the version put_data left at the head
    errs := errs \cup Bad(prot[self], hD);
    prot[self] := prot[self] \cup Live;
    if hD # 0 /\ sts[hD] = sk then
        cur := hD;
    else
        with o = Prog[self][oi[self]], new = Fresh do
            me := new;
            st[new] := "live" || sts[new] := o.st || cts[new] := o.ts || knd[new] := o.kind
                || inR[new] := TRUE;
        end with;
        goto RH;
    end if;
WS: \* its state, compare-exchanged from IN_DATA and no kind to IN_DATA, IN_RECORDS and Put: the version
    \* is this record's, once and for good; where that fails (another record has it or had it, or it
    \* left the data list) the record gets its own node
    errs := errs \cup Bad(prot[self], cur);
    with o = Prog[self][oi[self]], new = Fresh do
        if (inD[cur] /\ ~inR[cur] /\ (knd[cur] = "none" \/ MutClaimAgain)) \/ MutClaimAny then
            inR[cur] := TRUE || cts[cur] := o.ts || knd[cur] := o.kind;
            me := cur;
        else
            me := new;
            st[new] := "live" || sts[new] := o.st || cts[new] := o.ts || knd[new] := o.kind
                || inR[new] := TRUE;
        end if;
    end with;
    goto RH;
WF: \* the new head's jump goes past its predecessor's: floor.load(), before that one's target is read
    fl := floor;
WP: \* records.compare_exchange(cur, the new version)
    with r = RecOf(me), J = NewJump(cur, fl) do
        if hR = cur then
            errs := errs \cup UNION {Bad(prot[self], n) : n \in JumpReads(cur, fl)};
            hR := me || nR[me] := cur || fR[me] := FALSE
                || jmp[me] := J.j || ja[me] := J.a || jb[me] := J.b;
            absR := PutRec(absR, r) || everR := PutRec(everR, r)
                || adm := Gaps(Heard(PutRec(absR, r), absD), PutRec(everR, r));
            oi[self] := oi[self] + 1;
            goto OP;
        else
            goto RH;
        end if;
    end with;
WI: \* a record older than the newest: the link that leads to cur, compare-exchanged from cur to the new
    \* version, which has no jump
    with r = RecOf(me) do
        if nR[lnk] = cur /\ (~fR[lnk] \/ MutIgnoreFlag) then
            nR[me] := cur || nR[lnk] := me || fR[me] := FALSE;
            if OnR(lnk) then
                absR := PutRec(absR, r) || everR := PutRec(everR, r)
                    || adm := Gaps(Heard(PutRec(absR, r), absD), PutRec(everR, r));
                errs := errs \cup Bad(prot[self], lnk);
            else
                everR := PutRec(everR, r) || adm := Gaps(HeardRec(r), PutRec(everR, r));
                errs := errs \cup Bad(prot[self], lnk) \cup Lost(self, r.ts);
            end if;
            oi[self] := oi[self] + 1;
            goto OP;
        else
            errs := errs \cup Bad(prot[self], lnk);
            goto RH;
        end if;
    end with;

\* ---------------------------------------------------------------- gc_writes: the records behind kp
KL: \* the kept record's link: frozen, a collection that kept a newer record has it; null, nothing to do
    errs := errs \cup Bad(prot[self], kp)
        \cup (IF fR[kp] THEN {} ELSE Bad(prot[self], nR[kp]))
        \cup (IF cts[kp] > Prog[self][oi[self]].ts /\ ~MutCutPast THEN {"cut"} ELSE {});
    prot[self] := prot[self] \cup Live;
    if fR[kp] \/ nR[kp] = 0 then
        if MutFloorNoCut then floor := Max2(floor, cts[kp]); end if;
        oi[self] := oi[self] + 1;
        goto OP;
    else
        cur := nR[kp] || tk := Max2(tk, cts[kp]);
        if MutFloorLate then goto KC; end if;
    end if;
KF: \* floor.fetch_max(the kept record's commit_ts)
    floor := Max2(floor, cts[kp]);
    if MutFloorLate then
        oi[self] := oi[self] + 1;
        goto OP;
    end if;
KC: \* the kept record's link, compare-exchanged from cur to null: the records behind it are collected
    with g = Latest(absR, Prog[self][oi[self]].ts, TRUE).ts,
         keep = IF MutCutPast THEN g ELSE cts[kp],
         R = IF OnR(kp) THEN {r \in absR : r.ts >= keep} ELSE absR do
        if nR[kp] = cur /\ ~fR[kp] then
            nR[kp] := 0;
            absR := R || adm := Heard(R, absD)
                || cut := [p \in Threads |-> IF ask[p].q = "putw" THEN Max2(cut[p], keep) ELSE cut[p]];
        else
            goto KL;
        end if;
    end with;
KZ: \* cur.next.swap(null, FROZEN)
    nx := nR[cur];
    if ~MutCutOpen then fR[cur] := TRUE || nR[cur] := IF MutKeepLink THEN nR[cur] ELSE 0; end if;
KO: \* release(cur, IN_RECORDS)
    inR[cur] := FALSE;
    if ~inD[cur] \/ MutOneList then
        errs := errs \cup (IF st[cur] = "retired" THEN {"twice"} ELSE {});
        st[cur] := "retired";
    end if;
    if nx # 0 then
        cur := nx;
        goto KZ;
    elsif MutFloorLate then
        goto KF;
    else
        oi[self] := oi[self] + 1;
        goto OP;
    end if;

\* ---------------------------------------------------------------- gc_data: the data behind kp's
GL: \* the kept commit's version is in the data list too: its data link is the one to cut (frozen: the
    \* version left the data list, and a walk finds the place)
    errs := errs \cup Bad(prot[self], kp) \cup (IF fD[kp] THEN {} ELSE Bad(prot[self], nD[kp]));
    prot[self] := prot[self] \cup Live;
    if fD[kp] then
        goto DH;
    elsif nD[kp] = 0 then
        oi[self] := oi[self] + 1;
        goto OP;
    else
        lnk := kp || cur := nD[kp];
    end if;
GC: \* the link that leads to cur, the newest version older than the kept commit's, to null
    with g = IF MutCutPast THEN Latest(absR, Prog[self][oi[self]].ts, TRUE).st ELSE sts[kp],
         ok = IF lnk = 0 THEN hD = cur ELSE nD[lnk] = cur /\ ~fD[lnk],
         D = IF OnD(lnk) THEN {d \in absD : d.st >= g} ELSE absD do
        errs := errs \cup Bad(prot[self], lnk);
        if ok then
            if lnk = 0 then hD := 0; else nD[lnk] := 0; end if;
            absD := D || adm := Heard(absR, D) || ling[self] := DataFrom(cur)
                || cut := [p \in Threads |-> IF ask[p].q = "putd" THEN Max2(cut[p], g) ELSE cut[p]];
        else
            goto DH;
        end if;
    end with;
GF: \* cur.data_next.swap(null, FROZEN)
    nx := nD[cur];
    if ~MutCutOpen then fD[cur] := TRUE || nD[cur] := 0; end if;
GO: \* release(cur, IN_DATA)
    inD[cur] := FALSE;
    if ~inR[cur] \/ MutOneList then
        errs := errs \cup (IF st[cur] = "retired" THEN {"twice"} ELSE {});
        st[cur] := "retired";
    end if;
    if nx # 0 then
        cur := nx;
        goto GF;
    else
        oi[self] := oi[self] + 1;
        goto OP;
    end if;
end process;
end algorithm; *)
\* BEGIN TRANSLATION
VARIABLES st, cts, knd, sts, val, inR, inD, nR, fR, nD, fD, jmp, ja, jb, hR, 
          hD, floor, prot, oi, absR, absD, ask, adm, cut, ling, low, wmax, 
          everR, tk, errs, pc

(* define statement *)
Live == {n \in Nodes : st[n] = "live"}
FreeNodes == {n \in Nodes : st[n] = "free"}
Fresh == IF FreeNodes = {} THEN 0 ELSE CHOOSE n \in FreeNodes : \A m \in FreeNodes : n <= m

Bad(P, n) == IF n # 0 /\ st[n] = "retired" /\ n \notin P THEN {"freed"} ELSE {}
SeqR == Chase(nR, hR, NN + 1)
SeqD == Chase(nD, hD, NN + 1)

DataFrom(n) ==
    {[st |-> sts[m], val |-> val[m]] : m \in {m \in Range(Chase(nD, n, NN + 1)) : ~fD[m]}}

OnR(n) == n = 0 \/ n \in Range(SeqR)
OnD(n) == n = 0 \/ n \in Range(SeqD)
RecOf(n) == [ts |-> cts[n], st |-> sts[n], kind |-> knd[n]]

Heard(R, D) == [p \in Threads |-> IF ask[p].q \in Reading
                                  THEN adm[p] \cup {Answer(ask[p], R, D)} ELSE adm[p]]


HeardRec(r) == [p \in Threads |-> IF ask[p].q \in {"w", "c"} /\ r.ts <= ask[p].at
                                  THEN adm[p] \cup {r} ELSE adm[p]]
HeardVal(s, v) == [p \in Threads |-> IF ask[p].q = "d" /\ ask[p].at = s
                                     THEN adm[p] \cup {v} ELSE adm[p]]

NoCommit(E, b) == Latest(E, b, TRUE) = NoRec

Gaps(A, E) == [p \in Threads |-> IF ask[p].q = "c" /\ NoCommit(E, ask[p].at)
                                 THEN A[p] \cup {Gap} ELSE A[p]]
Lost(p, ts) == IF cut[p] > ts THEN {} ELSE {"lost"}
Lingering(s) == {d.val : d \in {d \in UNION {ling[p] : p \in Threads} : d.st = s}}

Jumps1(n, b, f) == jmp[n] # 0 /\ cts[jmp[n]] > b /\ (cts[jmp[n]] > f \/ MutNoFloor)

Ending(r, n) == IF MutEndAlone THEN <<n>> ELSE <<r, n>>


NewJump(n, f) ==
    IF ~Jumps \/ n = 0 THEN [j |-> 0, a |-> 0, b |-> 0]
    ELSE IF jmp[n] # 0 /\ ja[n] = jb[n] /\ (cts[jmp[n]] > f \/ MutPushNoFloor)
         THEN [j |-> jmp[jmp[n]], a |-> ja[n] + 1, b |-> jb[jmp[n]]]
         ELSE [j |-> n, a |-> 1, b |-> ja[n]]

JumpReads(n, f) == IF n # 0 /\ NewJump(n, f).j # n THEN {n, jmp[n]} ELSE {n}

Left == UNION {{Prog[p][i] : i \in oi[p] .. Len(Prog[p])} : p \in Threads}



MayBegin(o) ==
    Contract =>
        /\ o.op \in {"read", "lw", "lc"} =>
               ~\E q \in Left : q.op = "putw" /\ q.kind # "rb" /\ q.ts <= o.ts
        /\ o.op \in {"gcw", "gcd"} =>
               ~\E q \in Left : q.op \in {"putd", "deld", "putw"} /\ q.st < o.ts


LeftOut(o) == Contract /\ \/ o.op \in {"read", "lw", "lc"} /\ o.ts < wmax
                          \/ o.op \in {"gcw", "gcd"} /\ \E p \in Threads : low[p] < o.ts

VARIABLES me, cur, lnk, nx, kp, fl, lo, sk, fin, pas, sig

vars == << st, cts, knd, sts, val, inR, inD, nR, fR, nD, fD, jmp, ja, jb, hR, 
           hD, floor, prot, oi, absR, absD, ask, adm, cut, ling, low, wmax, 
           everR, tk, errs, pc, me, cur, lnk, nx, kp, fl, lo, sk, fin, pas, 
           sig >>

ProcSet == (Threads)

Init == (* Global variables *)
        /\ st = [n \in Nodes |-> IF n <= NSeed THEN "live" ELSE "free"]
        /\ cts = [n \in Nodes |-> IF n <= NSeed THEN Seed[n].ts ELSE 0]
        /\ knd = [n \in Nodes |-> IF n <= NSeed THEN Seed[n].kind ELSE "none"]
        /\ sts = [n \in Nodes |-> IF n <= NSeed THEN Seed[n].st ELSE 0]
        /\ val = [n \in Nodes |-> IF n <= NSeed THEN Seed[n].val ELSE NONE]
        /\ inR = [n \in Nodes |-> n <= NSeed /\ Seed[n].ts # 0]
        /\ inD = [n \in Nodes |-> n <= NSeed /\ Seed[n].val # NONE]
        /\ nR = [n \in Nodes |-> IF n <= NSeed THEN PrevR(n) ELSE 0]
        /\ fR = [n \in Nodes |-> FALSE]
        /\ nD = [n \in Nodes |-> IF n <= NSeed THEN PrevD(n) ELSE 0]
        /\ fD = [n \in Nodes |-> FALSE]
        /\ jmp = [n \in Nodes |-> IF n <= NSeed THEN SeedJump(n).j ELSE 0]
        /\ ja = [n \in Nodes |-> IF n <= NSeed THEN SeedJump(n).a ELSE 0]
        /\ jb = [n \in Nodes |-> IF n <= NSeed THEN SeedJump(n).b ELSE 0]
        /\ hR = PrevR(NSeed + 1)
        /\ hD = PrevD(NSeed + 1)
        /\ floor = 0
        /\ prot = [p \in Threads |-> {}]
        /\ oi = [p \in Threads |-> 1]
        /\ absR = {[ts |-> Seed[n].ts, st |-> Seed[n].st, kind |-> Seed[n].kind] :
                       n \in {n \in 1 .. NSeed : Seed[n].ts # 0}}
        /\ absD = {[st |-> Seed[n].st, val |-> Seed[n].val] : n \in {n \in 1 .. NSeed : Seed[n].val # NONE}}
        /\ ask = [p \in Threads |-> NoAsk]
        /\ adm = [p \in Threads |-> {}]
        /\ cut = [p \in Threads |-> 0]
        /\ ling = [p \in Threads |-> {}]
        /\ low = [p \in Threads |-> INF]
        /\ wmax = 0
        /\ everR = {[ts |-> Seed[n].ts, st |-> Seed[n].st, kind |-> Seed[n].kind] :
                        n \in {n \in 1 .. NSeed : Seed[n].ts # 0}}
        /\ tk = 0
        /\ errs = {}
        (* Process T *)
        /\ me = [self \in Threads |-> 0]
        /\ cur = [self \in Threads |-> 0]
        /\ lnk = [self \in Threads |-> 0]
        /\ nx = [self \in Threads |-> 0]
        /\ kp = [self \in Threads |-> 0]
        /\ fl = [self \in Threads |-> NONE]
        /\ lo = [self \in Threads |-> 0]
        /\ sk = [self \in Threads |-> 0]
        /\ fin = [self \in Threads |-> 0]
        /\ pas = [self \in Threads |-> 0]
        /\ sig = [self \in Threads |-> <<>>]
        /\ pc = [self \in ProcSet |-> "OP"]

OP(self) == /\ pc[self] = "OP"
            /\ IF oi[self] > Len(Prog[self])
                  THEN /\ /\ cur' = [cur EXCEPT ![self] = 0]
                          /\ fin' = [fin EXCEPT ![self] = 0]
                          /\ fl' = [fl EXCEPT ![self] = NONE]
                          /\ kp' = [kp EXCEPT ![self] = 0]
                          /\ lnk' = [lnk EXCEPT ![self] = 0]
                          /\ lo' = [lo EXCEPT ![self] = 0]
                          /\ me' = [me EXCEPT ![self] = 0]
                          /\ nx' = [nx EXCEPT ![self] = 0]
                          /\ pas' = [pas EXCEPT ![self] = 0]
                          /\ sig' = [sig EXCEPT ![self] = <<>>]
                          /\ sk' = [sk EXCEPT ![self] = 0]
                       /\ /\ adm' = [adm EXCEPT ![self] = {}]
                          /\ ask' = [ask EXCEPT ![self] = NoAsk]
                          /\ cut' = [cut EXCEPT ![self] = 0]
                          /\ ling' = [ling EXCEPT ![self] = {}]
                          /\ low' = [low EXCEPT ![self] = INF]
                          /\ prot' = [prot EXCEPT ![self] = {}]
                       /\ pc' = [pc EXCEPT ![self] = "Done"]
                       /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, oi, 
                                       wmax >>
                  ELSE /\ MayBegin(Prog[self][oi[self]])
                       /\ LET o == Prog[self][oi[self]] IN
                            LET out == LeftOut(o) IN
                              LET new == IF ~out /\ (o.op = "putd" \/ (o.op = "putw" /\ o.kind # "put")) THEN Fresh ELSE 0 IN
                                /\ /\ cur' = [cur EXCEPT ![self] = 0]
                                   /\ fin' = [fin EXCEPT ![self] = 0]
                                   /\ fl' = [fl EXCEPT ![self] = NONE]
                                   /\ kp' = [kp EXCEPT ![self] = 0]
                                   /\ lnk' = [lnk EXCEPT ![self] = 0]
                                   /\ lo' = [lo EXCEPT ![self] = 0]
                                   /\ me' = [me EXCEPT ![self] = new]
                                   /\ nx' = [nx EXCEPT ![self] = 0]
                                   /\ pas' = [pas EXCEPT ![self] = 0]
                                   /\ sig' = [sig EXCEPT ![self] = <<>>]
                                   /\ sk' = [sk EXCEPT ![self] = o.st]
                                /\ /\ adm' = [adm EXCEPT ![self] = IF ~out /\ AskOf(o).q \in Reading
                                                                   THEN {Answer(AskOf(o), absR, absD)}
                                                                            \cup (IF o.op = "getd" THEN Lingering(o.st) ELSE {})
                                                                            \cup (IF AskOf(o).q = "c" /\ NoCommit(everR, o.ts)
                                                                                  THEN {Gap} ELSE {})
                                                                   ELSE {}]
                                   /\ ask' = [ask EXCEPT ![self] = IF out THEN NoAsk ELSE AskOf(o)]
                                   /\ cut' = [cut EXCEPT ![self] = 0]
                                   /\ ling' = [ling EXCEPT ![self] = {}]
                                   /\ low' = [low EXCEPT ![self] = IF ~out /\ o.op \in {"read", "lw", "lc"} THEN o.ts ELSE INF]
                                   /\ prot' = [prot EXCEPT ![self] = {}]
                                   /\ wmax' = (IF ~out /\ o.op \in {"gcw", "gcd"} THEN Max2(wmax, o.ts) ELSE wmax)
                                /\ IF new # 0
                                      THEN /\ /\ cts' = [cts EXCEPT ![new] = IF o.op = "putw" THEN o.ts ELSE 0]
                                              /\ inD' = [inD EXCEPT ![new] = (o.op = "putd")]
                                              /\ inR' = [inR EXCEPT ![new] = (o.op = "putw")]
                                              /\ knd' = [knd EXCEPT ![new] = o.kind]
                                              /\ st' = [st EXCEPT ![new] = "live"]
                                              /\ sts' = [sts EXCEPT ![new] = o.st]
                                              /\ val' = [val EXCEPT ![new] = o.val]
                                      ELSE /\ TRUE
                                           /\ UNCHANGED << st, cts, knd, sts, 
                                                           val, inR, inD >>
                                /\ IF out
                                      THEN /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                                           /\ pc' = [pc EXCEPT ![self] = "OP"]
                                      ELSE /\ IF o.op \in {"putd", "deld", "getd"}
                                                 THEN /\ pc' = [pc EXCEPT ![self] = "DH"]
                                                 ELSE /\ IF o.op = "putw" /\ o.kind = "put"
                                                            THEN /\ pc' = [pc EXCEPT ![self] = "WC"]
                                                            ELSE /\ pc' = [pc EXCEPT ![self] = "RH"]
                                           /\ oi' = oi
            /\ UNCHANGED << nR, fR, nD, fD, jmp, ja, jb, hR, hD, floor, absR, 
                            absD, everR, tk, errs >>

DH(self) == /\ pc[self] = "DH"
            /\ /\ cur' = [cur EXCEPT ![self] = hD]
               /\ lnk' = [lnk EXCEPT ![self] = 0]
            /\ errs' = (errs \cup Bad(prot[self], hD))
            /\ prot' = [prot EXCEPT ![self] = prot[self] \cup Live]
            /\ IF Prog[self][oi[self]].op = "getd" /\ fin[self] = 0 /\ hD # 0 /\ sts[hD] > sk[self]
                  THEN /\ pc' = [pc EXCEPT ![self] = "RH"]
                  ELSE /\ pc' = [pc EXCEPT ![self] = "DN"]
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, nD, fD, 
                            jmp, ja, jb, hR, hD, floor, oi, absR, absD, ask, 
                            adm, cut, ling, low, wmax, everR, tk, me, nx, kp, 
                            fl, lo, sk, fin, pas, sig >>

DN(self) == /\ pc[self] = "DN"
            /\ LET o == Prog[self][oi[self]] IN
                 LET t == IF cur[self] = 0 THEN 0 ELSE nD[cur[self]] IN
                   LET z == cur[self] # 0 /\ fD[cur[self]] IN
                     LET hit == cur[self] # 0 /\ sts[cur[self]] = sk[self] IN
                       /\ IF cur[self] # 0
                             THEN /\ prot' = [prot EXCEPT ![self] = prot[self] \cup Live]
                             ELSE /\ TRUE
                                  /\ prot' = prot
                       /\ nx' = [nx EXCEPT ![self] = t]
                       /\ IF z
                             THEN /\ errs' = (errs \cup Bad(prot'[self], cur[self]))
                                  /\ IF MutWaitFrozen
                                        THEN /\ pc' = [pc EXCEPT ![self] = "DH"]
                                        ELSE /\ pc' = [pc EXCEPT ![self] = "DU"]
                                  /\ UNCHANGED << oi, cur, lnk >>
                             ELSE /\ IF cur[self] # 0 /\ sts[cur[self]] > sk[self]
                                        THEN /\ errs' = (errs \cup Bad(prot'[self], cur[self]) \cup Bad(prot'[self], t))
                                             /\ /\ cur' = [cur EXCEPT ![self] = t]
                                                /\ lnk' = [lnk EXCEPT ![self] = cur[self]]
                                             /\ pc' = [pc EXCEPT ![self] = "DN"]
                                             /\ oi' = oi
                                        ELSE /\ IF o.op \in {"getd", "read"}
                                                   THEN /\ errs' = (    errs \cup Bad(prot'[self], cur[self])
                                                                    \cup (IF (IF hit THEN val[cur[self]] ELSE NONE) \in adm[self] THEN {} ELSE {"wrong"})
                                                                    \cup (IF ~hit /\ Contract /\ o.op = "read" THEN {"gone"} ELSE {}))
                                                        /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                                                        /\ pc' = [pc EXCEPT ![self] = "OP"]
                                                   ELSE /\ IF fin[self] # 0
                                                              THEN /\ errs' = (errs \cup Bad(prot'[self], cur[self]))
                                                                   /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                                                                   /\ pc' = [pc EXCEPT ![self] = "OP"]
                                                              ELSE /\ IF o.op = "putd"
                                                                         THEN /\ errs' = (errs \cup Bad(prot'[self], cur[self]))
                                                                              /\ IF hit /\ ~MutTwoSteps
                                                                                    THEN /\ pc' = [pc EXCEPT ![self] = "DR"]
                                                                                    ELSE /\ pc' = [pc EXCEPT ![self] = "DI"]
                                                                              /\ oi' = oi
                                                                         ELSE /\ IF o.op = "deld" /\ hit
                                                                                    THEN /\ errs' = (errs \cup Bad(prot'[self], cur[self]))
                                                                                         /\ pc' = [pc EXCEPT ![self] = "DX"]
                                                                                         /\ oi' = oi
                                                                                    ELSE /\ IF o.op = "gcd" /\ cur[self] # 0
                                                                                               THEN /\ errs' = (errs \cup Bad(prot'[self], cur[self]))
                                                                                                    /\ pc' = [pc EXCEPT ![self] = "GC"]
                                                                                                    /\ oi' = oi
                                                                                               ELSE /\ errs' = (errs \cup Bad(prot'[self], cur[self]))
                                                                                                    /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                                                                                                    /\ pc' = [pc EXCEPT ![self] = "OP"]
                                             /\ UNCHANGED << cur, lnk >>
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, nD, fD, 
                            jmp, ja, jb, hR, hD, floor, absR, absD, ask, adm, 
                            cut, ling, low, wmax, everR, tk, me, kp, fl, lo, 
                            sk, fin, pas, sig >>

DU(self) == /\ pc[self] = "DU"
            /\ LET ok == IF lnk[self] = 0 THEN hD = cur[self] ELSE nD[lnk[self]] = cur[self] /\ (~fD[lnk[self]] \/ MutIgnoreFlag) IN
                 /\ errs' = (errs \cup Bad(prot[self], lnk[self]))
                 /\ IF ok
                       THEN /\ IF lnk[self] = 0
                                  THEN /\ hD' = nx[self]
                                       /\ nD' = nD
                                  ELSE /\ nD' = [nD EXCEPT ![lnk[self]] = nx[self]]
                                       /\ hD' = hD
                            /\ IF MutEarlyRetire /\ fin[self] = 1
                                  THEN /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                                       /\ pc' = [pc EXCEPT ![self] = "OP"]
                                  ELSE /\ pc' = [pc EXCEPT ![self] = "DO"]
                                       /\ oi' = oi
                            /\ fin' = fin
                       ELSE /\ IF fin[self] = 1 /\ (MutNoFinish \/ MutEarlyRetire)
                                  THEN /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                                       /\ pc' = [pc EXCEPT ![self] = "OP"]
                                       /\ fin' = fin
                                  ELSE /\ fin' = [fin EXCEPT ![self] = IF fin[self] = 1 THEN 2 ELSE fin[self]]
                                       /\ pc' = [pc EXCEPT ![self] = "DH"]
                                       /\ oi' = oi
                            /\ UNCHANGED << nD, hD >>
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, fD, jmp, 
                            ja, jb, hR, floor, prot, absR, absD, ask, adm, cut, 
                            ling, low, wmax, everR, tk, me, cur, lnk, nx, kp, 
                            fl, lo, sk, pas, sig >>

DO(self) == /\ pc[self] = "DO"
            /\ inD' = [inD EXCEPT ![cur[self]] = FALSE]
            /\ IF ~inR[cur[self]] \/ MutOneList
                  THEN /\ errs' = (errs \cup (IF st[cur[self]] = "retired" THEN {"twice"} ELSE {}))
                       /\ st' = [st EXCEPT ![cur[self]] = "retired"]
                  ELSE /\ TRUE
                       /\ UNCHANGED << st, errs >>
            /\ IF MutEarlyRetire /\ fin[self] = 1
                  THEN /\ pc' = [pc EXCEPT ![self] = "DU"]
                       /\ UNCHANGED << oi, cur >>
                  ELSE /\ IF fin[self] = 1
                             THEN /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                                  /\ pc' = [pc EXCEPT ![self] = "OP"]
                                  /\ cur' = cur
                             ELSE /\ cur' = [cur EXCEPT ![self] = nx[self]]
                                  /\ pc' = [pc EXCEPT ![self] = "DN"]
                                  /\ oi' = oi
            /\ UNCHANGED << cts, knd, sts, val, inR, nR, fR, nD, fD, jmp, ja, 
                            jb, hR, hD, floor, prot, absR, absD, ask, adm, cut, 
                            ling, low, wmax, everR, tk, me, lnk, nx, kp, fl, 
                            lo, sk, fin, pas, sig >>

DI(self) == /\ pc[self] = "DI"
            /\ LET s == Prog[self][oi[self]].st IN
                 LET v == Prog[self][oi[self]].val IN
                   LET ok == IF lnk[self] = 0 THEN hD = cur[self] ELSE nD[lnk[self]] = cur[self] /\ (~fD[lnk[self]] \/ MutIgnoreFlag) IN
                     IF ok
                        THEN /\ IF lnk[self] = 0
                                   THEN /\ /\ hD' = me[self]
                                           /\ nD' = [nD EXCEPT ![me[self]] = cur[self]]
                                   ELSE /\ nD' = [nD EXCEPT ![me[self]] = cur[self],
                                                            ![lnk[self]] = me[self]]
                                        /\ hD' = hD
                             /\ IF OnD(lnk[self])
                                   THEN /\ /\ absD' = PutData(absD, s, v)
                                           /\ adm' = Heard(absR, PutData(absD, s, v))
                                        /\ errs' = (errs \cup Bad(prot[self], lnk[self]))
                                   ELSE /\ adm' = HeardVal(s, v)
                                        /\ errs' = (errs \cup Bad(prot[self], lnk[self]) \cup Lost(self, s))
                                        /\ absD' = absD
                             /\ IF MutTwoSteps /\ cur[self] # 0 /\ sts[cur[self]] = s
                                   THEN /\ lnk' = [lnk EXCEPT ![self] = me[self]]
                                        /\ pc' = [pc EXCEPT ![self] = "DT"]
                                        /\ oi' = oi
                                   ELSE /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                                        /\ pc' = [pc EXCEPT ![self] = "OP"]
                                        /\ lnk' = lnk
                        ELSE /\ errs' = (errs \cup Bad(prot[self], lnk[self]))
                             /\ pc' = [pc EXCEPT ![self] = "DH"]
                             /\ UNCHANGED << nD, hD, oi, absD, adm, lnk >>
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, fD, jmp, 
                            ja, jb, hR, floor, prot, absR, ask, cut, ling, low, 
                            wmax, everR, tk, me, cur, nx, kp, fl, lo, sk, fin, 
                            pas, sig >>

DT(self) == /\ pc[self] = "DT"
            /\ IF ~fD[cur[self]]
                  THEN /\ /\ fD' = [fD EXCEPT ![cur[self]] = TRUE]
                          /\ nx' = [nx EXCEPT ![self] = nD[cur[self]]]
                       /\ fin' = [fin EXCEPT ![self] = 1]
                       /\ pc' = [pc EXCEPT ![self] = "DU"]
                       /\ oi' = oi
                  ELSE /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                       /\ pc' = [pc EXCEPT ![self] = "OP"]
                       /\ UNCHANGED << fD, nx, fin >>
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, nD, jmp, 
                            ja, jb, hR, hD, floor, prot, absR, absD, ask, adm, 
                            cut, ling, low, wmax, everR, tk, errs, me, cur, 
                            lnk, kp, fl, lo, sk, pas, sig >>

DR(self) == /\ pc[self] = "DR"
            /\ LET s == Prog[self][oi[self]].st IN
                 LET v == Prog[self][oi[self]].val IN
                   /\ errs' = (    errs \cup Bad(prot[self], cur[self])
                               \cup (IF nD[cur[self]] = nx[self] /\ ~fD[cur[self]] /\ ~OnD(cur[self]) THEN Lost(self, s) ELSE {}))
                   /\ IF nD[cur[self]] = nx[self] /\ ~fD[cur[self]]
                         THEN /\ /\ fD' = [fD EXCEPT ![cur[self]] = TRUE]
                                 /\ nD' = [nD EXCEPT ![cur[self]] = me[self],
                                                     ![me[self]] = nx[self]]
                              /\ IF OnD(cur[self])
                                    THEN /\ /\ absD' = PutData(absD, s, v)
                                            /\ adm' = Heard(absR, PutData(absD, s, v))
                                    ELSE /\ adm' = HeardVal(s, v)
                                         /\ absD' = absD
                              /\ nx' = [nx EXCEPT ![self] = me[self]]
                              /\ fin' = [fin EXCEPT ![self] = 1]
                              /\ pc' = [pc EXCEPT ![self] = "DU"]
                         ELSE /\ pc' = [pc EXCEPT ![self] = "DH"]
                              /\ UNCHANGED << nD, fD, absD, adm, nx, fin >>
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, jmp, ja, 
                            jb, hR, hD, floor, prot, oi, absR, ask, cut, ling, 
                            low, wmax, everR, tk, me, cur, lnk, kp, fl, lo, sk, 
                            pas, sig >>

DX(self) == /\ pc[self] = "DX"
            /\ LET s == Prog[self][oi[self]].st IN
                 /\ errs' = (errs \cup Bad(prot[self], cur[self]))
                 /\ IF MutNoFreeze \/ (nD[cur[self]] = nx[self] /\ ~fD[cur[self]])
                       THEN /\ IF ~MutNoFreeze
                                  THEN /\ fD' = [fD EXCEPT ![cur[self]] = TRUE]
                                  ELSE /\ TRUE
                                       /\ fD' = fD
                            /\ IF OnD(cur[self])
                                  THEN /\ /\ absD' = {d \in absD : d.st # s}
                                          /\ adm' = Heard(absR, {d \in absD : d.st # s})
                                  ELSE /\ TRUE
                                       /\ UNCHANGED << absD, adm >>
                            /\ fin' = [fin EXCEPT ![self] = 1]
                            /\ IF MutEarlyRetire
                                  THEN /\ pc' = [pc EXCEPT ![self] = "DO"]
                                  ELSE /\ pc' = [pc EXCEPT ![self] = "DU"]
                       ELSE /\ pc' = [pc EXCEPT ![self] = "DH"]
                            /\ UNCHANGED << fD, absD, adm, fin >>
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, nD, jmp, 
                            ja, jb, hR, hD, floor, prot, oi, absR, ask, cut, 
                            ling, low, wmax, everR, tk, me, cur, lnk, nx, kp, 
                            fl, lo, sk, pas, sig >>

RH(self) == /\ pc[self] = "RH"
            /\ /\ cur' = [cur EXCEPT ![self] = hR]
               /\ fl' = [fl EXCEPT ![self] = IF MutFloorKept THEN fl[self] ELSE NONE]
               /\ lnk' = [lnk EXCEPT ![self] = 0]
               /\ lo' = [lo EXCEPT ![self] = IF Prog[self][oi[self]].op = "getd" THEN sk[self]
                                             ELSE IF MutCutPast /\ Prog[self][oi[self]].op \in {"gcw", "gcd"} THEN INF
                                             ELSE Prog[self][oi[self]].ts]
               /\ pas' = [pas EXCEPT ![self] = 0]
            /\ errs' = (errs \cup Bad(prot[self], hR))
            /\ prot' = [prot EXCEPT ![self] = prot[self] \cup Live]
            /\ pc' = [pc EXCEPT ![self] = "RN"]
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, nD, fD, 
                            jmp, ja, jb, hR, hD, floor, oi, absR, absD, ask, 
                            adm, cut, ling, low, wmax, everR, tk, me, nx, kp, 
                            sk, fin, sig >>

RN(self) == /\ pc[self] = "RN"
            /\ LET o == Prog[self][oi[self]] IN
                 LET rb == cur[self] # 0 /\ cts[cur[self]] <= lo[self] /\ knd[cur[self]] = "rb" /\ o.op \in {"lc", "read", "gcw", "gcd"} IN
                   LET b == IF rb THEN (IF MutRbOne THEN lo[self] ELSE cts[cur[self]] - 1) ELSE lo[self] IN
                     IF cur[self] = 0 \/ (cts[cur[self]] <= lo[self] /\ ~rb)
                        THEN /\ IF o.op = "putw"
                                   THEN /\ IF lnk[self] # 0
                                              THEN /\ pc' = [pc EXCEPT ![self] = "WI"]
                                              ELSE /\ IF Jumps /\ cur[self] # 0 /\ jmp[cur[self]] # 0 /\ ja[cur[self]] = jb[cur[self]] /\ fl[self] = NONE
                                                         THEN /\ pc' = [pc EXCEPT ![self] = "WF"]
                                                         ELSE /\ pc' = [pc EXCEPT ![self] = "WP"]
                                        /\ UNCHANGED << oi, ask, adm, errs, 
                                                        cur, kp, sk, fin, sig >>
                                   ELSE /\ IF o.op \in {"gcw", "gcd"}
                                              THEN /\ IF cur[self] = 0
                                                         THEN /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                                                              /\ pc' = [pc EXCEPT ![self] = "OP"]
                                                              /\ UNCHANGED << kp, 
                                                                              sk >>
                                                         ELSE /\ /\ kp' = [kp EXCEPT ![self] = cur[self]]
                                                                 /\ sk' = [sk EXCEPT ![self] = sts[cur[self]] - 1]
                                                              /\ IF o.op = "gcw"
                                                                    THEN /\ pc' = [pc EXCEPT ![self] = "KL"]
                                                                    ELSE /\ IF val[cur[self]] # NONE
                                                                               THEN /\ pc' = [pc EXCEPT ![self] = "GL"]
                                                                               ELSE /\ pc' = [pc EXCEPT ![self] = "DH"]
                                                              /\ oi' = oi
                                                   /\ UNCHANGED << ask, adm, 
                                                                   errs, cur, 
                                                                   fin, sig >>
                                              ELSE /\ IF o.op = "getd"
                                                         THEN /\ IF lnk[self] # 0 /\ sts[lnk[self]] = sk[self] /\ val[lnk[self]] # NONE
                                                                    THEN /\ cur' = [cur EXCEPT ![self] = lnk[self]]
                                                                         /\ pc' = [pc EXCEPT ![self] = "RV"]
                                                                         /\ fin' = fin
                                                                    ELSE /\ fin' = [fin EXCEPT ![self] = 2]
                                                                         /\ pc' = [pc EXCEPT ![self] = "DH"]
                                                                         /\ cur' = cur
                                                              /\ UNCHANGED << oi, 
                                                                              ask, 
                                                                              adm, 
                                                                              errs, 
                                                                              sk, 
                                                                              sig >>
                                                         ELSE /\ IF pas[self] # 0 /\ Ending(pas[self], cur[self]) # sig[self] /\ ~MutOnePass
                                                                    THEN /\ sig' = [sig EXCEPT ![self] = Ending(pas[self], cur[self])]
                                                                         /\ pc' = [pc EXCEPT ![self] = "RH"]
                                                                         /\ UNCHANGED << oi, 
                                                                                         ask, 
                                                                                         adm, 
                                                                                         errs, 
                                                                                         sk >>
                                                                    ELSE /\ IF o.op = "read" /\ cur[self] = 0
                                                                               THEN /\ pc' = [pc EXCEPT ![self] = "RC"]
                                                                                    /\ UNCHANGED << oi, 
                                                                                                    ask, 
                                                                                                    adm, 
                                                                                                    errs, 
                                                                                                    sk >>
                                                                               ELSE /\ errs' = (errs \cup (IF (IF cur[self] = 0 THEN NoRec ELSE RecOf(cur[self])) \in adm[self]
                                                                                                           THEN {} ELSE {"wrong"}))
                                                                                    /\ IF o.op = "read" /\ cur[self] # 0 /\ knd[cur[self]] = "put"
                                                                                          THEN /\ /\ adm' = [adm EXCEPT ![self] = {DataAt(absD, sts[cur[self]])} \cup Lingering(sts[cur[self]])]
                                                                                                  /\ ask' = [ask EXCEPT ![self] = [q |-> "d", at |-> sts[cur[self]]]]
                                                                                               /\ sk' = [sk EXCEPT ![self] = sts[cur[self]]]
                                                                                               /\ pc' = [pc EXCEPT ![self] = "RV"]
                                                                                               /\ oi' = oi
                                                                                          ELSE /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                                                                                               /\ pc' = [pc EXCEPT ![self] = "OP"]
                                                                                               /\ UNCHANGED << ask, 
                                                                                                               adm, 
                                                                                                               sk >>
                                                                         /\ sig' = sig
                                                              /\ UNCHANGED << cur, 
                                                                              fin >>
                                                   /\ kp' = kp
                             /\ UNCHANGED << prot, lnk, lo, pas >>
                        ELSE /\ IF Jumps /\ fl[self] = NONE /\ (~rb \/ MutRbJump) /\ Jumps1(cur[self], b, 0)
                                   THEN /\ pc' = [pc EXCEPT ![self] = "RF"]
                                        /\ UNCHANGED << prot, errs, cur, lnk, 
                                                        lo, pas >>
                                   ELSE /\ IF (~rb \/ MutRbJump) /\ Jumps1(cur[self], b, fl[self])
                                              THEN /\ errs' = (errs \cup Bad(prot[self], jmp[cur[self]]))
                                                   /\ /\ cur' = [cur EXCEPT ![self] = jmp[cur[self]]]
                                                      /\ lo' = [lo EXCEPT ![self] = b]
                                                   /\ pc' = [pc EXCEPT ![self] = "RN"]
                                                   /\ UNCHANGED << prot, lnk, 
                                                                   pas >>
                                              ELSE /\ errs' = (    errs \cup Bad(prot[self], cur[self]) \cup Bad(prot[self], nR[cur[self]])
                                                               \cup (IF fR[cur[self]] /\ Contract /\ o.op \in {"lw", "lc", "read"} THEN {"behind"} ELSE {}))
                                                   /\ prot' = [prot EXCEPT ![self] = prot[self] \cup Live]
                                                   /\ pas' = [pas EXCEPT ![self] = IF rb THEN cur[self] ELSE pas[self]]
                                                   /\ /\ cur' = [cur EXCEPT ![self] = nR[cur[self]]]
                                                      /\ lnk' = [lnk EXCEPT ![self] = cur[self]]
                                                      /\ lo' = [lo EXCEPT ![self] = b]
                                                   /\ pc' = [pc EXCEPT ![self] = "RN"]
                             /\ UNCHANGED << oi, ask, adm, kp, sk, fin, sig >>
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, nD, fD, 
                            jmp, ja, jb, hR, hD, floor, absR, absD, cut, ling, 
                            low, wmax, everR, tk, me, nx, fl >>

RF(self) == /\ pc[self] = "RF"
            /\ fl' = [fl EXCEPT ![self] = floor]
            /\ pc' = [pc EXCEPT ![self] = "RN"]
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, nD, fD, 
                            jmp, ja, jb, hR, hD, floor, prot, oi, absR, absD, 
                            ask, adm, cut, ling, low, wmax, everR, tk, errs, 
                            me, cur, lnk, nx, kp, lo, sk, fin, pas, sig >>

RC(self) == /\ pc[self] = "RC"
            /\ LET f == IF MutFloorOfWalk /\ fl[self] # NONE THEN fl[self] ELSE floor IN
                 errs' = (    errs \cup Bad(prot[self], pas[self])
                          \cup (IF f # 0 /\ ~MutNoneAnyFloor
                                THEN (IF tk # 0 THEN {} ELSE {"alarm"})
                                ELSE (IF Gap \in adm[self] THEN {} ELSE {"silent"})))
            /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
            /\ pc' = [pc EXCEPT ![self] = "OP"]
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, nD, fD, 
                            jmp, ja, jb, hR, hD, floor, prot, absR, absD, ask, 
                            adm, cut, ling, low, wmax, everR, tk, me, cur, lnk, 
                            nx, kp, fl, lo, sk, fin, pas, sig >>

RV(self) == /\ pc[self] = "RV"
            /\ IF val[cur[self]] # NONE /\ (~fD[cur[self]] \/ MutValue)
                  THEN /\ errs' = (    errs \cup Bad(prot[self], cur[self])
                                   \cup (IF val[cur[self]] \in adm[self] THEN {} ELSE {"wrong"}))
                       /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                       /\ pc' = [pc EXCEPT ![self] = "OP"]
                       /\ fin' = fin
                  ELSE /\ errs' = (errs \cup Bad(prot[self], cur[self]))
                       /\ fin' = [fin EXCEPT ![self] = 2]
                       /\ pc' = [pc EXCEPT ![self] = "DH"]
                       /\ oi' = oi
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, nD, fD, 
                            jmp, ja, jb, hR, hD, floor, prot, absR, absD, ask, 
                            adm, cut, ling, low, wmax, everR, tk, me, cur, lnk, 
                            nx, kp, fl, lo, sk, pas, sig >>

WC(self) == /\ pc[self] = "WC"
            /\ errs' = (errs \cup Bad(prot[self], hD))
            /\ prot' = [prot EXCEPT ![self] = prot[self] \cup Live]
            /\ IF hD # 0 /\ sts[hD] = sk[self]
                  THEN /\ cur' = [cur EXCEPT ![self] = hD]
                       /\ pc' = [pc EXCEPT ![self] = "WS"]
                       /\ UNCHANGED << st, cts, knd, sts, inR, me >>
                  ELSE /\ LET o == Prog[self][oi[self]] IN
                            LET new == Fresh IN
                              /\ me' = [me EXCEPT ![self] = new]
                              /\ /\ cts' = [cts EXCEPT ![new] = o.ts]
                                 /\ inR' = [inR EXCEPT ![new] = TRUE]
                                 /\ knd' = [knd EXCEPT ![new] = o.kind]
                                 /\ st' = [st EXCEPT ![new] = "live"]
                                 /\ sts' = [sts EXCEPT ![new] = o.st]
                       /\ pc' = [pc EXCEPT ![self] = "RH"]
                       /\ cur' = cur
            /\ UNCHANGED << val, inD, nR, fR, nD, fD, jmp, ja, jb, hR, hD, 
                            floor, oi, absR, absD, ask, adm, cut, ling, low, 
                            wmax, everR, tk, lnk, nx, kp, fl, lo, sk, fin, pas, 
                            sig >>

WS(self) == /\ pc[self] = "WS"
            /\ errs' = (errs \cup Bad(prot[self], cur[self]))
            /\ LET o == Prog[self][oi[self]] IN
                 LET new == Fresh IN
                   IF (inD[cur[self]] /\ ~inR[cur[self]] /\ (knd[cur[self]] = "none" \/ MutClaimAgain)) \/ MutClaimAny
                      THEN /\ /\ cts' = [cts EXCEPT ![cur[self]] = o.ts]
                              /\ inR' = [inR EXCEPT ![cur[self]] = TRUE]
                              /\ knd' = [knd EXCEPT ![cur[self]] = o.kind]
                           /\ me' = [me EXCEPT ![self] = cur[self]]
                           /\ UNCHANGED << st, sts >>
                      ELSE /\ me' = [me EXCEPT ![self] = new]
                           /\ /\ cts' = [cts EXCEPT ![new] = o.ts]
                              /\ inR' = [inR EXCEPT ![new] = TRUE]
                              /\ knd' = [knd EXCEPT ![new] = o.kind]
                              /\ st' = [st EXCEPT ![new] = "live"]
                              /\ sts' = [sts EXCEPT ![new] = o.st]
            /\ pc' = [pc EXCEPT ![self] = "RH"]
            /\ UNCHANGED << val, inD, nR, fR, nD, fD, jmp, ja, jb, hR, hD, 
                            floor, prot, oi, absR, absD, ask, adm, cut, ling, 
                            low, wmax, everR, tk, cur, lnk, nx, kp, fl, lo, sk, 
                            fin, pas, sig >>

WF(self) == /\ pc[self] = "WF"
            /\ fl' = [fl EXCEPT ![self] = floor]
            /\ pc' = [pc EXCEPT ![self] = "WP"]
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, nD, fD, 
                            jmp, ja, jb, hR, hD, floor, prot, oi, absR, absD, 
                            ask, adm, cut, ling, low, wmax, everR, tk, errs, 
                            me, cur, lnk, nx, kp, lo, sk, fin, pas, sig >>

WP(self) == /\ pc[self] = "WP"
            /\ LET r == RecOf(me[self]) IN
                 LET J == NewJump(cur[self], fl[self]) IN
                   IF hR = cur[self]
                      THEN /\ errs' = (errs \cup UNION {Bad(prot[self], n) : n \in JumpReads(cur[self], fl[self])})
                           /\ /\ fR' = [fR EXCEPT ![me[self]] = FALSE]
                              /\ hR' = me[self]
                              /\ ja' = [ja EXCEPT ![me[self]] = J.a]
                              /\ jb' = [jb EXCEPT ![me[self]] = J.b]
                              /\ jmp' = [jmp EXCEPT ![me[self]] = J.j]
                              /\ nR' = [nR EXCEPT ![me[self]] = cur[self]]
                           /\ /\ absR' = PutRec(absR, r)
                              /\ adm' = Gaps(Heard(PutRec(absR, r), absD), PutRec(everR, r))
                              /\ everR' = PutRec(everR, r)
                           /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                           /\ pc' = [pc EXCEPT ![self] = "OP"]
                      ELSE /\ pc' = [pc EXCEPT ![self] = "RH"]
                           /\ UNCHANGED << nR, fR, jmp, ja, jb, hR, oi, absR, 
                                           adm, everR, errs >>
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nD, fD, hD, 
                            floor, prot, absD, ask, cut, ling, low, wmax, tk, 
                            me, cur, lnk, nx, kp, fl, lo, sk, fin, pas, sig >>

WI(self) == /\ pc[self] = "WI"
            /\ LET r == RecOf(me[self]) IN
                 IF nR[lnk[self]] = cur[self] /\ (~fR[lnk[self]] \/ MutIgnoreFlag)
                    THEN /\ /\ fR' = [fR EXCEPT ![me[self]] = FALSE]
                            /\ nR' = [nR EXCEPT ![me[self]] = cur[self],
                                                ![lnk[self]] = me[self]]
                         /\ IF OnR(lnk[self])
                               THEN /\ /\ absR' = PutRec(absR, r)
                                       /\ adm' = Gaps(Heard(PutRec(absR, r), absD), PutRec(everR, r))
                                       /\ everR' = PutRec(everR, r)
                                    /\ errs' = (errs \cup Bad(prot[self], lnk[self]))
                               ELSE /\ /\ adm' = Gaps(HeardRec(r), PutRec(everR, r))
                                       /\ everR' = PutRec(everR, r)
                                    /\ errs' = (errs \cup Bad(prot[self], lnk[self]) \cup Lost(self, r.ts))
                                    /\ absR' = absR
                         /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                         /\ pc' = [pc EXCEPT ![self] = "OP"]
                    ELSE /\ errs' = (errs \cup Bad(prot[self], lnk[self]))
                         /\ pc' = [pc EXCEPT ![self] = "RH"]
                         /\ UNCHANGED << nR, fR, oi, absR, adm, everR >>
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nD, fD, jmp, ja, 
                            jb, hR, hD, floor, prot, absD, ask, cut, ling, low, 
                            wmax, tk, me, cur, lnk, nx, kp, fl, lo, sk, fin, 
                            pas, sig >>

KL(self) == /\ pc[self] = "KL"
            /\ errs' = (    errs \cup Bad(prot[self], kp[self])
                        \cup (IF fR[kp[self]] THEN {} ELSE Bad(prot[self], nR[kp[self]]))
                        \cup (IF cts[kp[self]] > Prog[self][oi[self]].ts /\ ~MutCutPast THEN {"cut"} ELSE {}))
            /\ prot' = [prot EXCEPT ![self] = prot[self] \cup Live]
            /\ IF fR[kp[self]] \/ nR[kp[self]] = 0
                  THEN /\ IF MutFloorNoCut
                             THEN /\ floor' = Max2(floor, cts[kp[self]])
                             ELSE /\ TRUE
                                  /\ floor' = floor
                       /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                       /\ pc' = [pc EXCEPT ![self] = "OP"]
                       /\ UNCHANGED << tk, cur >>
                  ELSE /\ /\ cur' = [cur EXCEPT ![self] = nR[kp[self]]]
                          /\ tk' = Max2(tk, cts[kp[self]])
                       /\ IF MutFloorLate
                             THEN /\ pc' = [pc EXCEPT ![self] = "KC"]
                             ELSE /\ pc' = [pc EXCEPT ![self] = "KF"]
                       /\ UNCHANGED << floor, oi >>
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, nD, fD, 
                            jmp, ja, jb, hR, hD, absR, absD, ask, adm, cut, 
                            ling, low, wmax, everR, me, lnk, nx, kp, fl, lo, 
                            sk, fin, pas, sig >>

KF(self) == /\ pc[self] = "KF"
            /\ floor' = Max2(floor, cts[kp[self]])
            /\ IF MutFloorLate
                  THEN /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                       /\ pc' = [pc EXCEPT ![self] = "OP"]
                  ELSE /\ pc' = [pc EXCEPT ![self] = "KC"]
                       /\ oi' = oi
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, nD, fD, 
                            jmp, ja, jb, hR, hD, prot, absR, absD, ask, adm, 
                            cut, ling, low, wmax, everR, tk, errs, me, cur, 
                            lnk, nx, kp, fl, lo, sk, fin, pas, sig >>

KC(self) == /\ pc[self] = "KC"
            /\ LET g == Latest(absR, Prog[self][oi[self]].ts, TRUE).ts IN
                 LET keep == IF MutCutPast THEN g ELSE cts[kp[self]] IN
                   LET R == IF OnR(kp[self]) THEN {r \in absR : r.ts >= keep} ELSE absR IN
                     IF nR[kp[self]] = cur[self] /\ ~fR[kp[self]]
                        THEN /\ nR' = [nR EXCEPT ![kp[self]] = 0]
                             /\ /\ absR' = R
                                /\ adm' = Heard(R, absD)
                                /\ cut' = [p \in Threads |-> IF ask[p].q = "putw" THEN Max2(cut[p], keep) ELSE cut[p]]
                             /\ pc' = [pc EXCEPT ![self] = "KZ"]
                        ELSE /\ pc' = [pc EXCEPT ![self] = "KL"]
                             /\ UNCHANGED << nR, absR, adm, cut >>
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, fR, nD, fD, jmp, 
                            ja, jb, hR, hD, floor, prot, oi, absD, ask, ling, 
                            low, wmax, everR, tk, errs, me, cur, lnk, nx, kp, 
                            fl, lo, sk, fin, pas, sig >>

KZ(self) == /\ pc[self] = "KZ"
            /\ nx' = [nx EXCEPT ![self] = nR[cur[self]]]
            /\ IF ~MutCutOpen
                  THEN /\ /\ fR' = [fR EXCEPT ![cur[self]] = TRUE]
                          /\ nR' = [nR EXCEPT ![cur[self]] = IF MutKeepLink THEN nR[cur[self]] ELSE 0]
                  ELSE /\ TRUE
                       /\ UNCHANGED << nR, fR >>
            /\ pc' = [pc EXCEPT ![self] = "KO"]
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nD, fD, jmp, ja, 
                            jb, hR, hD, floor, prot, oi, absR, absD, ask, adm, 
                            cut, ling, low, wmax, everR, tk, errs, me, cur, 
                            lnk, kp, fl, lo, sk, fin, pas, sig >>

KO(self) == /\ pc[self] = "KO"
            /\ inR' = [inR EXCEPT ![cur[self]] = FALSE]
            /\ IF ~inD[cur[self]] \/ MutOneList
                  THEN /\ errs' = (errs \cup (IF st[cur[self]] = "retired" THEN {"twice"} ELSE {}))
                       /\ st' = [st EXCEPT ![cur[self]] = "retired"]
                  ELSE /\ TRUE
                       /\ UNCHANGED << st, errs >>
            /\ IF nx[self] # 0
                  THEN /\ cur' = [cur EXCEPT ![self] = nx[self]]
                       /\ pc' = [pc EXCEPT ![self] = "KZ"]
                       /\ oi' = oi
                  ELSE /\ IF MutFloorLate
                             THEN /\ pc' = [pc EXCEPT ![self] = "KF"]
                                  /\ oi' = oi
                             ELSE /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                                  /\ pc' = [pc EXCEPT ![self] = "OP"]
                       /\ cur' = cur
            /\ UNCHANGED << cts, knd, sts, val, inD, nR, fR, nD, fD, jmp, ja, 
                            jb, hR, hD, floor, prot, absR, absD, ask, adm, cut, 
                            ling, low, wmax, everR, tk, me, lnk, nx, kp, fl, 
                            lo, sk, fin, pas, sig >>

GL(self) == /\ pc[self] = "GL"
            /\ errs' = (errs \cup Bad(prot[self], kp[self]) \cup (IF fD[kp[self]] THEN {} ELSE Bad(prot[self], nD[kp[self]])))
            /\ prot' = [prot EXCEPT ![self] = prot[self] \cup Live]
            /\ IF fD[kp[self]]
                  THEN /\ pc' = [pc EXCEPT ![self] = "DH"]
                       /\ UNCHANGED << oi, cur, lnk >>
                  ELSE /\ IF nD[kp[self]] = 0
                             THEN /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                                  /\ pc' = [pc EXCEPT ![self] = "OP"]
                                  /\ UNCHANGED << cur, lnk >>
                             ELSE /\ /\ cur' = [cur EXCEPT ![self] = nD[kp[self]]]
                                     /\ lnk' = [lnk EXCEPT ![self] = kp[self]]
                                  /\ pc' = [pc EXCEPT ![self] = "GC"]
                                  /\ oi' = oi
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, nD, fD, 
                            jmp, ja, jb, hR, hD, floor, absR, absD, ask, adm, 
                            cut, ling, low, wmax, everR, tk, me, nx, kp, fl, 
                            lo, sk, fin, pas, sig >>

GC(self) == /\ pc[self] = "GC"
            /\ LET g == IF MutCutPast THEN Latest(absR, Prog[self][oi[self]].ts, TRUE).st ELSE sts[kp[self]] IN
                 LET ok == IF lnk[self] = 0 THEN hD = cur[self] ELSE nD[lnk[self]] = cur[self] /\ ~fD[lnk[self]] IN
                   LET D == IF OnD(lnk[self]) THEN {d \in absD : d.st >= g} ELSE absD IN
                     /\ errs' = (errs \cup Bad(prot[self], lnk[self]))
                     /\ IF ok
                           THEN /\ IF lnk[self] = 0
                                      THEN /\ hD' = 0
                                           /\ nD' = nD
                                      ELSE /\ nD' = [nD EXCEPT ![lnk[self]] = 0]
                                           /\ hD' = hD
                                /\ /\ absD' = D
                                   /\ adm' = Heard(absR, D)
                                   /\ cut' = [p \in Threads |-> IF ask[p].q = "putd" THEN Max2(cut[p], g) ELSE cut[p]]
                                   /\ ling' = [ling EXCEPT ![self] = DataFrom(cur[self])]
                                /\ pc' = [pc EXCEPT ![self] = "GF"]
                           ELSE /\ pc' = [pc EXCEPT ![self] = "DH"]
                                /\ UNCHANGED << nD, hD, absD, adm, cut, ling >>
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, fD, jmp, 
                            ja, jb, hR, floor, prot, oi, absR, ask, low, wmax, 
                            everR, tk, me, cur, lnk, nx, kp, fl, lo, sk, fin, 
                            pas, sig >>

GF(self) == /\ pc[self] = "GF"
            /\ nx' = [nx EXCEPT ![self] = nD[cur[self]]]
            /\ IF ~MutCutOpen
                  THEN /\ /\ fD' = [fD EXCEPT ![cur[self]] = TRUE]
                          /\ nD' = [nD EXCEPT ![cur[self]] = 0]
                  ELSE /\ TRUE
                       /\ UNCHANGED << nD, fD >>
            /\ pc' = [pc EXCEPT ![self] = "GO"]
            /\ UNCHANGED << st, cts, knd, sts, val, inR, inD, nR, fR, jmp, ja, 
                            jb, hR, hD, floor, prot, oi, absR, absD, ask, adm, 
                            cut, ling, low, wmax, everR, tk, errs, me, cur, 
                            lnk, kp, fl, lo, sk, fin, pas, sig >>

GO(self) == /\ pc[self] = "GO"
            /\ inD' = [inD EXCEPT ![cur[self]] = FALSE]
            /\ IF ~inR[cur[self]] \/ MutOneList
                  THEN /\ errs' = (errs \cup (IF st[cur[self]] = "retired" THEN {"twice"} ELSE {}))
                       /\ st' = [st EXCEPT ![cur[self]] = "retired"]
                  ELSE /\ TRUE
                       /\ UNCHANGED << st, errs >>
            /\ IF nx[self] # 0
                  THEN /\ cur' = [cur EXCEPT ![self] = nx[self]]
                       /\ pc' = [pc EXCEPT ![self] = "GF"]
                       /\ oi' = oi
                  ELSE /\ oi' = [oi EXCEPT ![self] = oi[self] + 1]
                       /\ pc' = [pc EXCEPT ![self] = "OP"]
                       /\ cur' = cur
            /\ UNCHANGED << cts, knd, sts, val, inR, nR, fR, nD, fD, jmp, ja, 
                            jb, hR, hD, floor, prot, absR, absD, ask, adm, cut, 
                            ling, low, wmax, everR, tk, me, lnk, nx, kp, fl, 
                            lo, sk, fin, pas, sig >>

T(self) == OP(self) \/ DH(self) \/ DN(self) \/ DU(self) \/ DO(self)
              \/ DI(self) \/ DT(self) \/ DR(self) \/ DX(self) \/ RH(self)
              \/ RN(self) \/ RF(self) \/ RC(self) \/ RV(self) \/ WC(self)
              \/ WS(self) \/ WF(self) \/ WP(self) \/ WI(self) \/ KL(self)
              \/ KF(self) \/ KC(self) \/ KZ(self) \/ KO(self) \/ GL(self)
              \/ GC(self) \/ GF(self) \/ GO(self)

(* Allow infinite stuttering to prevent deadlock on termination. *)
Terminating == /\ \A self \in ProcSet: pc[self] = "Done"
               /\ UNCHANGED vars

Next == (\E self \in Threads: T(self))
           \/ Terminating

Spec == Init /\ [][Next]_vars

Termination == <>(\A self \in ProcSet: pc[self] = "Done")

\* END TRANSLATION
=============================================================================
