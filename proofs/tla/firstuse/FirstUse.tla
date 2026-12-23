------------------------------ MODULE FirstUse ------------------------------
(***************************************************************************)
(* The first use of kovan (kovan/src/slot.rs) at the grain of its atomic   *)
(* steps: the table a process makes once, the pages of slot groups the     *)
(* table points to, made when the thread IDs outgrow the pages there are,  *)
(* and the IDs handed out over them.                                       *)
(*                                                                         *)
(* A thread's first pin takes the table: a load of the pointer and, null,  *)
(* a table built in an allocation of its own (zeroed, so whole when it     *)
(* exists) and a compare-and-swap of the pointer from null; the thread     *)
(* that loses frees its table and takes the one the pointer holds. Then it *)
(* takes an ID: a released one when its pass over the release words finds  *)
(* one, else the next never handed out: a load of the count, the page of   *)
(* that ID ensured, then a compare-and-swap of the count, which failed     *)
(* starts again at the load. Ensuring a page is a load of its word in the  *)
(* table and, null, a page built in an allocation of its own, one slot     *)
(* group after the other, then a compare-and-swap of the word from null;   *)
(* the thread that loses frees its page.                                   *)
(*                                                                         *)
(* With its ID a thread reads its slot group through the table (the page   *)
(* word's load, then the group at the ID's place), and so does a retire's  *)
(* scan for every ID below the count it loaded: a scan is a load of the    *)
(* count and the read of one group below it, any of them. At its exit a    *)
(* thread releases its ID.                                                 *)
(*                                                                         *)
(* A page's groups are written one step each, in memory no other thread    *)
(* reaches before the publish: another thread may act between any two. A   *)
(* read through the table is one step, the page word's load and the group's*)
(* read together: a page the table holds is never replaced or freed, so the*)
(* group a later step would read is the one this step reads. The pass over *)
(* the release words is one step that takes a released ID or none (a pass  *)
(* may load a word before a release, or lose an ID to another thread): its *)
(* grain is the reclaim family's (TidClaim). What the slots hold after     *)
(* their first values is that family's too.                                *)
(*                                                                         *)
(* `Mutation` puts back one wrong rule at a time.                          *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    Threads,   \* thread ids (1 .. 9)
    S,         \* slot groups a page holds (SLOTS_PER_PAGE)
    Pages,     \* pages the table holds (MAX_PAGES)
    Rounds,    \* times a thread takes an ID, reads through the table and gives the ID back
    Mutation   \* "none", or one wrong rule put back

NULL == 0
NoTid == -1
PageIdx == 0 .. Pages - 1
MaxTids == S * Pages
Tids == 0 .. MaxTids - 1
PageOf(t) == t \div S
GroupOf(t) == t % S

\* publish_first: a page is published when it is allocated, and its groups written after.
MutPublishFirst == Mutation = "publish_first"
\* count_first: the count takes an ID before the ID's page is ensured.
MutCountFirst == Mutation = "count_first"
\* loser_keeps: a thread whose page lost the publish does not free it.
MutLoserKeeps == Mutation = "loser_keeps"
\* store_page: the publish is a store, not a compare-and-swap from null.
MutStorePage == Mutation = "store_page"
\* free_winner: a thread whose page lost the publish frees the page the table holds.
MutFreeWinner == Mutation = "free_winner"
\* own_table: a thread whose table lost the publish goes on with its own.
MutOwnTable == Mutation = "own_table"

(* --algorithm FirstUse
variables
    global = NULL,                                         \* the table pointer: the thread whose table it holds
    tst = [t \in Threads |-> "none"],                      \* the table thread t built
    page = [p \in PageIdx |-> NULL],                       \* the page words: the thread whose page each holds
    pst = [t \in Threads |-> [p \in PageIdx |-> "none"]],  \* the page thread t built for index p
    written = [t \in Threads |-> [p \in PageIdx |-> 0]],   \* the groups of that page written so far
    first = [p \in PageIdx |-> NULL],                      \* history: the first page published at p
    next = 0,                                              \* the count of IDs handed out (next_tid)
    released = {},                                         \* the IDs given back
    owner = [t \in Tids |-> {}],                           \* the threads that hold ID t
    badread = FALSE,                                       \* history: a read found no page, a freed page or an unwritten group
    reused = FALSE,                                        \* history: a released ID was taken again
    full = FALSE;                                          \* history: a thread found no ID left

\* A read of the slot group of ID t through the table: the page word, then the group.
macro Read(t) begin
    if page[PageOf(t)] = NULL
       \/ pst[page[PageOf(t)]][PageOf(t)] # "published"
       \/ written[page[PageOf(t)]][PageOf(t)] <= GroupOf(t) then
        badread := TRUE;
    end if;
end macro;

fair process th \in Threads
variables
    tbl = NULL,    \* the table this thread works on (its handle keeps the reference)
    cur = 0,       \* the count it loaded
    tid = NoTid,   \* its ID
    g = 0,         \* the groups of its page it has written
    round = 0;
begin
\* global(): the load of the table pointer.
G1:  if global # NULL then
         tbl := global;
         goto A1;
     end if;
\* ASMRState::boxed: the table in its own zeroed allocation.
G2:  tst[self] := "private";
\* The compare-and-swap of the pointer from null. The thread that loses frees its table.
G3:  if global = NULL then
         global := self;
         tst[self] := "published";
         tbl := self;
     elsif MutOwnTable then
         tbl := self;
     else
         tst[self] := "freed";
         tbl := global;
     end if;
\* alloc_tid, TidClaim: a released ID, when the pass finds one.
A1:  either
         with r \in released do
             released := released \ {r};
             tid := r;
             reused := TRUE;
         end with;
         goto U1;
     or
         skip;
     end either;
\* TidFresh: the load of the count, and the assert that an ID is left.
F1:  cur := next;
     if cur >= MaxTids then
         full := TRUE;
         goto Done;
     end if;
F2:  if MutCountFirst then
         if next = cur then
             next := cur + 1;
             tid := cur;
         else
             goto F1;
         end if;
     end if;
\* ensure_page: the load of the page word.
E1:  if page[PageOf(cur)] # NULL then
         goto C1;
     end if;
\* SlotPage::boxed: the page's allocation.
B0:  pst[self][PageOf(cur)] := "private";
     g := 0;
     if MutPublishFirst then
         goto P1;
     end if;
\* SlotPage::write_inactive: one slot group after the other, each written where it stays.
B1:  while g < S do
         written[self][PageOf(cur)] := g + 1;
         g := g + 1;
     end while;
     if MutPublishFirst then
         goto C1;
     end if;
\* The compare-and-swap of the page word from null. The thread that loses frees its page.
P1:  if page[PageOf(cur)] = NULL \/ MutStorePage then
         page[PageOf(cur)] := self;
         pst[self][PageOf(cur)] := "published";
         if first[PageOf(cur)] = NULL then
             first[PageOf(cur)] := self;
         end if;
         if MutPublishFirst then
             goto B1;
         end if;
     elsif MutLoserKeeps then
         skip;
     elsif MutFreeWinner then
         pst[page[PageOf(cur)]][PageOf(cur)] := "freed";
     else
         pst[self][PageOf(cur)] := "freed";
     end if;
\* TidFresh2: the compare-and-swap of the count; failed, the load again.
C1:  if MutCountFirst then
         skip;
     elsif next = cur then
         next := cur + 1;
         tid := cur;
     else
         goto F1;
     end if;
\* thread_slots(tid): the thread's own slot group, read through the table.
U1:  Read(tid);
     owner[tid] := owner[tid] \cup {self};
\* A retire's scan: max_threads(), the load of the count.
S1:  cur := next;
\* thread_slots(t) of an ID below that count.
S2:  if cur > 0 then
         with t \in 0 .. cur - 1 do
             Read(t);
         end with;
     end if;
\* The exit: release_tid.
R1:  owner[tid] := owner[tid] \ {self};
     released := released \cup {tid};
     tid := NoTid;
     round := round + 1;
     if round < Rounds then
         goto A1;
     end if;
end process;
end algorithm; *)
\* BEGIN TRANSLATION
VARIABLES global, tst, page, pst, written, first, next, released, owner, 
          badread, reused, full, pc, tbl, cur, tid, g, round

vars == << global, tst, page, pst, written, first, next, released, owner, 
           badread, reused, full, pc, tbl, cur, tid, g, round >>

ProcSet == (Threads)

Init == (* Global variables *)
        /\ global = NULL
        /\ tst = [t \in Threads |-> "none"]
        /\ page = [p \in PageIdx |-> NULL]
        /\ pst = [t \in Threads |-> [p \in PageIdx |-> "none"]]
        /\ written = [t \in Threads |-> [p \in PageIdx |-> 0]]
        /\ first = [p \in PageIdx |-> NULL]
        /\ next = 0
        /\ released = {}
        /\ owner = [t \in Tids |-> {}]
        /\ badread = FALSE
        /\ reused = FALSE
        /\ full = FALSE
        (* Process th *)
        /\ tbl = [self \in Threads |-> NULL]
        /\ cur = [self \in Threads |-> 0]
        /\ tid = [self \in Threads |-> NoTid]
        /\ g = [self \in Threads |-> 0]
        /\ round = [self \in Threads |-> 0]
        /\ pc = [self \in ProcSet |-> "G1"]

G1(self) == /\ pc[self] = "G1"
            /\ IF global # NULL
                  THEN /\ tbl' = [tbl EXCEPT ![self] = global]
                       /\ pc' = [pc EXCEPT ![self] = "A1"]
                  ELSE /\ pc' = [pc EXCEPT ![self] = "G2"]
                       /\ tbl' = tbl
            /\ UNCHANGED << global, tst, page, pst, written, first, next, 
                            released, owner, badread, reused, full, cur, tid, 
                            g, round >>

G2(self) == /\ pc[self] = "G2"
            /\ tst' = [tst EXCEPT ![self] = "private"]
            /\ pc' = [pc EXCEPT ![self] = "G3"]
            /\ UNCHANGED << global, page, pst, written, first, next, released, 
                            owner, badread, reused, full, tbl, cur, tid, g, 
                            round >>

G3(self) == /\ pc[self] = "G3"
            /\ IF global = NULL
                  THEN /\ global' = self
                       /\ tst' = [tst EXCEPT ![self] = "published"]
                       /\ tbl' = [tbl EXCEPT ![self] = self]
                  ELSE /\ IF MutOwnTable
                             THEN /\ tbl' = [tbl EXCEPT ![self] = self]
                                  /\ tst' = tst
                             ELSE /\ tst' = [tst EXCEPT ![self] = "freed"]
                                  /\ tbl' = [tbl EXCEPT ![self] = global]
                       /\ UNCHANGED global
            /\ pc' = [pc EXCEPT ![self] = "A1"]
            /\ UNCHANGED << page, pst, written, first, next, released, owner, 
                            badread, reused, full, cur, tid, g, round >>

A1(self) == /\ pc[self] = "A1"
            /\ \/ /\ \E r \in released:
                       /\ released' = released \ {r}
                       /\ tid' = [tid EXCEPT ![self] = r]
                       /\ reused' = TRUE
                  /\ pc' = [pc EXCEPT ![self] = "U1"]
               \/ /\ TRUE
                  /\ pc' = [pc EXCEPT ![self] = "F1"]
                  /\ UNCHANGED <<released, reused, tid>>
            /\ UNCHANGED << global, tst, page, pst, written, first, next, 
                            owner, badread, full, tbl, cur, g, round >>

F1(self) == /\ pc[self] = "F1"
            /\ cur' = [cur EXCEPT ![self] = next]
            /\ IF cur'[self] >= MaxTids
                  THEN /\ full' = TRUE
                       /\ pc' = [pc EXCEPT ![self] = "Done"]
                  ELSE /\ pc' = [pc EXCEPT ![self] = "F2"]
                       /\ full' = full
            /\ UNCHANGED << global, tst, page, pst, written, first, next, 
                            released, owner, badread, reused, tbl, tid, g, 
                            round >>

F2(self) == /\ pc[self] = "F2"
            /\ IF MutCountFirst
                  THEN /\ IF next = cur[self]
                             THEN /\ next' = cur[self] + 1
                                  /\ tid' = [tid EXCEPT ![self] = cur[self]]
                                  /\ pc' = [pc EXCEPT ![self] = "E1"]
                             ELSE /\ pc' = [pc EXCEPT ![self] = "F1"]
                                  /\ UNCHANGED << next, tid >>
                  ELSE /\ pc' = [pc EXCEPT ![self] = "E1"]
                       /\ UNCHANGED << next, tid >>
            /\ UNCHANGED << global, tst, page, pst, written, first, released, 
                            owner, badread, reused, full, tbl, cur, g, round >>

E1(self) == /\ pc[self] = "E1"
            /\ IF page[PageOf(cur[self])] # NULL
                  THEN /\ pc' = [pc EXCEPT ![self] = "C1"]
                  ELSE /\ pc' = [pc EXCEPT ![self] = "B0"]
            /\ UNCHANGED << global, tst, page, pst, written, first, next, 
                            released, owner, badread, reused, full, tbl, cur, 
                            tid, g, round >>

B0(self) == /\ pc[self] = "B0"
            /\ pst' = [pst EXCEPT ![self][PageOf(cur[self])] = "private"]
            /\ g' = [g EXCEPT ![self] = 0]
            /\ IF MutPublishFirst
                  THEN /\ pc' = [pc EXCEPT ![self] = "P1"]
                  ELSE /\ pc' = [pc EXCEPT ![self] = "B1"]
            /\ UNCHANGED << global, tst, page, written, first, next, released, 
                            owner, badread, reused, full, tbl, cur, tid, round >>

B1(self) == /\ pc[self] = "B1"
            /\ IF g[self] < S
                  THEN /\ written' = [written EXCEPT ![self][PageOf(cur[self])] = g[self] + 1]
                       /\ g' = [g EXCEPT ![self] = g[self] + 1]
                       /\ pc' = [pc EXCEPT ![self] = "B1"]
                  ELSE /\ IF MutPublishFirst
                             THEN /\ pc' = [pc EXCEPT ![self] = "C1"]
                             ELSE /\ pc' = [pc EXCEPT ![self] = "P1"]
                       /\ UNCHANGED << written, g >>
            /\ UNCHANGED << global, tst, page, pst, first, next, released, 
                            owner, badread, reused, full, tbl, cur, tid, round >>

P1(self) == /\ pc[self] = "P1"
            /\ IF page[PageOf(cur[self])] = NULL \/ MutStorePage
                  THEN /\ page' = [page EXCEPT ![PageOf(cur[self])] = self]
                       /\ pst' = [pst EXCEPT ![self][PageOf(cur[self])] = "published"]
                       /\ IF first[PageOf(cur[self])] = NULL
                             THEN /\ first' = [first EXCEPT ![PageOf(cur[self])] = self]
                             ELSE /\ TRUE
                                  /\ first' = first
                       /\ IF MutPublishFirst
                             THEN /\ pc' = [pc EXCEPT ![self] = "B1"]
                             ELSE /\ pc' = [pc EXCEPT ![self] = "C1"]
                  ELSE /\ IF MutLoserKeeps
                             THEN /\ TRUE
                                  /\ pst' = pst
                             ELSE /\ IF MutFreeWinner
                                        THEN /\ pst' = [pst EXCEPT ![page[PageOf(cur[self])]][PageOf(cur[self])] = "freed"]
                                        ELSE /\ pst' = [pst EXCEPT ![self][PageOf(cur[self])] = "freed"]
                       /\ pc' = [pc EXCEPT ![self] = "C1"]
                       /\ UNCHANGED << page, first >>
            /\ UNCHANGED << global, tst, written, next, released, owner, 
                            badread, reused, full, tbl, cur, tid, g, round >>

C1(self) == /\ pc[self] = "C1"
            /\ IF MutCountFirst
                  THEN /\ TRUE
                       /\ pc' = [pc EXCEPT ![self] = "U1"]
                       /\ UNCHANGED << next, tid >>
                  ELSE /\ IF next = cur[self]
                             THEN /\ next' = cur[self] + 1
                                  /\ tid' = [tid EXCEPT ![self] = cur[self]]
                                  /\ pc' = [pc EXCEPT ![self] = "U1"]
                             ELSE /\ pc' = [pc EXCEPT ![self] = "F1"]
                                  /\ UNCHANGED << next, tid >>
            /\ UNCHANGED << global, tst, page, pst, written, first, released, 
                            owner, badread, reused, full, tbl, cur, g, round >>

U1(self) == /\ pc[self] = "U1"
            /\ IF page[PageOf(tid[self])] = NULL
                  \/ pst[page[PageOf(tid[self])]][PageOf(tid[self])] # "published"
                  \/ written[page[PageOf(tid[self])]][PageOf(tid[self])] <= GroupOf(tid[self])
                  THEN /\ badread' = TRUE
                  ELSE /\ TRUE
                       /\ UNCHANGED badread
            /\ owner' = [owner EXCEPT ![tid[self]] = owner[tid[self]] \cup {self}]
            /\ pc' = [pc EXCEPT ![self] = "S1"]
            /\ UNCHANGED << global, tst, page, pst, written, first, next, 
                            released, reused, full, tbl, cur, tid, g, round >>

S1(self) == /\ pc[self] = "S1"
            /\ cur' = [cur EXCEPT ![self] = next]
            /\ pc' = [pc EXCEPT ![self] = "S2"]
            /\ UNCHANGED << global, tst, page, pst, written, first, next, 
                            released, owner, badread, reused, full, tbl, tid, 
                            g, round >>

S2(self) == /\ pc[self] = "S2"
            /\ IF cur[self] > 0
                  THEN /\ \E t \in 0 .. cur[self] - 1:
                            IF page[PageOf(t)] = NULL
                               \/ pst[page[PageOf(t)]][PageOf(t)] # "published"
                               \/ written[page[PageOf(t)]][PageOf(t)] <= GroupOf(t)
                               THEN /\ badread' = TRUE
                               ELSE /\ TRUE
                                    /\ UNCHANGED badread
                  ELSE /\ TRUE
                       /\ UNCHANGED badread
            /\ pc' = [pc EXCEPT ![self] = "R1"]
            /\ UNCHANGED << global, tst, page, pst, written, first, next, 
                            released, owner, reused, full, tbl, cur, tid, g, 
                            round >>

R1(self) == /\ pc[self] = "R1"
            /\ owner' = [owner EXCEPT ![tid[self]] = owner[tid[self]] \ {self}]
            /\ released' = (released \cup {tid[self]})
            /\ tid' = [tid EXCEPT ![self] = NoTid]
            /\ round' = [round EXCEPT ![self] = round[self] + 1]
            /\ IF round'[self] < Rounds
                  THEN /\ pc' = [pc EXCEPT ![self] = "A1"]
                  ELSE /\ pc' = [pc EXCEPT ![self] = "Done"]
            /\ UNCHANGED << global, tst, page, pst, written, first, next, 
                            badread, reused, full, tbl, cur, g >>

th(self) == G1(self) \/ G2(self) \/ G3(self) \/ A1(self) \/ F1(self)
               \/ F2(self) \/ E1(self) \/ B0(self) \/ B1(self) \/ P1(self)
               \/ C1(self) \/ U1(self) \/ S1(self) \/ S2(self) \/ R1(self)

(* Allow infinite stuttering to prevent deadlock on termination. *)
Terminating == /\ \A self \in ProcSet: pc[self] = "Done"
               /\ UNCHANGED vars

Next == (\E self \in Threads: th(self))
           \/ Terminating

Spec == /\ Init /\ [][Next]_vars
        /\ \A self \in Threads : WF_vars(th(self))

Termination == <>(\A self \in ProcSet: pc[self] = "Done")

\* END TRANSLATION

States == {"none", "private", "published", "freed"}

TypeOK ==
    /\ global \in Threads \cup {NULL}
    /\ tst \in [Threads -> States]
    /\ page \in [PageIdx -> Threads \cup {NULL}]
    /\ pst \in [Threads -> [PageIdx -> States]]
    /\ written \in [Threads -> [PageIdx -> 0 .. S]]
    /\ first \in [PageIdx -> Threads \cup {NULL}]
    /\ next \in 0 .. MaxTids
    /\ released \subseteq Tids
    /\ owner \in [Tids -> SUBSET Threads]
    /\ tid \in [Threads -> Tids \cup {NoTid}]

\* Every thread past the table's race works on the table the pointer holds, which is never freed.
OneTable ==
    \A t \in Threads : tbl[t] # NULL => tbl[t] = global /\ tst[global] = "published"

\* A page the table holds has every group written: it was whole when it was published.
PublishedWhole == \A p \in PageIdx : page[p] # NULL => written[page[p]][p] = S

\* A page the table holds is never freed.
PublishedLive == \A p \in PageIdx : page[p] # NULL => pst[page[p]][p] = "published"

\* A page word is written once: the first page published at an index stays there.
OnePagePerIndex == \A p \in PageIdx : page[p] = first[p]

\* The count covers no ID whose page is not there.
TidHasPage == \A t \in Tids : t < next => page[PageOf(t)] # NULL

\* No read through the table found a missing page, a freed page or an unwritten group.
ReadsWhole == ~badread

\* An ID has one owner at a time.
OneOwner == \A t \in Tids : Cardinality(owner[t]) <= 1

\* With every thread at its end, no table and no page is left that nothing points to: each is
\* the one the pointer or the table holds, or freed.
NothingLost ==
    (\A t \in Threads : pc[t] = "Done") =>
        /\ \A t \in Threads :
               \/ tst[t] \in {"none", "freed"}
               \/ tst[t] = "published" /\ global = t
        /\ \A t \in Threads, p \in PageIdx :
               \/ pst[t][p] \in {"none", "freed"}
               \/ pst[t][p] = "published" /\ page[p] = t

\* The configurations give every thread an ID in every round: the assert on the count never
\* fires. (FU_wit_out_of_ids gives too few, and reaches it.)
Fits == ~full

\* Witnesses: each fails in a configuration made to reach what it names.
NoPageLoser == \A t \in Threads, p \in PageIdx : pst[t][p] # "freed"
NoTableLoser == \A t \in Threads : tst[t] # "freed"
NoReuse == ~reused
=============================================================================
