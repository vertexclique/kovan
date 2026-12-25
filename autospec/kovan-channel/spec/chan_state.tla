---- MODULE chan_state ----
(***************************************************************************)
(* The state of the model of kovan-channel (base.tla): constants,          *)
(* variables, the initial state, and the helpers every part uses for       *)
(* control flow.                                                           *)
(***************************************************************************)
EXTENDS Naturals, Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Threads,        \* the parties: a thread, or a task with the executor that polls it
    Chans,          \* the channels
    Flavor,         \* [Chans -> {"unbounded", "bounded", "rendezvous"}]
    Cap,            \* [Chans -> Nat]: slots of a bounded channel (a rendezvous has one,
                    \* bounded.rs:805; an unbounded channel does not read it)
    SendHandles,    \* [Chans -> Nat]: Sender handles at the start
    RecvHandles,    \* [Chans -> Nat]: Receiver handles at the start
    Slots,          \* SLOTS, waitlist.rs:126 (8 in the code)
    OneChunk,       \* TRUE: no list ever links a second chunk (the invariant
                    \* OneChunkEnough checks it), so the loads of `chunk.next`, which then
                    \* always answer null, are left out
    ReuseSignals,   \* TRUE: a new signal takes the number of one nothing refers to any
                    \* more (fewer states); FALSE: numbers count up, as traces need
    Radix,          \* a value is Radix * (its sender) + (its place in the sender's order)
    NULL,           \* a null pointer, None
    Seeded,         \* defects planted in the model, to check the checks; empty otherwise
    Fix             \* suggested fixes of the defects found (../defect-ledger.json), to check
                    \* that they mend what they are meant to; empty for the code as it is

ASSUME Seeded \subseteq
    {"no_recheck", "notify_first", "no_pass_on", "count_late", "takeover_live", "head_store",
     "link_store", "link_front", "cap_off", "no_last_look", "disc_one", "waker_drop",
     "cell_open", "keep_entry", "select_keeps_wakeup", "select_two", "ack_early", "retire_new",
     "pass_tail", "uncount_twice"}
\* ("ack_swap" is a change that does not mend its defect: MC_hunt_rendezvous_swap)
ASSUME Fix \subseteq {"send_retry", "ack_all", "ack_swap", "waker_recheck", "drain_bounded"}

\* The wait lists of a channel: its receivers (unbounded.rs:44, bounded.rs:30), its senders
\* (bounded.rs:29), and the sends of a rendezvous that wait for their value to be taken
\* (bounded.rs:56). The bounded flavor's inner unbounded channel has a list of its own that
\* nobody can register on: its notify loads a count that is always 0, and is left out.
Bounded(c)    == Flavor[c] /= "unbounded"
Rendezvous(c) == Flavor[c] = "rendezvous"
Lists == {l \in Chans \X {"R", "S", "A"} :
            l[2] = "R" \/ (l[2] = "S" /\ Bounded(l[1])) \/ (l[2] = "A" /\ Rendezvous(l[1]))}

VARIABLES
    \* The queue of each channel (unbounded.rs:41-54). A node is named by its value; the
    \* first sentinel is 0. A node enters `nxt` when it is linked.
    nxt, head, tail,
    \* The counters of a bounded channel (bounded.rs:28, 52, 54)
    len, sent, taken,
    \* The live handles of each side and the two flags (unbounded.rs:46-53, bounded.rs:32-39)
    sc, rc, disc, gone,
    \* The wait lists (waitlist.rs:166-175): per list its slots, chunk after chunk, each
    \* NULL or an entry [sg |-> signal, tk |-> ticket]; the count; the next ticket
    slot, count, tick,
    \* The signals: [st |-> "W" | "N" | "C", async |-> BOOLEAN, bits |-> 0..3, cell |-> waker]
    \* (signal.rs:141-144, 318-321, 435-438). A signal is <<its party, a number>>.
    sig, nsig,
    \* Per party: the unpark token of its thread; for a task, whether the waker of its last
    \* poll was woken since that poll began, and the number of that waker
    tok, wok, wkr,
    \* History, read by the invariants only: where each value is ("new", "in" the queue,
    \* "out" to a receiver, "dropped"); the values linked after the last receiver was gone;
    \* the nodes retired, as <<channel, node>>; and what must never happen
    vst, lateV, ret, err,
    \* Control: where each party is, where it goes back to, and its local variables
    pc, stack, loc

queueV  == <<nxt, head, tail>>
roomV   == <<len, sent, taken>>
handV   == <<sc, rc, disc, gone>>
listV   == <<slot, count, tick>>
sigV    == <<sig, nsig>>
partyV  == <<tok, wok, wkr>>
ghostV  == <<vst, lateV, ret, err>>
sharedV == <<queueV, roomV, handV, listV, sigV, partyV, ghostV>>
vars    == <<sharedV, pc, stack, loc>>

LocInit ==
    [ \* the operation
      op |-> "none", c |-> NULL, v |-> NULL, arms |-> <<>>, k |-> 0, dl |-> FALSE,
      res |-> "none",       \* how it ended, when not with a value: "end", "timeout", "cancelled"
      msg |-> NULL,         \* what the last try_recv answered
      got |-> {},           \* every value it took
      sg |-> NULL, at |-> 0,            \* the signal it waits on, the slot of its entry
      queued |-> FALSE, second |-> FALSE,   \* AsyncWait::queued; the poll's second look
      tkt |-> NULL,         \* a rendezvous send's ticket
      room |-> 0,           \* `len` as loaded
      over |-> FALSE, out |-> FALSE,        \* the deadline passed; it ended the last wait
      woken |-> FALSE, ready |-> FALSE, quit |-> FALSE, live |-> 0, now |-> 0, \* select!
      empty |-> FALSE,      \* what is_empty answered
      \* the queue
      h |-> NULL, tl |-> NULL, n |-> NULL,
      \* the wait lists
      l |-> NULL, i |-> 0, cur |-> NULL, tk |-> 0,
      pres |-> 0, seen |-> 0, old |-> NULL, more |-> FALSE,
      ws |-> NULL, w |-> NULL ]          \* the signal a notifier wakes, the waker it took

NoSlots == [i \in 1..Slots |-> NULL]

Init ==
    /\ nxt = [c \in Chans |-> (0 :> NULL)]
    /\ head = [c \in Chans |-> 0]
    /\ tail = [c \in Chans |-> 0]
    /\ len = [c \in Chans |-> 0]
    /\ sent = [c \in Chans |-> 0]
    /\ taken = [c \in Chans |-> 0]
    /\ sc = SendHandles
    /\ rc = RecvHandles
    /\ disc = [c \in Chans |-> FALSE]
    /\ gone = [c \in Chans |-> FALSE]
    /\ slot = [l \in Lists |-> NoSlots]
    /\ count = [l \in Lists |-> 0]
    /\ tick = [l \in Lists |-> 0]
    /\ sig = [s \in {} |-> NULL]
    /\ nsig = [t \in Threads |-> 0]
    /\ tok = [t \in Threads |-> FALSE]
    /\ wok = [t \in Threads |-> FALSE]
    /\ wkr = [t \in Threads |-> 1]
    /\ vst = [v \in {} |-> NULL]
    /\ lateV = {}
    /\ ret = {}
    /\ err = {}
    /\ pc = [t \in Threads |-> "idle"]
    /\ stack = [t \in Threads |-> <<>>]
    /\ loc = [t \in Threads |-> LocInit]

\* ---------------------------------------------------------------------------
\* Control
\* ---------------------------------------------------------------------------

At(t, l)      == pc[t] = l
Jump(t, l)    == pc' = [pc EXCEPT ![t] = l] /\ UNCHANGED stack
Call(t, f, r) == pc' = [pc EXCEPT ![t] = f] /\ stack' = [stack EXCEPT ![t] = <<r>> \o @]
Return(t)     == pc' = [pc EXCEPT ![t] = Head(stack[t])] /\ stack' = [stack EXCEPT ![t] = Tail(@)]

\* ---------------------------------------------------------------------------
\* Signals
\* ---------------------------------------------------------------------------

\* The signals a party's locals refer to, and those the entries of the lists refer to.
LocRefs(u) ==
    ({loc[u].sg, loc[u].ws}
        \cup (IF loc[u].cur = NULL THEN {} ELSE {loc[u].cur.sg})
        \cup (IF loc[u].old = NULL THEN {} ELSE {loc[u].old.e.sg})) \ {NULL}
SlotRefs(l) == {slot[l][i].sg : i \in {j \in DOMAIN slot[l] : slot[l][j] /= NULL}}
SigRefs == (UNION {LocRefs(u) : u \in Threads}) \cup (UNION {SlotRefs(l) : l \in Lists})

\* The name of a new signal of `t` (Signal::new, signal.rs:185-190; AsyncSignal::new, 448-453).
FreshSig(t) ==
    IF ReuseSignals
    THEN LET used == {s[2] : s \in {r \in SigRefs : r[1] = t}}
         IN  <<t, CHOOSE k \in 1..(Cardinality(used) + 1) :
                     k \notin used /\ \A j \in 1..(k - 1) : j \in used>>
    ELSE <<t, nsig[t] + 1>>

SetFresh(t, s, isAsync) ==
    /\ sig' = (s :> [st |-> "W", async |-> isAsync, bits |-> 0, cell |-> NULL]) @@ sig
    /\ nsig' = IF ReuseSignals THEN nsig ELSE [nsig EXCEPT ![t] = @ + 1]

\* ---------------------------------------------------------------------------
\* The queue, as the invariants see it
\* ---------------------------------------------------------------------------

\* The nodes from `n` on, in order.
RECURSIVE From(_, _)
From(c, n) == IF n = NULL THEN <<>> ELSE <<n>> \o From(c, nxt[c][n])

\* The values in the queue: those of the nodes after the head's.
InQueue(c) == LET q == From(c, nxt[c][head[c]]) IN {q[i] : i \in DOMAIN q}

SenderOf(v) == v \div Radix

====
