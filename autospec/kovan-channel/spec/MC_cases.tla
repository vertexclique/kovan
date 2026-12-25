---- MODULE MC_cases ----
(***************************************************************************)
(* The cases MC.tla checks: small programs over one or two channels.        *)
(***************************************************************************)
EXTENDS base

CONSTANT Case       \* the name of the case a configuration checks

Send(c)      == [op |-> "send", c |-> c]
Recv(c)      == [op |-> "recv", c |-> c]
Try(c)       == [op |-> "try_recv", c |-> c]
RecvUntil(c) == [op |-> "recv_deadline", c |-> c]
ASend(c)     == [op |-> "send_async", c |-> c]
ARecv(c)     == [op |-> "recv_async", c |-> c]
Select(cs)   == [op |-> "select", arms |-> cs]
GoTx(c)      == [op |-> "drop_tx", c |-> c]
GoRx(c)      == [op |-> "drop_rx", c |-> c]
\* An async operation that may be polled n times more, with the same waker or with a new one
\* each time; one whose future may be dropped while it is pending.
Again(o, n)  == o @@ [again |-> n]
Extra(o, n)  == o @@ [extra |-> n]
Droppable(o) == o @@ [drop |-> 1]

\* A channel: its flavor, its slots, its handles of each side.
U(tx, rx)      == [flavor |-> "unbounded", cap |-> 0, tx |-> tx, rx |-> rx]
B(cap, tx, rx) == [flavor |-> "bounded", cap |-> cap, tx |-> tx, rx |-> rx]
R0(tx, rx)     == [flavor |-> "rendezvous", cap |-> 1, tx |-> tx, rx |-> rx]

This ==
  CASE Case = "queue" ->
         [chans |-> <<U(2, 2)>>,
          prog |-> << <<Send(1), Send(1)>>, <<Send(1), Send(1)>>,
                      <<Try(1), Try(1)>>, <<Try(1), Try(1)>> >>]
    [] Case = "recv" ->
         [chans |-> <<U(2, 2)>>,
          prog |-> << <<Send(1)>>, <<Send(1)>>, <<Recv(1)>>, <<Recv(1)>> >>]
    [] Case = "three" ->
         [chans |-> <<U(1, 3)>>,
          prog |-> << <<Send(1)>>, <<Recv(1)>>, <<Recv(1)>>, <<Recv(1)>> >>]
    [] Case = "disc" ->
         [chans |-> <<U(2, 2)>>,
          prog |-> << <<Send(1), GoTx(1)>>, <<GoTx(1)>>, <<Recv(1), Recv(1)>>, <<Recv(1)>> >>]
    [] Case = "gone" ->
         [chans |-> <<U(2, 2)>>,
          prog |-> << <<Send(1), Send(1)>>, <<Send(1)>>, <<Try(1), GoRx(1)>>, <<GoRx(1)>> >>]
    [] Case = "until" ->
         [chans |-> <<U(1, 2)>>,
          prog |-> << <<Send(1), Send(1)>>, <<RecvUntil(1)>>, <<Recv(1)>> >>]
    [] Case = "atask" ->
         [chans |-> <<U(1, 2)>>,
          prog |-> << <<Send(1), Send(1)>>, <<Droppable(ARecv(1))>>, <<Recv(1)>> >>]
    [] Case = "full" ->
         [chans |-> <<B(1, 2, 1)>>,
          prog |-> << <<Send(1)>>, <<Send(1)>>, <<Recv(1), Recv(1)>> >>]
    [] Case = "fullgone" ->
         [chans |-> <<B(1, 2, 1)>>,
          prog |-> << <<Send(1), Send(1)>>, <<Send(1)>>, <<Try(1), GoRx(1)>> >>]
    [] Case = "afull" ->
         [chans |-> <<B(1, 2, 1)>>,
          prog |-> << <<Droppable(ASend(1))>>, <<ASend(1)>>, <<Try(1), Recv(1)>> >>]
    [] Case = "ack1" ->
         [chans |-> <<R0(1, 1)>>,
          prog |-> << <<Send(1), Send(1)>>, <<Recv(1), Recv(1)>> >>]
    [] Case = "aack1" ->
         [chans |-> <<R0(1, 1)>>,
          prog |-> << <<ASend(1), Droppable(ASend(1))>>, <<ARecv(1), Recv(1)>> >>]
    [] Case = "ackgone" ->
         [chans |-> <<R0(1, 1)>>,
          prog |-> << <<Send(1), Send(1)>>, <<Try(1), GoRx(1)>> >>]
    [] Case = "room" ->
         [chans |-> <<B(3, 2, 1)>>,
          prog |-> << <<ASend(1), ASend(1)>>, <<ASend(1)>> >>]
    [] Case = "ack" ->
         [chans |-> <<R0(2, 1)>>,
          prog |-> << <<Send(1)>>, <<Send(1)>>, <<Recv(1), Recv(1)>> >>]
    [] Case = "ackturns" ->
         [chans |-> <<R0(2, 1)>>,
          prog |-> << <<Send(1), Send(1)>>, <<Send(1)>>, <<Try(1), Try(1)>> >>]
    \* (of no configuration: with every waiter woken, "ack_all", it does not end in 600 s)
    [] Case = "ackthree" ->
         [chans |-> <<R0(3, 1)>>,
          prog |-> << <<Send(1)>>, <<Send(1)>>, <<Send(1)>>, <<Try(1), Try(1), Try(1)>> >>]
    [] Case = "aack" ->
         [chans |-> <<R0(2, 1)>>,
          prog |-> << <<ASend(1)>>, <<ASend(1)>>, <<Try(1)>> >>]
    [] Case = "waker" ->
         [chans |-> <<U(1, 2)>>,
          prog |-> << <<Send(1), Send(1)>>, <<Extra(ARecv(1), 1)>>, <<Try(1)>> >>]
    [] Case = "again" ->
         [chans |-> <<U(1, 2)>>,
          prog |-> << <<Send(1), Send(1)>>, <<Again(ARecv(1), 1)>>, <<Try(1)>> >>]
    [] Case = "sagain" ->
         [chans |-> <<B(1, 2, 1)>>,
          prog |-> << <<Again(ASend(1), 1)>>, <<Send(1)>>, <<Try(1), Try(1)>> >>]
    [] Case = "kept" ->
         [chans |-> <<B(2, 1, 1)>>,
          prog |-> << <<Send(1), Send(1)>>, <<Try(1), GoRx(1)>> >>]
    [] Case = "select" ->
         [chans |-> <<U(1, 1), U(1, 2)>>,
          prog |-> << <<Send(1)>>, <<Send(2)>>, <<Select(<<1, 2>>)>>, <<Recv(2)>> >>]
    [] Case = "selectsame" ->
         [chans |-> <<U(1, 2)>>,
          prog |-> << <<Send(1), Send(1)>>, <<Select(<<1, 1>>)>>, <<Recv(1)>> >>]
    [] Case = "selectdisc" ->
         [chans |-> <<U(1, 1), U(1, 1)>>,
          prog |-> << <<Send(1), GoTx(1)>>, <<GoTx(2)>>,
                      <<Select(<<1, 2>>), Select(<<1, 2>>)>> >>]
    \* small cases whose operations can all end, for the temporal property
    [] Case = "livefull" ->
         [chans |-> <<B(1, 1, 1)>>, prog |-> << <<Send(1), Send(1)>>, <<Recv(1), Recv(1)>> >>]
    [] Case = "livetask" ->
         [chans |-> <<U(1, 1)>>, prog |-> << <<Send(1)>>, <<ARecv(1)>> >>]
    \* larger mixes for random walks: every channel ends, so every operation can
    [] Case = "mixqueue" ->
         [chans |-> <<U(3, 3)>>,
          prog |-> << <<Send(1), Send(1), GoTx(1)>>, <<Send(1), GoTx(1)>>, <<Send(1), GoTx(1)>>,
                      <<Recv(1), RecvUntil(1), Recv(1)>>,
                      <<Extra(ARecv(1), 1), Again(ARecv(1), 1), Recv(1)>>,
                      <<Try(1), Droppable(ARecv(1)), Recv(1)>> >>]
    [] Case = "mixfull" ->
         [chans |-> <<B(2, 3, 2)>>,
          prog |-> << <<Send(1), Extra(ASend(1), 1), GoTx(1)>>, <<Droppable(ASend(1)), Send(1), GoTx(1)>>,
                      <<Send(1), Send(1), GoTx(1)>>,
                      <<Recv(1), RecvUntil(1), Extra(ARecv(1), 1), Recv(1)>>,
                      <<ARecv(1), Try(1), Recv(1), Recv(1), GoRx(1)>> >>]
    [] Case = "mixrendezvous" ->
         [chans |-> <<R0(3, 2)>>,
          prog |-> << <<Send(1), Extra(ASend(1), 1), GoTx(1)>>, <<Droppable(ASend(1)), Send(1), GoTx(1)>>,
                      <<ASend(1), GoTx(1)>>,
                      <<Recv(1), RecvUntil(1), Recv(1), Recv(1)>>,
                      <<Extra(ARecv(1), 1), Try(1), Recv(1), GoRx(1)>> >>]
    [] Case = "mixselect" ->
         [chans |-> <<U(2, 2), B(1, 2, 2)>>,
          prog |-> << <<Send(1), Send(2), GoTx(1)>>, <<Send(2), Send(1), GoTx(2)>>,
                      <<GoTx(1), Send(2), GoTx(2)>>,
                      <<Select(<<1, 2>>), Select(<<2, 1>>), Recv(2), GoRx(2)>>,
                      <<Recv(1), Extra(ARecv(2), 1), Select(<<1, 2>>)>> >>]
    \* small cases for the planted defects
    [] Case = "one" ->
         [chans |-> <<U(1, 1)>>, prog |-> << <<Send(1)>>, <<Recv(1)>> >>]
    [] Case = "two" ->
         [chans |-> <<U(1, 2)>>, prog |-> << <<Send(1), Send(1)>>, <<Recv(1)>>, <<Recv(1)>> >>]
    [] Case = "fifo" ->
         [chans |-> <<U(1, 1)>>, prog |-> << <<Send(1), Send(1)>>, <<Try(1), Try(1)>> >>]
    [] Case = "lone" ->
         [chans |-> <<U(1, 1)>>, prog |-> << <<Send(1), Send(1), Try(1)>> >>]
    [] Case = "take" ->
         [chans |-> <<U(1, 2)>>, prog |-> << <<Send(1), Send(1)>>, <<Try(1)>>, <<Try(1)>> >>]
    [] Case = "race" ->
         [chans |-> <<U(2, 1)>>, prog |-> << <<Send(1)>>, <<Send(1)>>, <<Try(1)>> >>]
    [] Case = "slot" ->
         [chans |-> <<B(1, 1, 1)>>, prog |-> << <<Send(1), Send(1)>>, <<Try(1)>> >>]
    [] Case = "last" ->
         [chans |-> <<U(1, 1)>>, prog |-> << <<Send(1), GoTx(1)>>, <<Recv(1)>> >>]
    [] Case = "close" ->
         [chans |-> <<U(1, 2)>>, prog |-> << <<GoTx(1)>>, <<Recv(1)>>, <<Recv(1)>> >>]
    [] Case = "task" ->
         [chans |-> <<U(1, 1)>>, prog |-> << <<Send(1)>>, <<Extra(ARecv(1), 1)>> >>]
    [] Case = "both" ->
         [chans |-> <<U(1, 1), U(1, 1)>>,
          prog |-> << <<Send(1), Send(2)>>, <<Select(<<1, 2>>)>> >>]
    [] Case = "passon" ->
         [chans |-> <<U(1, 1), U(1, 2)>>,
          prog |-> << <<Send(2), Send(1)>>, <<Select(<<1, 2>>)>>, <<Recv(2)>> >>]
    [] Case = "bdisc" ->
         [chans |-> <<B(1, 1, 2)>>,
          prog |-> << <<Send(1), GoTx(1)>>, <<Recv(1)>>, <<Recv(1)>> >>]
    \* ("tight": the same with chunks that nobody may add to, a bound that is too small)
    [] Case \in {"chunks", "tight"} ->
         [chans |-> <<U(1, 3)>>,
          prog |-> << <<Send(1), GoTx(1)>>, <<Recv(1)>>, <<Recv(1)>> >>]

MCThreads     == 1..Len(This.prog)
MCChans       == 1..Len(This.chans)
MCFlavor      == [c \in MCChans |-> This.chans[c].flavor]
MCCap         == [c \in MCChans |-> This.chans[c].cap]
MCSendHandles == [c \in MCChans |-> This.chans[c].tx]
MCRecvHandles == [c \in MCChans |-> This.chans[c].rx]
\* Two slots a chunk, but where a case says otherwise (a slot for every party that may wait on
\* one list); one chunk, but in the case that links more (with one slot each).
MCSlots       == IF Case \in {"chunks", "tight"} THEN 1 ELSE IF Case \in {"selectsame", "ackthree", "three"} THEN 3
                 ELSE IF Case \in {"mixqueue", "mixfull", "mixrendezvous", "mixselect"} THEN 4 ELSE 2
MCOneChunk    == Case /= "chunks"
Prog          == This.prog

====
