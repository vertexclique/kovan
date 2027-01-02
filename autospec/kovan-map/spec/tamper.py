#!/usr/bin/env python3
"""tamper.py <directory> <trace.json>...: copies of traces that validate, each with one recorded
observation changed, one event removed or repeated, or two events swapped. Negative controls: the
validation has to refuse every one of them, or a check has no teeth.

The traces given are of one map. Each change is made once, in the first of them that has the event
it changes; a change none of them can carry stops the script."""
import copy, json, sys
from pathlib import Path

out = Path(sys.argv[1])
traces = [(Path(p), json.loads(Path(p).read_text())) for p in sys.argv[2:]]
out.mkdir(parents=True, exist_ok=True)


class Absent(Exception):
    """The trace has no event for this change."""


def where(events, name, pred):
    for t in sorted(events):
        for i, e in enumerate(events[t]):
            if e["event"] == name and pred(e):
                return events[t], i
    raise Absent


def edit(name, change, pred=lambda e: True):
    """`change` is run on the thread's events and the place of the first event `name` that `pred`
    picks."""
    return lambda events: change(*where(events, name, pred))


def put(name, field, value, pred=lambda e: True):
    """`value` in place of what the field holds, or a function of the event."""
    def change(es, i):
        es[i][field] = value(es[i]) if callable(value) else value
    return edit(name, change, pred)


def flip(name, field, pred=lambda e: True):
    return put(name, field, lambda e: not e[field], pred)


def more(name, field, pred=lambda e: True):
    return put(name, field, lambda e: e[field] + 1, pred)


def drop(name, pred=lambda e: True):
    def change(es, i):
        del es[i]
    return edit(name, change, pred)


def again(name, pred=lambda e: True):
    def change(es, i):
        twin = copy.deepcopy(es[i])
        twin["start"] = twin["end"] = es[i]["end"]
        es.insert(i + 1, twin)
    return edit(name, change, pred)


def swap(name, pred=lambda e: True):
    """The event and the one its thread made after it, in the other order."""
    def change(es, i):
        a, b = es[i], es[i + 1]
        a["start"], a["end"], b["start"], b["end"] = b["start"], b["end"], a["start"], a["end"]
        es[i], es[i + 1] = b, a
    return edit(name, change, pred)


def old_stamp(events):
    """The stamp a lookup read first in place of the later one that makes it start over."""
    for t in sorted(events):
        for e in events[t]:
            if e["event"] == "LookCtl":
                first = e["s"]
            elif e["event"] == "LookAgain" and e["s"] != first:
                e["s"] = first
                return
    raise Absent


def answered(o, some=True):
    """The return of a call `o` that answered a value (or none)."""
    return lambda e: e["o"] == o and (e["ans"] != 0) == some


def hop(change):
    return lambda e: sorted(change(set(e["hop"])))


HELD, FROZEN, MARK = 4, 2, 1
CHAINED = {
    # what a walk reads
    "head-other": put("FindHead", "to", 1, lambda e: e["to"] > 1),
    "next-marked": put("FindNext", "fl", MARK, lambda e: e["fl"] == 0),
    "table-other": more("LookTable", "tab"),
    "check-missing": drop("Check"),
    "check-other": put("Check", "to", 0),
    "check-unmarked": put("Check", "fl", 0, lambda e: e["fl"] == MARK),
    "stale-head": put("LookHead", "to", 0, lambda e: e["to"] != 0),
    # what a write does
    "link-failed": flip("Link", "ok", lambda e: e["ok"]),
    "link-live-address": put("Link", "node", 1, lambda e: e["ok"] and e["node"] > 3),
    "failed-link-live-address": put("Link", "node", lambda e: e["to"], lambda e: not e["ok"] and e["to"] > 0),
    "mark-failed": flip("MarkRemove", "ok", lambda e: e["ok"]),
    "mark-missing": drop("MarkRemove", lambda e: e["ok"]),
    "replace-failed": flip("MarkReplace", "ok", lambda e: e["ok"]),
    "unlink-missing": drop("Unlink", lambda e: e["ok"]),
    "retire-missing": drop("UnlinkRetire"),
    "retire-other": more("UnlinkRetire", "node"),
    "retire-twice": again("UnlinkRetire"),
    "snip-missing": drop("FindSnip", lambda e: e["ok"]),
    "hold-missing": drop("HoldTake", lambda e: e["ok"]),
    "held-write-unmarked": put("HeldWrite", "fl", 0, lambda e: e["fl"] == MARK),
    "held-refuse-held": put("HeldRefuse", "fl", HELD),
    "count-in-other": more("CountIn", "count"),
    "count-out-other": more("CountOut", "count"),
    "own-value-other": more("ReadOwn", "val"),
    "link-frozen-not-seen": put("Link", "fl", 0, lambda e: not e["ok"] and e["fl"] == FROZEN),
    "hold-frozen-not-seen": put("HoldTake", "fl", 0, lambda e: not e["ok"] and e["fl"] == FROZEN),
    "unlink-frozen-won": flip("Unlink", "ok", lambda e: not e["ok"] and e["fl"] == FROZEN),
    # a resize, a clear, an undo
    "latch-missing": drop("ResizeLatch", lambda e: e["ok"]),
    "freeze-missing": drop("FreezeCas"),
    "freeze-not-seen": put("FreezeLoad", "to", 0, lambda e: e["to"] != 0),
    "freeze-lost-won": flip("FreezeCas", "ok", lambda e: not e["ok"]),
    "copy-other-value": more("Copy", "val"),
    "publish-other-count": more("Publish", "count"),
    "publish-order": swap("Publish"),
    "table-retire-missing": drop("TableRetire"),
    "unlatch-missing": drop("Unlatch"),
    "thaw-missing": drop("Thaw", lambda e: e["fl"] == FROZEN),
    "clear-latch-missing": drop("ClearLatch"),
    # what a call answers and what a walk yields
    "get-other": more("Return", "ans", answered("get")),
    "get-lost": put("Return", "ans", 0, answered("get")),
    "remove-other": more("Return", "ans", answered("remove")),
    "claim-other": put("Return", "ans", 0, answered("claim")),
    "insert-other": put("Return", "ans", 0, answered("insert")),
    "yield-other": more("Yield", "val"),
    "yield-missing": drop("Yield"),
    "yield-twice": again("Yield"),
}
HOPSCOTCH = {
    # what a lookup reads
    "table-other": more("LookTable", "tab"),
    "control-bits": put("LookCtl", "hop", hop(lambda h: h | {31})),
    "control-stamp": more("LookCtl", "s"),
    "slot-other": put("LookSlot", "node", 0, lambda e: e["node"] > 0),
    "again-missing": drop("LookAgain"),
    "again-stamp": more("LookAgain", "s"),
    "again-stamp-old": old_stamp,
    "slot-reserved-free": put("LookSlot", "node", 0, lambda e: e["node"] == -1),
    # a home's guard and what is written under it
    "guard-failed": flip("GuardCas", "ok", lambda e: e["ok"]),
    "guard-missing": drop("GuardCas", lambda e: e["ok"]),
    "scan-other": put("HomeScan", "node", 0, lambda e: e["node"] > 0),
    "look-other": flip("Look", "free"),
    "bit-other": put("PlaceBit", "hop", hop(lambda h: h ^ {30})),
    "bit-missing": drop("PlaceBit"),
    "place-failed": flip("PlaceCas", "ok", lambda e: e["ok"]),
    "place-other-slot": more("PlaceCas", "slot"),
    "place-live-address": put("PlaceCas", "node", 2, lambda e: e["ok"] and e["node"] > 4),
    "failed-place-live-address": put("PlaceCas", "node", 2, lambda e: not e["ok"] and e["node"] > 4),
    "release-bits": put("Release", "hop", hop(lambda h: h ^ {30})),
    "release-missing": drop("Release"),
    "unlink-other": more("HeldUnlink", "slot"),
    "retire-missing": drop("Retire"),
    "retire-twice": again("Retire"),
    "count-in-other": more("CountIn", "count"),
    "count-out-other": more("CountOut", "prev"),
    "own-value-other": more("ReadOwn", "val"),
    "reserved-other-slot": more("ReservedFill", "slot"),
    "reserved-drop-missing": drop("ReservedDrop"),
    # a displacement
    "move-from-reserved-free": put("MoveLoad", "node", 0, lambda e: e["node"] == -1),
    "move-gone-same": flip("MoveSame", "same", lambda e: not e["same"]),
    "move-link-won": flip("MoveLink", "ok", lambda e: not e["ok"]),
    "move-link-missing": drop("MoveLink", lambda e: e["ok"]),
    "move-stamp-missing": drop("MoveStamp"),
    "move-stamp-same": put("MoveStamp", "s", lambda e: e["s"] - 1),
    "move-order": swap("MoveStamp"),
    "move-free-missing": drop("MoveFree"),
    # a resize, a clear
    "latch-missing": drop("ResizeLatch", lambda e: e["ok"]),
    "hold-missing": drop("HoldHome"),
    "copy-one-less": put("Copy", "nodes", lambda e: e["nodes"][:-1], lambda e: e["ok"]),
    "copy-other-value": put("Copy", "nodes", lambda e: [e["nodes"][0][:3] + [1]] + e["nodes"][1:],
                            lambda e: e["ok"] and e["nodes"]),
    "copy-did-not-fit": flip("Copy", "ok", lambda e: e["ok"]),
    "publish-order": swap("Publish"),
    "table-retire-missing": drop("TableRetire"),
    "failed-shrink-other": more("FailedShrink", "shk"),
    "give-missing": drop("GiveHome"),
    "clear-slot-other": put("ClearSlot", "node", 0, lambda e: e["node"] > 0),
    "clear-bits-missing": drop("ClearBits"),
    "clear-latch-missing": drop("ClearLatch"),
    # what a call answers and what a walk yields
    "get-other": more("Return", "ans", answered("get")),
    "get-lost": put("Return", "ans", 0, answered("get")),
    "remove-other": more("Return", "ans", answered("remove")),
    "claim-other": put("Return", "ans", 0, answered("claim")),
    "insert-other": put("Return", "ans", 0, answered("insert")),
    "walk-value-other": more("IterSlot", "val", lambda e: e["got"]),
    "walk-entry-missed": flip("IterSlot", "got", lambda e: e["got"]),
    "walk-entry-twice": flip("IterSlot", "got", lambda e: e["node"] > 0 and not e["got"]),
}

changes = {"chained": CHAINED, "hopscotch": HOPSCOTCH}[traces[0][1]["map"]]
for name, change in changes.items():
    for src, trace in traces:
        t = copy.deepcopy(trace)
        try:
            change(t["events"])
        except Absent:
            continue
        (out / f"{src.stem}.{name}.json").write_text(json.dumps(t, separators=(",", ":")) + "\n")
        break
    else:
        sys.exit(f"tamper.py: none of the traces has an event for {name}")
print(f"{len(changes)} tampered copies in {out}")
