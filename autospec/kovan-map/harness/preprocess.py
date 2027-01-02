#!/usr/bin/env python3
"""preprocess.py <directory of <thread>.ndjson and meta.json> <out.json>: one trace for TLC.

Every thread's events in the order the thread made them, with the clock readings of the whole
run replaced by their ranks (the order of two readings is all the validation uses) and the
addresses of entries and tables by small numbers. Beside them, what the trace specification
takes its constants from: the map, its first capacity, the keys, and how many entries and
tables the run made. A run that took a path the model leaves out is refused, with the reason."""
import json, sys
from pathlib import Path

src, out = Path(sys.argv[1]), Path(sys.argv[2])
meta = json.loads((src / "meta.json").read_text())
events = {}
for f in sorted(src.glob("*.ndjson")):
    events[f.stem] = [json.loads(line) for line in f.read_text().splitlines() if line]
if not events:
    sys.exit(f"preprocess.py: no trace in {src}")
# The mark of a seeded defect that acted: said below, and no part of the trace.
planted = sum(e["event"] == "Planted" for es in events.values() for e in es)
events = {name: [e for e in es if e["event"] != "Planted"] for name, es in events.items()}
everything = [e for es in events.values() for e in es]
unmodeled = sorted({e["what"] for e in everything if e["event"] == "Unmodeled"})
if unmodeled:
    sys.exit(f"preprocess.py: {src}: the run took a path the model leaves out: {', '.join(unmodeled)}")
for name, es in events.items():
    for a, b in zip(es, es[1:]):
        if not (a["start"] <= a["end"] <= b["start"]):
            sys.exit(f"preprocess.py: {src}: {name}: events out of order: {a} then {b}")
ranks = {t: i for i, t in enumerate(sorted({e[k] for e in everything for k in ("start", "end")}))}
numbers = {}


def number(address):
    """0 (no entry) and -1 (a reserved slot) stay; an address becomes the order it came up in."""
    return address if address <= 0 else numbers.setdefault(address, len(numbers) + 1)


ADDRESSES = ("node", "tab", "to", "was")          # the fields that hold an address
MAKERS = ("HeldReplace", "ReservedFill", "PlaceCas", "Link", "MarkReplace", "HeldWrite", "Copy")
made = len(events)                                 # an entry a call made and never linked
spare = 0                                          # copies of an attempt that did not fit
tabs = 1
for e in sorted(everything, key=lambda e: e["start"]):
    e["start"], e["end"] = ranks[e["start"]], ranks[e["end"]]
    for field in ADDRESSES:
        if field in e:
            e[field] = number(e[field])
    if "nodes" in e:                               # hopscotch: the copies of a whole table
        e["nodes"] = [[at, number(node), k, v] for at, node, k, v in e["nodes"]]
        made += len(e["nodes"])
        spare = max(spare, 0 if e["ok"] else made)
    elif e["event"] in MAKERS and e.get("ok", True):
        made += 1
    tabs += e["event"] == "Publish"
# One entry and one table more than the run made: a model that needs more has gone another way.
trace = {
    **meta,
    "keys": sorted({e["k"] for e in everything if e["event"] == "Call" and e["o"] not in ("iter", "clear")}),
    "nodes": made + spare + 1,
    "tabs": tabs + 1,
    "events": events,
}
out.write_text(json.dumps(trace, separators=(",", ":")) + "\n")
# How much the threads met: the changes of thread in the order of the events' starts, and the pairs
# of neighbours in that order whose intervals overlap, whose order TLC has to find.
order = sorted(((e["start"], e["end"], t) for t, es in events.items() for e in es))
changes = sum(a[2] != b[2] for a, b in zip(order, order[1:]))
overlaps = sum(a[2] != b[2] and b[0] <= a[1] for a, b in zip(order, order[1:]))
kinds = {"Planted": planted} if planted else {}
for e in everything:
    kinds[e["event"]] = kinds.get(e["event"], 0) + 1
# The steps other threads made while one held the latch.
beside = 0
for name, es in events.items():
    others = [e for other in events if other != name for e in events[other] if e["event"] not in ("Call", "Return")]
    for e in es:
        if e["event"] in ("ResizeLatch", "ClearLatch"):
            since = e["end"]
        elif e["event"] == "Unlatch":
            beside += sum(since < o["start"] and o["end"] < e["start"] for o in others)
if beside:
    kinds["Beside"] = beside
# The outcomes that some scenarios are there for (`needs` in run.sh).
OUTCOMES = {
    "LinkFrozen": lambda e, _: e.get("ok") is False and e.get("fl") == 2,       # a write lost its link to a resize
    "FreezeLost": lambda e, _: e["event"] == "FreezeCas" and not e["ok"],       # and the other way round
    "PlaceLost": lambda e, _: e["event"] == "Check" and e["fl"] == 1,           # a read's place in its chain is gone
    "StampChanged": lambda e, s: e["event"] == "LookAgain" and e["s"] != s,     # a lookup starts over after a move
    "ReservedMet": lambda e, _: e["event"] in ("LookSlot", "MoveLoad") and e["node"] == -1,
    "MoveGone": lambda e, _: e["event"] == "MoveSame" and not e["same"],        # the entry to move was written
    "MoveTaken": lambda e, _: e["event"] == "MoveLink" and not e["ok"],         # the slot to move it to was
}
for es in events.values():
    stamp = 0
    for e in es:
        stamp = e["s"] if e["event"] == "LookCtl" else stamp
        for name, seen in OUTCOMES.items():
            if seen(e, stamp):
                kinds[name] = kinds.get(name, 0) + 1
print(f"{out.name}: {len(events)} threads, {len(everything)} events, {changes} changes of thread, "
      f"{overlaps} overlaps; " +
      ", ".join(f"{k} {v}" for k, v in sorted(kinds.items())))
