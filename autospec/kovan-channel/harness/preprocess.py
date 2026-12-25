#!/usr/bin/env python3
"""preprocess.py <directory of <thread>.ndjson and header.json> <out.json>: one trace for TLC.

The channels, and every thread's events in the order the thread made them, with the clock
readings of the whole run replaced by their ranks (the order of two readings is all the
validation uses)."""
import json, sys
from pathlib import Path

src, out = Path(sys.argv[1]), Path(sys.argv[2])
events = {}
for f in sorted(src.glob("*.ndjson")):
    events[f.stem] = [json.loads(line) for line in f.read_text().splitlines() if line]
if not events:
    sys.exit(f"preprocess.py: no trace in {src}")
for name, es in events.items():
    for a, b in zip(es, es[1:]):
        if not (a["start"] <= a["end"] <= b["start"]):
            sys.exit(f"preprocess.py: {src}: {name}: events out of order: {a} then {b}")
trace = json.loads((src / "header.json").read_text())
if "clock" in trace:
    # What clock.tla leaves out: the queue inside a clock's channel and its wait list, which stay
    # empty, and the signal a select! waits on, which nobody wakes (the end of its wait, when its
    # deadline has passed, is a Sleep there).
    kept = {"OpStart", "OpPoll", "OpReturn", "DueLoad", "ClockRead", "TakeSwap", "Sleep", "Fire"}
    for name, es in events.items():
        for e in es:
            if e["event"] == "WaitClock" and e["over"]:
                e["event"] = "Sleep"
        events[name] = [e for e in es if e["event"] in kept]
ranks = {t: i for i, t in enumerate(sorted({e[k] for es in events.values() for e in es for k in ("start", "end")}))}
for es in events.values():
    for e in es:
        e["start"], e["end"] = ranks[e["start"]], ranks[e["end"]]
out.write_text(json.dumps(trace | {"events": events}, separators=(",", ":")) + "\n")
kinds = {}
for es in events.values():
    for e in es:
        kinds[e["event"]] = kinds.get(e["event"], 0) + 1
print(f"{out.name}: {len(events)} threads, {sum(map(len, events.values()))} events; " +
      ", ".join(f"{k} {v}" for k, v in sorted(kinds.items())))
