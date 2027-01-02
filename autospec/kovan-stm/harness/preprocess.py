#!/usr/bin/env python3
"""preprocess.py <directory of <thread>.ndjson> <out.json>: one trace for TLC.

Every thread's events in the order the thread made them. Numbers that mean something only
within their run are replaced:
  clock readings             their ranks over the whole run (the order of two readings is all
                             the validation uses)
  addresses of variables     their ranks (the order the commits take locks in)
  addresses of engines       1, 2, ...
  the recorder's nodes       1, 2, ... (0 stays: the node a variable is created with)
  versions, clock values     their half (the code counts in twos)
A compare-exchange that failed although it found what it expected (compare_exchange_weak
may) changed nothing and is left out."""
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

def ranks(values, first=0):
    return {v: i for i, v in enumerate(sorted(values), first)}

spurious = 0
for name, es in events.items():
    keep = []
    for e in es:
        if e["event"] == "LockCas":
            want = e.pop("want")
            if not e["won"] and not e["locked"] and e["ver"] == want:
                spurious += 1
                continue
        keep.append(e)
    events[name] = keep
all_events = [e for es in events.values() for e in es]
times = ranks({e[k] for e in all_events for k in ("start", "end")})
places = ranks({e["x"] for e in all_events if "x" in e} | {x for e in all_events for x in e.get("ws", [])}, 1)
NODES = {"LoadPtr": ["node"], "Swap": ["old", "new"], "Retire": ["node"]}
VERSIONS = {"Begin": ["rv"], "ClockBump": ["old"], "LoadWord": ["ver"], "LoadAgain": ["ver"], "LockLoad": ["ver"],
            "LockCas": ["ver"], "AbortUnlock": ["ver"], "Validate": ["ver"], "Unlock": ["ver"]}
# The engine of each thread, numbered; the model gives a thread one.
engines = ranks({e["engine"] for e in all_events if "engine" in e}, 1)
engine_of = {}
for t, es in events.items():
    used = {engines[e.pop("engine")] for e in es if "engine" in e}
    if len(used) > 1:
        sys.exit(f"preprocess.py: {src}: {t} uses {len(used)} engines")
    engine_of[t] = used.pop() if used else 1
nodes = ranks({e[k] for e in all_events for k in NODES.get(e["event"], [])} | {0})
for e in all_events:
    e["start"], e["end"] = times[e["start"]], times[e["end"]]
    if "x" in e:
        e["x"] = places[e["x"]]
    if "ws" in e:
        e["ws"] = sorted(places[x] for x in e["ws"])
    for k in NODES.get(e["event"], []):
        e[k] = nodes[e[k]]
    for k in VERSIONS.get(e["event"], []):
        if e[k] % 2:
            sys.exit(f"preprocess.py: {src}: an odd version: {e}")
        e[k] //= 2
out.write_text(json.dumps({"variables": len(places), "engines": engine_of, "events": events}, separators=(",", ":")) + "\n")

kinds = {}
for e in all_events:
    kinds[e["event"]] = kinds.get(e["event"], 0) + 1
# How much of the run was concurrent: events whose interval overlaps one of another thread.
overlap = sum(any(e["start"] <= f["end"] and f["start"] <= e["end"] for u, fs in events.items() if u != t for f in fs)
              for t, es in events.items() for e in es)
print(f"{out.name}: {len(events)} threads, {len(places)} variables, {len(all_events)} events ({overlap} overlap one of another thread"
      + (f", {spurious} spurious exchanges left out" if spurious else "") + "); "
      + ", ".join(f"{k} {v}" for k, v in sorted(kinds.items())))
