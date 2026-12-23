#!/usr/bin/env python3
"""tamper.py <trace.json> <directory>: copies of a trace that validates, each with one
recorded observation changed, one event removed, or two events swapped. Negative
controls: the validation has to refuse every one of them, or a check has no teeth."""
import copy, json, sys
from pathlib import Path

src, out = Path(sys.argv[1]), Path(sys.argv[2])
trace = json.loads(src.read_text())
out.mkdir(parents=True, exist_ok=True)

def first(events, name, pred=lambda e: True):
    for t in sorted(events):
        for i, e in enumerate(events[t]):
            if e["event"] == name and pred(e):
                return t, i
    sys.exit(f"tamper.py: {src}: no {name} event to change")

def flip(name, field, pred=lambda e: True):
    def change(events):
        t, i = first(events, name, pred)
        events[t][i][field] = not events[t][i][field]
    return change

def put(name, field, value, pred=lambda e: True):
    def change(events):
        t, i = first(events, name, pred)
        events[t][i][field] = value
    return change

def remove(name, pred=lambda e: True):
    def change(events):
        t, i = first(events, name, pred)
        del events[t][i]
    return change

def swap(name):
    def change(events):
        t, i = first(events, name)
        es = events[t]
        a, b = es[i], es[i + 1]
        a["start"], a["end"], b["start"], b["end"] = b["start"], b["end"], a["start"], a["end"]
        es[i], es[i + 1] = b, a
    return change

changes = {
    "table-not-zero": put("TableBuild", "nonzero", 1),
    "table-won-flipped": flip("TablePublish", "won", lambda e: e["won"]),
    "page-won-flipped": flip("PagePublish", "won", lambda e: e["won"]),
    "page-not-whole": put("PagePublish", "whole", 127),
    "group-not-zeroed": put("GroupZero", "nonzero", 3, lambda e: e["g"] == 5),
    "group-help-missing": remove("GroupHelp", lambda e: e["g"] == 9),
    "group-order": swap("GroupZero"),
    "id-cas-flipped": flip("TidFreshCas", "ok", lambda e: e["ok"]),
    "id-other": put("ClaimDone", "tid", 77),
    "release-other": put("CleanupRelease", "tid", 77),
    "epoch-other": put("EnterReadEpoch", "epoch", 2),
    "exchange-other": put("ActExchange", "prev", "empty"),
    "leave-order": swap("LeaveMark"),
    "handed-other": put("TidLoadHandedOut", "handed", 9),
}
for name, change in changes.items():
    t = copy.deepcopy(trace)
    change(t["events"])
    (out / f"{src.stem}.{name}.json").write_text(json.dumps(t, separators=(",", ":")) + "\n")
print(f"{len(changes)} tampered copies of {src.name} in {out}")
