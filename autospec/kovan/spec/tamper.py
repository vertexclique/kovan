#!/usr/bin/env python3
"""tamper.py <trace.json[.gz]> <directory>: copies of a trace that validates, each with one
recorded observation changed, one event removed or repeated, or two events swapped.
Negative controls: the validation has to refuse every one of them, or a check has no
teeth. A trace in which a value was placed in a slot (the scenario kept_guard) gets the
changes of the retirement, any other those of the first use."""
import copy, gzip, json, sys
from pathlib import Path

src, out = Path(sys.argv[1]), Path(sys.argv[2])
trace = json.loads(gzip.decompress(src.read_bytes()) if src.suffix == ".gz" else src.read_bytes())
stem = src.name.split(".")[0]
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

def repeat(name, pred=lambda e: True):
    def change(events):
        t, i = first(events, name, pred)
        events[t].insert(i, dict(events[t][i]))
    return change

def swap(name, pred=lambda e: True):
    """The event and the one after it, each in the other's interval."""
    def change(events):
        t, i = first(events, name, pred)
        es = events[t]
        a, b = es[i], es[i + 1]
        a["start"], a["end"], b["start"], b["end"] = b["start"], b["end"], a["start"], a["end"]
        es[i], es[i + 1] = b, a
    return change

first_use = {
    "table-not-zero": put("TableBuild", "nonzero", 1),
    "table-won-flipped": flip("TablePublish", "won", lambda e: e["won"]),
    "page-won-flipped": flip("PagePublish", "won", lambda e: e["won"]),
    "page-not-whole": put("PagePublish", "whole", 127),
    "group-not-zeroed": put("GroupZero", "nonzero", 3, lambda e: e["g"] == 5),
    "group-help-missing": remove("GroupHelp", lambda e: e["g"] == 9),
    "group-order": swap("GroupZero"),
    "id-cas-flipped": flip("TidFreshCas", "ok", lambda e: e["ok"]),
    "id-other": put("ClaimDone", "tid", 77),
    "release-other": put("CleanupSettle", "tid", 77),
    "epoch-other": put("EnterReadEpoch", "epoch", 2),
    "exchange-other": put("ActExchange", "prev", "empty"),
    "leave-order": swap("LeaveMark"),
    "handed-other": put("TidLoadHandedOut", "handed", 9),
}
retirement = {
    "loaded-other": put("Loaded", "n", ["t1", 2], lambda e: e["n"] != ["t1", 2]),
    "swapped-other": put("ReplaceSwap", "old", ["t1", 2]),
    "birth-other": put("NodeNew", "birth", 9),
    "advance-other": put("EpochAdvance", "epoch", 9),
    "scan-short": put("ScanReadMax", "max", 1),
    "scan-word-other": put("ScanFirst", "first", "inv", lambda e: e["first"] != "inv"),
    "scan-era-flipped": flip("ScanEra", "covers", lambda e: e["covers"]),
    "scan-min-other": put("ScanEra", "min", 9),
    "slot-left": flip("InsertCheckFirst", "left"),
    "slot-era-flipped": flip("InsertCheckEra", "covers"),
    "insert-other": put("InsertExchange", "prev", "inv", lambda e: e["prev"] != "inv"),
    "insert-missing": remove("InsertExchange"),
    "link-flipped": flip("InsertLink", "ok"),
    "slot-tagged": flip("InsertCheckTag", "left"),
    "count-other": put("InsertAdjust", "refs", 0),
    "adjust-missing": remove("InsertAdjust"),
    "walk-ends-early": flip("TravSwap", "last"),
    "free-flipped": flip("TravDec", "free"),
    "freed-early": swap("TravDec", lambda e: e["free"]),
    "freed-twice": repeat("Freed"),
    "freed-never": remove("Freed"),
}
changes = retirement if any(e["event"] == "InsertLink" for es in trace["events"].values() for e in es) else first_use
for name, change in changes.items():
    t = copy.deepcopy(trace)
    change(t["events"])
    (out / f"{stem}.{name}.json").write_text(json.dumps(t, separators=(",", ":")) + "\n")
print(f"{len(changes)} tampered copies of {stem} in {out}")
