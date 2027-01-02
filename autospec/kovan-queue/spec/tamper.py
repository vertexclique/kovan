#!/usr/bin/env python3
"""tamper.py <directory> <trace.json> ...: copies of traces that validate, each with one
recorded observation changed, one event removed, doubled or moved, or two events swapped.
Of a run that takes the path of a finding, one copy that no longer names the invariants it breaks.
Negative controls: the validation has to refuse every one of them, or a check has no teeth."""
import copy, json, sys
from pathlib import Path

out = Path(sys.argv[1])
out.mkdir(parents=True, exist_ok=True)

class NotThere(Exception):
    pass

def find(events, name, pred, last=False):
    hits = [(t, i) for t in sorted(events) for i, e in enumerate(events[t]) if e["event"] == name and pred(e)]
    if not hits:
        raise NotThere(name)
    return hits[-1 if last else 0]

def every(_):
    return True

def alter(name, change, pred=every):
    def go(run):
        t, i = find(run["events"], name, pred)
        change(run["events"][t][i])
    return go

def put(name, field, value, pred=every):
    return alter(name, lambda e: e.update({field: value(e[field]) if callable(value) else value}), pred)

def remove(name, pred=every):
    def go(run):
        t, i = find(run["events"], name, pred)
        del run["events"][t][i]
    return go

def double(name, pred=every):
    def go(run):
        t, i = find(run["events"], name, pred)
        run["events"][t].insert(i, copy.deepcopy(run["events"][t][i]))
    return go

def swap(name, pred=every):
    def go(run):
        t, i = find(run["events"], name, pred)
        es = run["events"][t]
        a, b = es[i], es[i + 1]
        a["start"], a["end"], b["start"], b["end"] = b["start"], b["end"], a["start"], a["end"]
        es[i], es[i + 1] = b, a
    return go

def late(name, pred=every):
    """The event as if it had happened after every other one."""
    def go(run):
        end = max(e["end"] for es in run["events"].values() for e in es) + 1
        t, i = find(run["events"], name, pred)
        run["events"][t][i].update(start=end, end=end)
    return go

def more(x):
    return x + 1

def flip(x):
    return not x

CHANGES = {
    "array": {
        "value-other": put("PopValue", "v", more),
        "value-given-other": put("PushValue", "v", more),
        "stamp-seen-other": put("PushLoadStamp", "stamp", more),
        "stamp-stored-other": put("PopStamp", "stamp", more),
        "tail-other": put("PushLoadTail", "pos", more),
        "head-other": put("PushLoadHead", "pos", more),
        "push-cas-flipped": put("PushCas", "ok", flip, lambda e: e["ok"]),
        "pop-cas-flipped": put("PopCas", "ok", flip, lambda e: e["ok"]),
        "none-for-a-value": put("Returned", "r", "none", lambda e: e["r"] == "some"),
        "ok-for-full": put("Returned", "r", "ok", lambda e: e["r"] == "full"),
        "stamp-store-missing": remove("PushStamp"),
        "value-after-stamp": swap("PopValue"),
        "stamp-store-late": late("PushStamp"),
    },
    "seg": {
        "value-other": put("PopTake", "v", more, lambda e: e["state"] == 1),
        "cell-other": put("PopTake", "state", 0, lambda e: e["state"] == 1),
        "claim-other": put("PushClaim", "i", more),
        "head-word-other": put("ViewHead", "i", more),
        "land-flipped": put("PushLand", "ok", flip, lambda e: e["ok"]),
        "link-flipped": put("PushLink", "ok", flip, lambda e: e["ok"]),
        "successor-other": put("DrainLoadNext", "next", more),
        "head-segment-other": put("PopLoadHead", "seg", more),
        "word-to-the-first-cell": alter("AdvanceWordCas", lambda e: e["to"].update(i=0)),
        "pointer-step-missing": remove("AdvancePointer"),
        "retire-missing": remove("CatchHeadCas", lambda e: e["ok"]),
        "freed-twice": double("Free"),
        "freed-while-linked": lambda run: put("Free", "seg", run["config"]["nodes"])(run),
        "none-for-a-value": put("Returned", "r", "none", lambda e: e["r"] == "some"),
        "drop-count-other": put("DropQueue", "values", more),
        "leak-at-drop": put("DropQueue", "segments", lambda n: n - 1),
    },
    "disruptor": {
        "claim-other": put("Claim", "seq", more),
        "claim-after-list": swap("Claim"),
        "gate-other": put("Gate", "seq", more),
        "gate-missing": remove("Gate"),
        "event-other": put("Handle", "v", more),
        "handled-twice": double("Handle"),
        "handled-missing": remove("Handle"),
        "batch-end-other": put("Handle", "last", flip),
        "sequence-other": put("StoreSequence", "seq", more),
        "sequence-before-event": swap("Handle", lambda e: e["last"]),
        "publish-late": late("Publish"),
        "alert-other": put("CloseAlert", "k", more),
        "not-alerted": put("RunAlerted", "alerted", False),
        "published-early": alter("BarrierCheck", lambda e: e.update(found=e["seq"]), lambda e: e["found"] != e["seq"]),
        "signal-missing": remove("SignalNotify"),
        "lock-missing": remove("BlockLock"),
        "woken-by-nobody": swap("BlockAlert", lambda e: not e["alerted"]),
    },
}
UNNAMED = {"breaks-unnamed": lambda run: run["config"].update(breaks=[])}
made = 0
for path in map(Path, sys.argv[2:]):
    trace = json.loads(path.read_text())
    skipped = []
    for name, change in (UNNAMED if trace["config"]["breaks"] else CHANGES[trace["config"]["module"]]).items():
        run = copy.deepcopy(trace)
        try:
            change(run)
        except NotThere as event:
            skipped.append(f"{name} (no such {event})")
            continue
        (out / f"{path.stem}.{name}.json").write_text(json.dumps(run, separators=(",", ":")) + "\n")
        made += 1
    if skipped:
        print(f"{path.stem}: not made: {', '.join(skipped)}")
print(f"{made} tampered copies of {len(sys.argv) - 2} traces in {out}")
