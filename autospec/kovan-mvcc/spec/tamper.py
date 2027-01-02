#!/usr/bin/env python3
"""tamper.py <directory of validated traces> <directory>: copies of the first trace of a scenario,
each with one recorded observation changed, one event removed, or two events swapped. Negative
controls: the validation has to refuse every one of them, or a check has no teeth."""
import copy, json, sys
from pathlib import Path

src, out = Path(sys.argv[1]), Path(sys.argv[2])
out.mkdir(parents=True, exist_ok=True)

def first(trace, name, pred=lambda e: True):
    for t in sorted(trace["events"]):
        for i, e in enumerate(trace["events"][t]):
            if e["event"] == name and pred(e):
                return trace["events"][t], i
    raise LookupError(name)

def put(name, pred=lambda e: True, **fields):
    """Changes fields of an event; a function is given the old value."""
    def change(trace):
        es, i = first(trace, name, pred)
        for f, v in fields.items():
            es[i][f] = v(es[i][f]) if callable(v) else v
    return change

def remove(name, pred=lambda e: True):
    def change(trace):
        es, i = first(trace, name, pred)
        del es[i]
    return change

def swap(name):
    """The event and the thread's next one trade places and times."""
    def change(trace):
        es, i = first(trace, name)
        a, b = es[i], es[i + 1]
        a["start"], a["end"], b["start"], b["end"] = b["start"], b["end"], a["start"], a["end"]
        es[i], es[i + 1] = b, a
    return change

def final(field, change_it):
    def change(trace):
        es, i = first(trace, "Final")
        change_it(es[i][field])
    return change

def a_walk_misses_an_entry(trace):
    """The collector's walk does not report a transaction that was registered all along."""
    es = trace["events"]["gc"]
    everything = [e for events in trace["events"].values() for e in events]
    for i, e in enumerate(es):
        if e["event"] != "GcWalk":
            continue
        load = max(j for j in range(i) if es[j]["event"] == "GcLoad")
        mark = min(j for j in range(i, len(es)) if es[j]["event"] == "GcMark")
        there = [x for x in everything if x["event"] == "BgReg1" and x["x"] == e["u"] and x["end"] < es[load]["start"]]
        gone = [x for x in everything if x["event"] == "CmUnreg" and x["x"] == e["u"] and x["start"] < es[mark]["end"]]
        if there and not gone:
            es[load]["met"].remove(e["u"])
            del es[i]
            return
    raise LookupError("a walk past a transaction that stays")

more = lambda v: v + 1
held = lambda e: e["holder"] != 0
free = lambda e: e["holder"] == 0
found = lambda e: e["rts"] != 0
changes = {
    "transfer": {
        "timestamp-other": put("Ts", ts=more),
        "issued-other": put("Max", prev=more),
        "bound-other": put("OpBegin", bound=more),
        "lock-was-free": put("PwLock", held, holder=0),
        "lock-was-held": put("PwLock", lambda e: free(e) and e["x"] > 1, holder=1),
        "record-missed": put("PwCheck", found, rts=0, rkind="none"),
        "read-older": put("RdRec", found, rts=0, rkind="none"),
        "read-past-lock": put("RdLock", lambda e: e["then"] == "wait", then="go"),
        "value-other": put("Got", lambda e: e["val"] > 0, val=more),
        "data-missing": put("RdData", found=False),
        "commit-ts-other": put("CpPut", ts=more),
        "unlock-before-record": swap("CpPut"),
        "secondary-stays-locked": remove("CsDel"),
        "answer-other": put("Answer", lambda e: e["err"] != "", err=""),
        "final-lock": final("locks", lambda v: v.__setitem__(0, 1)),
        "final-record-gone": final("recs", lambda v: v[0].pop()),
        "final-data-left": final("data", lambda v: v[0].append(9999)),
        "final-still-active": final("active", lambda v: v.__setitem__(0, 1)),
        "final-still-in-flight": final("inflight", lambda v: v.__setitem__(0, 1)),
    },
    "skew": {
        "mutex-kept": remove("CmSunlock"),
        "validation-passed": put("SsVal", found, rts=0, rkind="none"),
        "level-other": put("OpBegin", lvl="RR"),
    },
    "collect": {
        "watermark-other": put("GcMark", w=more),
        "walk-misses-one": a_walk_misses_an_entry,
        "removed-other": put("GcWrites", removed=more),
        "keep-other": put("GcDataKeep", keep=more),
        "data-removed-other": put("GcDataCut", removed=more),
    },
    "external": {
        "horizon-other": put("Horizon", hz=more),
        "epoch-other": put("SrE2", epoch=more),
        "mark-missing": remove("ApMark"),
    },
    "unwind": {"no-unwinding": remove("Unwind")},
    "locks": {
        "claim-was-free": put("Claim", held, holder=0),
        "insert-over-other": put("Insert", holder=lambda h: h % 3 + 1),
        "unlock-other": put("Unlock", holder=lambda h: h % 3 + 1),
    },
}
n = 0
for scenario, list_ in changes.items():
    trace = json.loads((src / f"{scenario}-1.json").read_text())
    for name, change in list_.items():
        t = copy.deepcopy(trace)
        try:
            change(t)
        except LookupError as e:
            sys.exit(f"tamper.py: {scenario}-1.json: {name}: no {e} to change")
        (out / f"{scenario}-1.{name}.json").write_text(json.dumps(t, separators=(",", ":")) + "\n")
        n += 1
print(f"{n} tampered copies in {out}")
