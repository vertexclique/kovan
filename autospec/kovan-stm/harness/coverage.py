#!/usr/bin/env python3
"""coverage.py <trace.json> ...: what the recorded runs reached, as trace-coverage.md. Give it
the traces that validate (../traces/*.json) and those of the findings
(../traces/findings/*.json), which Trace_finding.cfg accepts; the counts are of their events.

    python3 coverage.py ../traces/*.json ../traces/findings/*.json > trace-coverage.md"""
import json, sys
from collections import Counter, defaultdict
from pathlib import Path

# The actions of base.tla: the event that records one, whether anything it writes can be
# read in the code, and what drives and observes it.
ACTIONS = {
    "Begin": ("Begin", True, "`Transaction::new` loads the clock; the value it got"),
    "LoadWord": ("LoadWord", True, "`load`, first look; the word it got"),
    "LoadPtr": ("LoadPtr", True, "`load`; the number of the node it got"),
    "LoadAgain": ("LoadAgain", True, "`load`, second look; the word it got"),
    "EndOk": ("Commit", True, "entry of `commit`, or its read-only return; the keys of the write set"),
    "EndFail": ("EndFail", False, "the closure returned `Err` or unwound; recorded by the closure"),
    "Nest": ("Nest", False, "the closure calls `try_atomically`; recorded by the closure"),
    "LockLoad": ("LockLoad", True, "`commit`, before a lock; the word it got"),
    "LockCas": ("LockCas", True, "`commit`, the compare-exchange; the word it found, whether it won"),
    "AbortUnlock": ("AbortUnlock", True, "`unlock`; the word the `fetch_and` found"),
    "ClockBump": ("ClockBump", True, "`commit`; the value the `fetch_add` found"),
    "Validate": ("Validate", True, "`commit`, one read entry; the word it got"),
    "Swap": ("Swap", True, "`Write::commit`; the node that came out, the node that went in"),
    "Retire": ("Retire", True, "`Write::commit`, right before the call; the node handed over"),
    "Destructor": ("Destructor", False, "a destructor that kovan runs inside that call starts a transaction; recorded by the destructor"),
    "RetirePanics": ("Panic", False, "a destructor that kovan runs inside that call panics, kovan without `std`; recorded by the destructor"),
    "Unlock": ("Unlock", True, "`Write::commit`; the version stored"),
    "CommitEnd": ("CommitEnd", False, "`commit` after its hooks; that the commit hook ran, once"),
    "AbortEnd": ("AbortEnd", False, "`Drop for Transaction` after its hooks; that the rollback hook ran, once"),
}
PATHS = [
    ("1", "a first look finds the variable locked"), ("1", "a first look finds a version above the read version"),
    ("1", "a second look finds the variable locked"), ("1", "a second look finds another version"),
    ("1", "a repeated load is answered"), ("1", "a closure goes on after a refused load"),
    ("2", "a commit meets a held lock, holding none"), ("2", "a commit meets a held lock and gives back its own"),
    ("2", "a compare-exchange fails, the word is looked at again"),
    ("2", "the version locked is newer than the one read"),
    ("2", "a validation finds a lock"), ("2", "a validation finds a newer version"), ("2", "a validation passes"),
    ("3", "a destructor's transaction inside a commit commits"),
    ("3, STM-1", "a destructor's transaction meets a lock of the commit it runs in"),
    ("3, STM-2", "a destructor's panic leaves a commit"),
    ("4", "a closure's transaction and the one around it both commit"),
    ("4, STM-4", "a transaction is undone by one its closure ran"),
    ("5, STM-3", "a transaction meets a version of another engine"),
    ("6", "a closure ends with `Err` or a panic of its own"), ("6", "a read-only transaction commits"),
]

events, traces, found, where = Counter(), defaultdict(set), Counter(), defaultdict(set)
overlapping = total = 0

def see(path, name):
    assert any(path == p for _, p in PATHS), path
    found[path] += 1
    where[path].add(name.rsplit("-", 1)[0])

def walk(name, es, several):
    """One thread's events; `several`: the run has more than one engine. The stack holds the
    thread's attempts under way, the innermost last."""
    stack = []
    for i, e in enumerate(es):
        kind, f = e["event"], stack[-1] if stack else None
        after = es[i + 1]["event"] if i + 1 < len(es) else "none"
        if kind == "Begin":
            if f and f["over"]:
                f = stack.pop()
            stack.append({"rs": {}, "held": set(), "over": False, "place": f["place"] if f and f["over"] else "top",
                          "refused": False, "inner": set(), "ok": 0})
            if len(stack) > 1 and stack[-1]["place"] == "top":
                stack[-1]["place"] = stack[-2].get("starts", "top")
            stack[-1]["rv"] = e["rv"]
            continue
        while f and f["over"] and len(stack) > 1:       # the inner transaction is over: back to the outer
            stack.pop(); f = stack[-1]
        if kind in ("Nest", "Destructor"):
            f["starts"] = kind
        elif kind in ("LoadWord", "LoadAgain"):
            newer = e["ver"] > f["rv"] if kind == "LoadWord" else e["ver"] != f["seen"]
            look = "first" if kind == "LoadWord" else "second"
            if e["locked"]:
                see(f"a {look} look finds the variable locked", name)
            elif newer:
                see("a first look finds a version above the read version" if look == "first" else "a second look finds another version", name)
                if several:
                    see("a transaction meets a version of another engine", name)
            elif look == "second":
                if e["x"] in f["rs"]:
                    see("a repeated load is answered", name)
                f["rs"].setdefault(e["x"], e["ver"])
            f["seen"] = e["ver"]
            if e["locked"] or newer:
                if after not in ("EndFail", "none"):
                    see("a closure goes on after a refused load", name)
                f["refused"] = after == "EndFail"
        elif kind == "EndFail":
            if not f["refused"]:
                see("a closure ends with `Err` or a panic of its own", name)
        elif kind == "Commit" and not e["ws"]:
            see("a read-only transaction commits", name)
            f["over"] = True
        elif kind in ("LockLoad", "LockCas") and e["locked"]:
            if f["place"] == "Destructor" and e["x"] in stack[-2]["held"]:
                see("a destructor's transaction meets a lock of the commit it runs in", name)
            see("a commit meets a held lock" + (" and gives back its own" if f["held"] else ", holding none"), name)
        elif kind == "LockCas":
            if not e["won"]:
                see("a compare-exchange fails, the word is looked at again", name)
            else:
                f["held"].add(e["x"])
                if e["ver"] > f["rs"].get(e["x"], e["ver"]):
                    see("the version locked is newer than the one read", name)
                    if e["x"] in f["inner"]:
                        see("a transaction is undone by one its closure ran", name)
        elif kind == "Validate":
            see("a validation finds a lock" if e["locked"] else
                "a validation finds a newer version" if e["ver"] > f["rs"][e["x"]] else "a validation passes", name)
        elif kind == "Unlock":
            f["held"].discard(e["x"])
            for g in stack[:-1]:
                g["inner"].add(e["x"])
        elif kind == "Panic":
            see("a destructor's panic leaves a commit", name)
        elif kind in ("CommitEnd", "AbortEnd"):
            f["over"] = True
            if kind == "CommitEnd" and f["place"] == "Destructor":
                see("a destructor's transaction inside a commit commits", name)
            elif kind == "CommitEnd" and len(stack) > 1:
                stack[-2]["ok"] = 1
            elif kind == "CommitEnd" and f["ok"]:
                see("a closure's transaction and the one around it both commit", name)

for file in sys.argv[1:]:
    trace, name = json.loads(Path(file).read_text()), Path(file).stem
    for t, es in trace["events"].items():
        others = [f for u, fs in trace["events"].items() if u != t for f in fs]
        for e in es:
            events[e["event"]] += 1
            traces[e["event"]].add(name.rsplit("-", 1)[0])
            overlapping += any(e["start"] <= f["end"] and f["start"] <= e["end"] for f in others)
            total += 1
        walk(name, es, len(set(trace["engines"].values())) > 1)

covered = [a for a, (e, _, _) in ACTIONS.items() if events[e]]
read = [a for a in covered if ACTIONS[a][1]]
n = len(ACTIONS)
print(f"Real coverage: {len(covered)}/{n} ({100 * len(covered) / n:.1f}%); {len(read)}/{n} without event-only actions")
print(f"""
Written by `coverage.py` from {len(sys.argv) - 1} traces with {total} events, {overlapping} of them in an interval that
overlaps one of another thread's. All of them are accepted from the first event to the last:
those of `../traces/` by `../spec/Trace.cfg`, with every invariant, those of
`../traces/findings/` by `../spec/Trace_finding.cfg` (`../traces/RESULTS.txt`).

What an atomic operation leaves behind is fixed by the operation (a swap, a `fetch_add`), so
an event has what the operation found or returned, and what it stored. The next operation on
the same word reads it back, and the validation compares that.

## Actions

| Action | Status | Driven and observed by | Events | Scenarios |
|---|---|---|---|---|""")
for a, (e, readable, text) in ACTIONS.items():
    status = "not covered" if not events[e] else "covered" if readable else "event only"
    print(f"| {a} | {status} | {text} | {events[e]} | {', '.join(sorted(traces[e]))} |")
print("""
An event-only action writes nothing that another thread can read, and nothing the code
keeps: only where its thread is.

## Unobservable Fields

| Field | Why it has no code counterpart |
|---|---|
| `owner`, `gone`, `hist`, `odd`, and `bf` of an attempt | history, for the invariants |
| `made`, `inner`, `over` | the bounds of a configuration; without limit in a trace |
| `chain` | the order of the installs of a variable. Its last element is the node installed, which `LoadPtr` and `Swap` read |
| `olds`, `todo` of an attempt | which steps are left; the order of the events checks it |

## Bug-Relevant Paths

The scenarios are those of `../modeling-brief.md`, the STM numbers its defect ledger. STM-5 (a
commit hook that panics) is a question of code reading, not of the model; its test is in
`../repro`.

| Scenario or ledger row | Path | Times | Traces that reach it |
|---|---|---|---|""")
for scenario, path in PATHS:
    print(f"| {scenario} | {path} | {found[path]} | {', '.join(sorted(where[path])) or 'none'} |")
