#!/usr/bin/env python3
"""tamper.py <trace.json> <directory>: copies of a trace that validates, each with one
recorded observation changed, one event removed, or two events swapped. Negative controls:
the validation has to refuse every one of them, or a check has no teeth. A change is left
out when the trace has no event for it (skew has no lock met while another is held, say);
the script says which."""
import copy, json, sys
from pathlib import Path

src, out = Path(sys.argv[1]), Path(sys.argv[2])
trace = json.loads(src.read_text())
out.mkdir(parents=True, exist_ok=True)

class Missing(Exception):
    pass

def first(events, name, where=lambda e, rest: True):
    """The first event of that name, with its thread, for which `where` holds: it gets the
    event and those of its thread after it."""
    for t in sorted(events):
        es = events[t]
        for i, e in enumerate(es[:-1]):
            if e["event"] == name and where(e, es[i + 1:]):
                return t, i
    raise Missing(name)

def put(name, field, value, *where):
    def change(events):
        t, i = first(events, name, *where)
        e = events[t][i]
        e[field] = value(e[field]) if callable(value) else value
    return change

def flip(name, field, *where):
    return put(name, field, lambda v: not v, *where)

def more(name, field, *where):
    return put(name, field, lambda v: v + 1, *where)

def remove(name, *where):
    def change(events):
        t, i = first(events, name, *where)
        del events[t][i]
    return change

def swap(name, *where):
    """The event and the one after it change places, and intervals."""
    def change(events):
        t, i = first(events, name, *where)
        es = events[t]
        a, b = es[i], es[i + 1]
        a["start"], a["end"], b["start"], b["end"] = b["start"], b["end"], a["start"], a["end"]
        es[i], es[i + 1] = b, a
    return change

def then(name):
    return lambda e, rest: rest[0]["event"] == name

def won(e, rest):
    return e["won"]

def locks_both(e, rest):
    """A commit of two variables that gets as far as the second one's lock. One that fails
    before that did nothing a commit of the first variable alone would not have done."""
    for r in rest:
        if r["event"] in ("CommitEnd", "AbortEnd"):
            return False
        if r["event"] == "LockLoad" and len(e["ws"]) == 2 and r["x"] == e["ws"][1]:
            return True

changes = {
    "begin-other-clock": more("Begin", "rv"),
    "load-other-version": more("LoadWord", "ver", then("LoadPtr")),
    "load-was-locked": flip("LoadWord", "locked", then("LoadPtr")),
    "load-other-node": more("LoadPtr", "node"),
    "load-again-other-version": more("LoadAgain", "ver"),
    "load-again-missing": remove("LoadAgain"),
    "commit-other-set": put("Commit", "ws", lambda ws: ws[:1], locks_both),
    "lock-other-version": more("LockLoad", "ver"),
    "lock-lost": flip("LockCas", "won", won),
    "lock-missing": remove("LockCas", won),
    "clock-other": more("ClockBump", "old"),
    "clock-before-lock": swap("LockCas", lambda e, rest: e["won"] and then("ClockBump")(e, rest)),
    "validate-locked": flip("Validate", "locked", lambda e, rest: not e["locked"]),
    "validate-missing": remove("Validate", then("Swap")),
    "swap-other-old": more("Swap", "old"),
    "retire-other-node": more("Retire", "node"),
    "unlock-other-version": more("Unlock", "ver"),
    "unlock-before-swap": swap("Swap"),
    "unlock-missing": remove("Unlock"),
    "abort-keeps-lock": remove("AbortUnlock"),
    "abort-other-word": flip("AbortUnlock", "locked"),
    "commit-hook-missing": remove("CommitHook"),
    "commit-hook-under-lock": swap("Unlock", then("CommitHook")),
    "rollback-hook-missing": remove("RollbackHook"),
    "failed-end-missing": remove("EndFail"),
    "nested-start-missing": remove("Nest"),
    "destructor-start-missing": remove("Destructor"),
    "destructor-before-retire": swap("Retire", then("Destructor")),
    "rollback-for-commit": put("CommitHook", "event", "RollbackHook"),
}
made, left_out = 0, []
for name, change in changes.items():
    t = copy.deepcopy(trace)
    try:
        change(t["events"])
    except Missing:
        left_out.append(name)
        continue
    (out / f"{src.stem}.{name}.json").write_text(json.dumps(t, separators=(",", ":")) + "\n")
    made += 1
print(f"{made} tampered copies of {src.name} in {out}" + (f"; no event for {', '.join(left_out)}" if left_out else ""))
