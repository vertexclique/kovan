#!/usr/bin/env python3
"""coverage.py <results> <trace>...: the first line and the table of actions of
trace-coverage.md, counted from the traces that validate.sh accepted (its PASS lines in
<results>)."""
import json, re, sys
from pathlib import Path

passed = set(re.findall(r"^PASS (\S+):", Path(sys.argv[1]).read_text(), re.M))
ACTIONS = """OpBegin BgReg1 BgTs BgMax BgReg2 OpWrite OpRead RdTs RdMax RdLock RdWait RdGiveUp RdRec RdData
OpCommit PwLock PwCheck PwRel PwData SsLock SsVal CmTs CmMax CpGet CpPut CpDel CsPut CsGet CsDel CmInflight
CmSunlock CmUnreg OpDrop RbInflight RbGet RbDLock RbDData RbRec Unwind OpRegister ErEpoch ApMark OpHorizon
SrE1 SrWalk SrE2 GcLoad GcWalk GcMark GcWrites GcDataKeep GcDataCut OpTryLock Insert OpUnlock""".split()
# They change nothing but where the transaction is.
EVENT_ONLY = {"OpCommit", "OpDrop", "OpHorizon"}
EXCLUDED = {
    "ApApply, SrTs": "An embedder's own steps (its store, its own draw from the oracle); the harness makes and records them",
    "RsSee, RsPrim, RsPDel, RsPData, RsPRec, RsLook, RsFPut, RsFDel, RsBDel, RsBData, RsBRec":
        "A resolver an embedder would write; the crate has none",
    "OrLoad, PwIns, CsLate, RdPrewritten, SvLock, SvRec, NxLock, NxWait, NxRec, NxFirst, NxLate, LockGiveUp":
        "Steps of planted defects, of suggested fixes and of the commit planned without the mutex, not of the code",
}
RENAMED = {"Claim": "OpTryLock", "Unlock": "OpUnlock"}
ANSWERS = {"Got", "Answer", "Horizon", "Final"}
LOOK = {"go": "RdLock", "wait": "RdWait", "stop": "RdGiveUp"}
# take_timestamp has three callers: which one is told by the transaction's step before it.
CALLER = {"BgReg1": "Bg", "OpRead": "Rd", "OpHorizon": "Sr"}

def actions(events):
    before = {}
    for e in events:
        name = e["event"]
        if name in ANSWERS:
            continue
        if name == "Ts":
            before[e["x"]] = CALLER.get(before.get(e["x"]), "Cm") + "Ts"
        elif name == "Max":
            before[e["x"]] = before[e["x"]][:2] + "Max"
        elif name == "RdLock":
            before[e["x"]] = LOOK[e["then"]]
        else:
            name = RENAMED.get(name, name)
            if "x" in e:
                before[e["x"]] = name
            yield name
            continue
        yield before[e["x"]]

seen = {a: {} for a in ACTIONS}
traces = events_of_all = 0
for f in map(Path, sys.argv[2:]):
    if f.stem not in passed:
        print(f"coverage.py: {f.stem} was not accepted: not counted", file=sys.stderr)
        continue
    traces += 1
    scenario = f.stem.rsplit("-", 1)[0]
    for events in json.loads(f.read_text())["events"].values():
        events_of_all += len(events)
        for a in actions(events):
            if a in seen:
                seen[a][scenario] = seen[a].get(scenario, 0) + 1
            elif a not in ("ApApply", "SrTs"):
                sys.exit(f"coverage.py: {f.stem}: {a} is not an action of the list")

covered = [a for a in ACTIONS if seen[a]]
n, m = len(covered), len(ACTIONS)
without = sum(a not in EVENT_ONLY for a in covered)
low = "" if n >= 0.9 * m else " - below the 90% target"
print(f"Real coverage: {n}/{m} ({100 * n / m:.1f}%); {without}/{m} without event-only actions{low}")
print(f"\nCounted from {traces} accepted traces with {events_of_all} events.\n")
print("| Action | Status | Driven and observed by (events) | Reason if not covered |\n|---|---|---|---|")
for a in ACTIONS:
    by = ", ".join(f"{s} {c}" for s, c in sorted(seen[a].items(), key=lambda kv: -kv[1]))
    status = "not covered" if not by else "event only" if a in EVENT_ONLY else "covered"
    print(f"| {a} | {status} | {by} | |")
for a, why in EXCLUDED.items():
    print(f"| {a} | excluded | | {why} |")
