#!/usr/bin/env python3
"""coverage.py <trace.json> ...: which actions of the models the traces take, and how each ended.

Prints the first line and the "Actions" part of trace-coverage.md. Give it traces that validate
(../spec/validate.sh). An action that ends in more than one way is counted by its outcome too,
and an outcome that no trace took is listed as 0. "Event only": the action writes nothing the
code can show, so its event records only that it happened.
"""
import json, sys
from collections import Counter, defaultdict
from pathlib import Path

# Every action of each model that has a counterpart in the code.
ACTIONS = {
    "array": """PushStart PushLoadTail PushLoadStamp PushCas PushValue PushStamp PushLoadHead PopStart
        PopLoadHead PopLoadStamp PopCas PopValue PopStamp PopLoadTail IsEmptyStart IsEmptyFirst
        IsEmptySecond IsFullStart IsFullFirst IsFullSecond""",
    "seg": """LocateNext LocateHead PushStart PushLoadTail PushClaim PushWrite PushLand PushLoadNext
        PushLink AdvanceWordLoad AdvanceWordCas AdvancePointer CatchTailLoad CatchTailWord
        CatchTailNext CatchTailCas PopStart ViewHead PopViewFree PopLoadHead PopView PopClaim PopTake
        TryPopState IsEmptyStart IsEmptyView IsEmptyLoadHead DrainLoadNext DrainWordLoad DrainWordCas
        CatchHeadLoad CatchHeadWord CatchHeadNext CatchHeadTail CatchHeadTailCas CatchHeadCas
        LenStart LenFront LenBack Free DropQueue""",
    "disruptor": """PublishStart Claim LoadList Gate Write Abandon Publish SignalLock SignalNotify
        SignalUnlock SpinAlert SpinCursor AfterAlert BlockFirst BlockLock BlockCondition BlockAlert
        BlockSleep BlockLast BlockUnlock BarrierCheck Handle HandlerPanics StoreSequence RunAlerted
        CloseStart CloseAlert CloseJoin""",
}
# The rest of each model, and why it has none.
EXCLUDED = {
    "array": {},
    "seg": {},
    "disruptor": {
        "CloseNext": "bookkeeping: which barrier the drop goes to next",
        "SpuriousWake": "behavior of the operating system",
        "LastTurn, FixedDepend, FixedAlert, BarrierClamp": "suggested fixes, not in the code",
    },
}
MODULES = {"array": "array_queue.tla", "seg": "seg_queue.tla", "disruptor": "disruptor.tla"}
CAS = {"PushCas", "PopCas", "PushLink", "AdvanceWordCas", "AdvancePointer", "CatchTailCas", "PopClaim",
       "DrainWordCas", "CatchHeadTailCas", "CatchHeadCas"}
LINKED = ("next", {True: "successor there", False: "none"})
# The outcomes of an action, by one field of its event.
OUTCOMES = {
    "PushLand": ("ok", {True: "lands", False: "cell taken"}),
    "PopTake": ("state", {1: "value", 0: "empty cell"}),
    "TryPopState": ("state", {0: "empty", 1: "full", 2: "taken"}),
    "PushLoadNext": LINKED, "DrainLoadNext": LINKED, "LocateNext": LINKED, "CatchHeadNext": LINKED,
    "CatchTailNext": LINKED,
    **{a: ("alerted", {True: "alerted", False: "not alerted"}) for a in ("SpinAlert", "BlockAlert", "RunAlerted")},
    **{a: ("ok", {True: "wins", False: "loses"}) for a in CAS},
}
WAYS = {"LoadList": ["loaded", "panics"], "BlockLock": ["at first", "after a wake"],
        "BarrierCheck": ["published", "not yet"], **{a: list(names.values()) for a, (_, names) in OUTCOMES.items()}}

def action(e, thread):
    """The model's action for an event, and how it ended. thread: what the thread did before."""
    name = e["event"]
    if name.endswith("Start"):
        thread["call"], thread["loaded"] = name, False
    if name == "PopLoadHead":
        thread["loaded"] = True
    if name == "ViewTail":
        return ("IsEmptyView" if thread["call"] == "IsEmptyStart" else
                "PopView" if thread["loaded"] else "PopViewFree"), None
    renamed = {"TryPopStart": ("PopStart", "try_pop"), "PopStart": ("PopStart", "pop"),
               "ClaimPanics": ("LoadList", "panics"), "LoadList": ("LoadList", "loaded"),
               "BlockRelock": ("BlockLock", "after a wake"), "BlockLock": ("BlockLock", "at first"),
               "BarrierCheck": ("BarrierCheck", "published" if e.get("found") == e.get("seq") else "not yet")}
    if name in renamed:
        return renamed[name]
    field, names = OUTCOMES.get(name, (None, None))
    if names is LINKED[1]:
        return name, names[e["next"] != 0]
    return name, names[e[field]] if names else None

seen, ended, where, shows = {m: Counter() for m in ACTIONS}, {m: Counter() for m in ACTIONS}, defaultdict(list), set()
traces = Counter()
for path in map(Path, sys.argv[1:]):
    run = json.loads(path.read_text())
    m = run["config"]["module"]
    traces[m] += 1
    for es in run["events"].values():
        thread = {"call": "", "loaded": False}
        for e in es:
            name, way = action(e, thread)
            seen[m][name] += 1
            ended[m][name, way] += 1
            if path.name not in where[m, name]:
                where[m, name].append(path.name)
            if set(e) - {"event", "start", "end"}:
                shows.add((m, name))

every = [(m, a) for m, names in ACTIONS.items() for a in names.split()]
hit = [x for x in every if seen[x[0]][x[1]]]
full = [x for x in hit if x in shows]
target = "" if len(hit) >= 0.9 * len(every) else " - below the 90% target"
print(f"Real coverage: {len(hit)}/{len(every)} ({100 * len(hit) / len(every):.1f}%); "
      f"{len(full)}/{len(every)} without event-only actions{target}")
print("\n## Actions")
for m, names in ACTIONS.items():
    print(f"\n### `{MODULES[m]}`, {traces[m]} traces\n")
    print("| Action | Status | Driven and observed by | Outcomes |\n|---|---|---|---|")
    for a in names.split():
        status = "covered" if (m, a) in shows else "event only" if seen[m][a] else "not covered"
        by = f"{seen[m][a]} events in {len(where[m, a])} traces (`{where[m, a][0]}`)" if seen[m][a] else ""
        ways = ["pop", "try_pop"] if (m, a) == ("seg", "PopStart") else WAYS.get(a, [])
        print(f"| {a} | {status} | {by} | " + ", ".join(f"{w}: {ended[m][a, w]}" for w in ways) + " |")
    for a, reason in EXCLUDED[m].items():
        print(f"| {a} | excluded | | {reason} |")
