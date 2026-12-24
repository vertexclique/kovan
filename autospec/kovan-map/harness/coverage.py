#!/usr/bin/env python3
"""coverage.py: which actions of the two models the accepted traces drive, and which events observe
them. Counts only traces that ../traces/RESULTS.txt lists as PASS, and rewrites the first line and
the section "Actions" of trace-coverage.md (the rest of that file is written by hand).

Some events stand for more than one action; the events its thread made before tell them apart, as
`Match` in Trace.tla does by the model's state."""
import json, re, sys
from collections import Counter, defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
TRACES = HERE.parent / "traces"
DOC = HERE / "trace-coverage.md"
N = 32  # the neighborhood of the hopscotch map

# The actions of each model with an operation of the code behind them.
CHAINED = """WaitForResize FindTable FindHead FindNext FindSnip FindRetire Link ReadOwn CountIn
MarkReplace MarkRemove CountOut Unlink UnlinkRetire HoldTake HeldRefuse HeldRemove HeldReplace
HeldLink LookTable LookHead LookNext LookCheck IterTable IterHead IterNext IterCheck ResizeLatch
ClearLatch ResizeTable FreezeLoad FreezeCas Publish TableRetire Unlatch UndoStep""".split()
HOPSCOTCH = """WriteWait HomeTable HomeLatch HomeCtl HomeCas HomeScan HomeRelease HeldRefuse
HeldReplace ReplaceRetire HeldUnlink CountOut UnlinkRetire PlaceLook PlaceBit PlaceCas PlaceBack
CountIn ReadOwn ReservedFill ReservedDrop Probe MoveLoad MoveCtl MoveGuard MoveSame MoveLink
MoveStamp MoveFree MoveRelease LookTable LookCtl LookSlot LookHit LookAgain IterTable IterSlot
ResizeLatch ClearLatch ResizeTable HoldHome Copy Publish TableRetire FailedShrink GiveHome Unlatch
ClearSlot ClearRetire ClearBits ClearCount""".split()
# Not counted: no operation of the code behind them.
EXCLUDED = {
    "chained": {"CloneFirst": "a suggested fix (`Fixed`), not in the code",
                "Revalidate": "a planted defect (`Seeded`)", "RetireEarly": "a planted defect (`Seeded`)"},
    "hopscotch": {"CountLate": "a planted defect (`Seeded`)", "RetireEarly": "a planted defect (`Seeded`)"},
}
# Events that are no step of a model: a call's bounds, and what the trace checks beside a step.
NO_STEP = {"Call", "Return", "Panicked", "Yield"}


def chained(e, call, before):
    """The action of event `e`, made in a call `call` after the thread's events `before`."""
    k = e["event"]
    if k == "Check":
        return "IterCheck" if call == "iter" else "LookCheck"
    if k == "HeldWrite":
        if e["fl"] == 0:
            return "HeldLink"
        took = next(b for b in reversed(before) if b["event"] == "HoldTake" and b["ok"])
        return "HeldRemove" if e["to"] == took["to"] else "HeldReplace"
    return {"Thaw": "UndoStep", "Copy": None}.get(k, k)


def hopscotch(e, call, before):
    k = e["event"]
    last = before[-1]["event"] if before else ""
    moving = [b for b in before if b["event"] in ("MoveLoad", "Release")]
    in_move = bool(moving) and moving[-1]["event"] == "MoveLoad"
    if k == "GuardLoad":
        return "MoveCtl" if in_move else "HomeCtl"
    if k == "GuardCas":
        return "MoveGuard" if in_move else "HomeCas"
    if k == "Release":
        if in_move and last in ("MoveFree", "MoveSame", "MoveLink"):
            return "MoveRelease"
        if call in ("remove_if", "replace_if") and last == "HomeScan" and before[-1]["node"]:
            return "HeldRefuse"
        return "HomeRelease"
    if k == "Retire":
        return {"HeldReplace": "ReplaceRetire", "ClearSlot": "ClearRetire"}.get(last, "UnlinkRetire")
    if k == "Look":
        home = next(b["h"] for b in before if b["event"] == "GuardLoad")
        return "PlaceLook" if e["slot"] < home + N else "Probe"
    return {"CopyPanic": "Copy"}.get(k, k)


def main():
    accepted = re.findall(r"^PASS (chained|hopscotch) (\S+): ", (TRACES / "RESULTS.txt").read_text(), re.M)
    rows, covered, total = [], 0, 0
    for model, actions, of in (("chained", CHAINED, chained), ("hopscotch", HOPSCOTCH, hopscotch)):
        count, events, where = Counter(), defaultdict(set), defaultdict(set)
        for name in sorted(n for m, n in accepted if m == model):
            trace = json.loads((TRACES / model / f"{name}.json").read_text())["events"]
            for thread in trace.values():
                call, before = None, []
                for e in thread:
                    if e["event"] == "Call":
                        call, before = e["o"], []
                    if e["event"] in NO_STEP:
                        continue
                    action = of(e, call, before)
                    before.append(e)
                    if action is None:
                        continue
                    if action not in actions:
                        sys.exit(f"coverage.py: {model} {name}: no action {action} for {e}")
                    count[action] += 1
                    events[action].add(e["event"])
                    where[action].add(name.rsplit("-", 1)[0])
        for a in actions:
            total += 1
            covered += count[a] > 0
            seen = f"`{'`, `'.join(sorted(events[a]))}`, {count[a]:,} times: " + ", ".join(sorted(where[a])) if count[a] else ""
            rows.append(f"| {model} | {a} | {'covered' if count[a] else 'not covered'} | {seen} | |")
        rows += [f"| {model} | {a} | excluded | | {why} |" for a, why in EXCLUDED[model].items()]
    percent = 100 * covered / total
    head = f"Real coverage: {covered}/{total} ({percent:.0f}%)" + (" - below the 90% target" if percent < 90 else "")
    table = "| Model | Action | Status | Driven and observed by | Reason |\n|---|---|---|---|---|\n" + "\n".join(rows)
    old = DOC.read_text() if DOC.exists() else "\n\n## Actions\n\n"
    text = re.sub(r"\A.*?\n", head + "\n", old, count=1, flags=re.S)
    text = re.sub(r"(## Actions\n.*?\n)\n?\| Model .*?(?=\n\n## |\Z)", lambda m: m[1] + "\n" + table, text, count=1, flags=re.S) \
        if "| Model |" in text else text.replace("## Actions\n", "## Actions\n\n" + table + "\n", 1)
    DOC.write_text(text.rstrip("\n") + "\n")
    print(head)
    print("\n".join(r for r in rows if "not covered" in r))


main()
