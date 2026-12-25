#!/usr/bin/env python3
"""sweep.py [processes]: every combination of the disruptor model's switches, at small bounds.

The configurations of check.sh were picked by hand. This looks for what the picking left out:
sequencer, strategy, consumers and who of them gates, order of the shutdown, and one fault at a
time; 2 producers and 2 consumers at most, a ring of 2 slots. For each combination, once as the
code is and once with every suggested fix: all invariants that can be violated. One that was
found is taken out and the search repeated, until a search is complete. Deadlocks and progress
are not looked at here. Writes SWEEP.txt beside this file, each violation with the finding of
../confirmed-bugs.md that explains it (`why`), and ends with 1 if one has none.

Takes TLA2TOOLS and needs Java. One TLC with one worker a process.
"""
import itertools, os, re, shutil, subprocess, sys, tempfile
from multiprocessing.pool import ThreadPool
from pathlib import Path

HERE = Path(__file__).resolve().parent
INVARIANTS = """NoSlotRace EventIntact OnlyPublished InOrderOnce StageOrder GateHolds NoDeadGate
    NoLostWakeup AlertStops AllHandledAtDrop BlockingSleeps""".split()
# Of the two suggested for D-2, the one that is safe in every arrangement of consumers.
FIXES = "list_first stop_on_dead last_turn alert_published wait_on_cursor wait_published clamp".split()

# Name: the consumers, those behind c1, those that gate, whether they are stopped one by one.
CONSUMERS = {
    "none": ("", "", "", False),
    "one": ("c1", "", "c1", False),
    "two": ("c1, c2", "", "c1, c2", False),
    "chain, stopped in order": ("c1, c2", "c2", "c1, c2", True),
    "chain, stopped at once": ("c1, c2", "c2", "c1, c2", False),
    "chain, last one gates, in order": ("c1, c2", "c2", "c2", True),
    "chain, last one gates, at once": ("c1, c2", "c2", "c2", False),
}
PANIC, CLAIM, GIVE, OVER = "a handler panics", "a claim panics", "a claim is given up", "the strategy answers too much"
FAULTS = {"-": None, PANIC: "PanicHandler", CLAIM: "PanicClaim", GIVE: "GiveUp", OVER: "OverAnswer"}


def why(many, blocking, consumers, fault, fixed, invariant):
    """The finding that explains a violation; with a star, a remark in its entry. None: nothing.
    With every suggested fix, only what no fix is meant to change is explained."""
    chain, at_once = consumers.startswith("chain"), consumers.endswith("at once")
    return next((finding for finding, invariants, when in (
        ("D-2", "AllHandledAtDrop", fault == PANIC and chain),
        ("D-4*", "OnlyPublished EventIntact", fault == GIVE and not many),
        ("D-5*", "AllHandledAtDrop", chain and at_once),
        *(() if fixed else (
            ("D-2", "NoDeadGate", fault == PANIC),
            ("D-3", "AlertStops" if many else "OnlyPublished EventIntact", fault == CLAIM),
            ("D-4", "AlertStops", fault == GIVE and many),
            ("D-5", "NoLostWakeup", chain and blocking),
            ("D-7", "NoSlotRace EventIntact OnlyPublished StageOrder", fault == OVER),
            ("D-9", "BlockingSleeps", many and blocking),
            ("D-11", "NoSlotRace", many and consumers == "none"),
        )),
    ) if when and invariant in invariants.split()), None)


def config(many, blocking, consumers, fault, fixed, invariants):
    everyone, behind, gating, one_by_one = CONSUMERS[consumers]
    b = lambda x: str(bool(x)).upper()
    faults = "\n".join(f"{f} = {b(f == FAULTS[fault])}" for f in FAULTS.values() if f)
    fixes = ", ".join(f'"{f}"' for f in FIXES if fixed)
    return f"""SPECIFICATION MCSpec
CONSTANTS
Producers = {{{"p1, p2" if many else "p1"}}}
Consumers = {{{everyone}}}
Behind = {{{behind}}}
Gating = {{{gating}}}
Front = c1
Closer = m
N = 2
Multi = {b(many)}
Blocking = {b(blocking)}
StageDrop = {b(one_by_one)}
Spurious = {b(blocking)}
{faults}
Seeded = {{}}
Fixed = {{{fixes}}}
NONE = NONE
Events = {2 if many else 4}
SYMMETRY Symm
CHECK_DEADLOCK FALSE
INVARIANTS TypeOK {" ".join(invariants)}
"""


def search(case):
    """The invariants that a case can violate, and the states of the last, complete search."""
    jar = os.path.abspath(os.path.expanduser(os.environ["TLA2TOOLS"]))
    left, found = list(INVARIANTS), []
    with tempfile.TemporaryDirectory() as work:
        for f in HERE.glob("*.tla"):
            shutil.copy(f, work)
        while True:
            Path(work, "sweep.cfg").write_text(config(*case, left))
            log = subprocess.run(
                ["timeout", "600", "java", "-XX:+UseSerialGC", "-Xmx2g", "-cp", jar, "tlc2.TLC", "-workers", "1",
                 "-metadir", "states", "-config", "sweep.cfg", "MC_disruptor.tla"],
                cwd=work, stdin=subprocess.DEVNULL, capture_output=True, text=True).stdout
            hit = re.search(r"Invariant (\w+) is violated", log)
            if hit and hit[1] in left:
                left.remove(hit[1])
                found.append(hit[1])
            elif "No error has been found" in log:
                return sorted(found), int(re.findall(r"(\d+) distinct states found", log)[-1])
            else:
                return found + ["NOT FINISHED"], 0


def main():
    combinations = [c for c in itertools.product((False, True), (False, True), CONSUMERS, FAULTS)
                    # Two of the faults are a consumer's, and the wrong strategy is a spinning one.
                    if not (c[2] == "none" and c[3] in (PANIC, OVER)) and not (c[1] and c[3] == OVER)]
    cases = [(*c, fixed) for c in combinations for fixed in (False, True)]
    with ThreadPool(int(sys.argv[1]) if len(sys.argv) > 1 else 4) as pool:
        results = dict(zip(cases, pool.map(search, cases, chunksize=1)))
    unexplained = 0
    with open(HERE / "SWEEP.txt", "w") as out:
        for fixed in (False, True):
            holds = 0
            print("\nWith every suggested fix" if fixed else "The code as it is", file=out)
            for c in combinations:
                found, states = results[(*c, fixed)]
                holds += not found
                reasons = [(i, why(*c, fixed, i)) for i in found]
                unexplained += sum(not r for _, r in reasons)
                verdict = ", ".join(f"{i} ({r or 'UNEXPLAINED'})" for i, r in reasons) or "holds"
                print(f"{'many' if c[0] else 'one':5}{'blocking' if c[1] else 'spinning':9}{c[2]:32}{c[3]:30}"
                      f"{states:>8}  {verdict}", file=out)
            print(f"{len(combinations)} combinations, {holds} hold", file=out)
        print(f"\n{unexplained} violations without an explanation\n* a remark in that entry, which no suggested fix "
              "is meant to change", file=out)
    print(f"{len(cases)} searches, {unexplained} violations without an explanation")
    sys.exit(unexplained > 0)


if __name__ == "__main__":
    main()
