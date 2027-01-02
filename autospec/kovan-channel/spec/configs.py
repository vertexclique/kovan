#!/usr/bin/env python3
"""configs.py: writes the configuration files MC_*.cfg and clock_*.cfg from
configurations.txt, so that every one of them has the same constants and invariants and
differs only in what its line says."""
from pathlib import Path

here = Path(__file__).resolve().parent

MC = """SPECIFICATION {spec}
CONSTANTS
    Case = "{case}"
    Seeded = {planted}
    Fix = {fix}
    Threads <- MCThreads
    Chans <- MCChans
    Flavor <- MCFlavor
    Cap <- MCCap
    SendHandles <- MCSendHandles
    RecvHandles <- MCRecvHandles
    Slots <- MCSlots
    OneChunk <- MCOneChunk
    ReuseSignals = TRUE
    Radix = 100
    NULL = NULL
CHECK_DEADLOCK FALSE
"""
CLOCK = """SPECIFICATION Spec
CONSTANTS
    Case = "{case}"
    Seeded = {planted}
    Fix = {fix}
    NULL = NULL
CHECK_DEADLOCK FALSE
"""
INVARIANTS = {
    "MC": ["TypeOK", "TakenOnce", "FifoPerSender", "NoLoss", "TailAhead", "RetiredOnce", "Capacity",
           "NoneIsSound", "CountCovers", "OneEntry", "CellExclusive", "AckedOnlyIfTaken",
           "SelectTakesOne", "OneChunkEnough", "NoLostWakeup"],
    "clock": ["TypeOK", "ClockOnce", "NeverEarly", "EndIsSound", "NoLostWakeup"],
}

def table():
    for line in (here / "configurations.txt").read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            yield line.split(None, 7)

def config(module, case, planted, fix, expected, live):
    sets = {"planted": "{}" if planted == "-" else '{"%s"}' % planted,
            "fix": "{}" if fix == "-" else "{%s}" % ", ".join('"%s"' % f for f in fix.split("+"))}
    invariants = list(INVARIANTS[module])
    if case == "kept" or "drain_bounded" in fix:
        invariants.append("NothingKept")
    if expected == "NeverDone":
        invariants.append("NeverDone")
    if module == "clock":
        text = CLOCK.format(case=case, **sets)
    else:
        text = MC.format(case=case, spec="LiveSpec" if live else "MCSpec", **sets)
        # The temporal property is checked on the states as they are, and by itself: its
        # safety form would be the first to fail.
        text += "PROPERTY AllDone\n" if live else "VIEW View\n"
        if live:
            invariants.remove("NoLostWakeup")
    return text + "INVARIANTS\n" + "".join(f"    {i}\n" for i in invariants)

for old in [*here.glob("MC_*.cfg"), *here.glob("clock_*.cfg")]:
    old.unlink()
# The one to start from: the code as it is, two senders and two receivers that wait.
(here / "MC.cfg").write_text("\\* The case `recv` of MC_cases.tla, with every invariant.\n" +
                             config("MC", "recv", "-", "-", "none", False))
n = 0
for name, module, case, planted, fix, expected, *_ in table():
    live = name.startswith("MC_live")
    (here / f"{name}.cfg").write_text(config(module, case, planted, fix, expected, live))
    n += 1
print(f"{n} configurations")
