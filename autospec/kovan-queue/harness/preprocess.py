#!/usr/bin/env python3
"""preprocess.py <directory of <thread>.ndjson and config.json> <out.json>: one trace for TLC.

Every thread's events in the order the thread made them, with the clock readings of the
whole run replaced by their ranks (the order of two readings is all the validation uses).
A run that took a path the model leaves out is refused, with the reason.

Three things are done to the readings and events first. Each only allows more orders, or
drops an observation another one implies, so none can turn a run the model has into one it
does not have:

  * A store may stay in the processor's store buffer past the next reading of the clock. The
    interval of a plain store ends where the thread's next read-modify-write or lock ends, or
    the thread itself (`Settled`, a fence of the recorder, which is dropped here).
  * Every interval is widened by SLACK on both sides: a processor may run a load a few cycles
    before the reading in front of it.
  * A thread that polls (a full or empty ring, a cell not written yet) reads the same words
    again and again. A pass of such a loop that read what the pass before it read is dropped:
    the words it reads only move forward, so what it read was so all the time in between.
    (A consumer that finds nothing published stores its sequence again, unchanged.)
"""
import json, sys
from pathlib import Path

SLACK = 100     # nanoseconds
STORES = {"PushStamp", "PopStamp", "PushValue", "PopValue", "Write", "Publish", "StoreSequence", "Claim",
          "CloseAlert"}
LOCKED = {"PushCas", "PopCas", "PushClaim", "PushLand", "PushLink", "AdvanceWordCas", "AdvancePointer",
          "CatchTailCas", "PopClaim", "PopTake", "DrainWordCas", "CatchHeadTailCas", "CatchHeadCas",
          "SignalLock", "SignalNotify", "BlockLock", "BlockRelock", "CloseJoin", "Settled"}
# The passes that change nothing when they read the same again.
PASSES = [("PushLoadTail", "PushLoadStamp", "PushLoadHead"), ("PushLoadTail", "PushLoadStamp"),
          ("PopLoadHead", "PopLoadStamp", "PopLoadTail"), ("PopLoadHead", "PopLoadStamp"),
          ("SpinAlert", "SpinCursor", "BarrierCheck", "StoreSequence"), ("SpinAlert", "SpinCursor"),
          ("SpinAlert", "AfterAlert", "BarrierCheck", "StoreSequence"),
          ("BlockFirst", "BarrierCheck", "StoreSequence"), ("Gate",)]

def seen(e):
    return {k: v for k, v in e.items() if k not in ("start", "end")}

def collapse(es, gates):
    """Without the passes that read what the pass before them read."""
    out, i, dropped = [], 0, 0
    while i < len(es):
        for names in PASSES:
            n = gates if names == ("Gate",) else len(names)
            names = names * n if names == ("Gate",) else names
            a, b = out[-n:], es[i:i + n]
            if n and len(a) == len(b) == n and all(x["event"] == y["event"] == m and seen(x) == seen(y)
                                                   for x, y, m in zip(a, b, names)):
                i, dropped = i + n, dropped + n
                break
        else:
            out.append(es[i])
            i += 1
    return out, dropped

def main():
    src, out = Path(sys.argv[1]), Path(sys.argv[2])
    config = json.loads((src / "config.json").read_text())
    events = {f.stem: [json.loads(line) for line in f.read_text().splitlines() if line]
              for f in sorted(src.glob("*.ndjson"))}
    if not events:
        sys.exit(f"preprocess.py: no trace in {src}")
    unmodeled = sorted({e["what"] for es in events.values() for e in es if e["event"] == "Unmodeled"})
    if unmodeled:
        sys.exit(f"preprocess.py: {src}: the run took a path the model leaves out: {', '.join(unmodeled)}")
    last = max((e["end"] for es in events.values() for e in es), default=0)
    # One producer claims with a load and a store, several with a fetch-add.
    rmw = LOCKED | ({"Claim"} if config.get("multi") else set())
    dropped = 0
    for name, es in events.items():
        for a, b in zip(es, es[1:]):
            # A thread wakes and takes the lock again inside one call (BlockSleep, BlockRelock).
            if not (a["start"] <= a["end"] and (a["end"] <= b["start"] or b["event"] == "BlockRelock")):
                sys.exit(f"preprocess.py: {src}: {name}: events out of order: {a} then {b}")
        es, n = collapse(es, len(config.get("gating", [])))
        dropped += n
        locked = last
        for e in reversed(es):
            if e["event"] in rmw:
                locked = e["end"]
            elif e["event"] in STORES:
                e["end"] = locked
        for e in es:
            e["start"], e["end"] = e["start"] - SLACK, e["end"] + SLACK
        events[name] = [e for e in es if e["event"] != "Settled"]
    ranks = {t: i for i, t in enumerate(sorted({e[k] for es in events.values() for e in es for k in ("start", "end")}))}
    for es in events.values():
        for e in es:
            e["start"], e["end"] = ranks[e["start"]], ranks[e["end"]]
    out.write_text(json.dumps({"config": config, "events": events}, separators=(",", ":")) + "\n")
    print(f"{out.name}: {len(events)} threads, {sum(map(len, events.values()))} events ({dropped} repeated polls dropped)")

main()
