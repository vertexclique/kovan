#!/usr/bin/env python3
"""preprocess.py <directory of <thread>.ndjson> <out.json>: one trace for TLC.

Every thread's events in the order the thread made them, with the clock readings of the
whole run replaced by their ranks (the order of two readings is all the validation uses),
and what the model takes for its constants: what meta.json says of the run (autospec.rs,
dump), the most values one thread made and the most batches it placed.
A run that took a path the model leaves out is refused, with the reason."""
import json, sys
from pathlib import Path

src, out = Path(sys.argv[1]), Path(sys.argv[2])
events = {}
for f in sorted(src.glob("*.ndjson")):
    events[f.stem] = [json.loads(line) for line in f.read_text().splitlines() if line]
if not events:
    sys.exit(f"preprocess.py: no trace in {src}")
unmodeled = sorted({e["what"] for es in events.values() for e in es if e["event"] == "Unmodeled"})
if unmodeled:
    sys.exit(f"preprocess.py: {src}: the run took a path the model leaves out: {', '.join(unmodeled)}")
for name, es in events.items():
    for a, b in zip(es, es[1:]):
        if not (a["start"] <= a["end"] <= b["start"]):
            sys.exit(f"preprocess.py: {src}: {name}: events out of order: {a} then {b}")
ranks = {t: i for i, t in enumerate(sorted({e[k] for es in events.values() for e in es for k in ("start", "end")}))}
for es in events.values():
    for e in es:
        e["start"], e["end"] = ranks[e["start"]], ranks[e["end"]]
most = lambda name: max(sum(e["event"] == name for e in es) for es in events.values())
meta = {**json.loads((src / "meta.json").read_text()), "nodes": most("NodeNew"), "batches": most("ScanReadMax")}
out.write_text(json.dumps({**meta, "events": events}, separators=(",", ":")) + "\n")
kinds = {}
for es in events.values():
    for e in es:
        kinds[e["event"]] = kinds.get(e["event"], 0) + 1
print(f"{out.name}: {len(events)} threads, {sum(map(len, events.values()))} events; " +
      ", ".join(f"{k} {v}" for k, v in sorted(kinds.items())))
