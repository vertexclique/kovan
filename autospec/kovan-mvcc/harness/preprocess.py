#!/usr/bin/env python3
"""preprocess.py <directory of <thread>.ndjson> <out.json>: one trace for TLC.

Every thread's events in the order the thread made them, with the clock readings of the whole
run replaced by their ranks (the order of two readings is all the validation uses), the random
transaction IDs by numbers in the order the transactions first show up, and the keys by numbers
in the order of their bytes. A run that took a path the model leaves out is refused, with the
reason."""
import json, sys
from pathlib import Path

src, out = Path(sys.argv[1]), Path(sys.argv[2])
events = {}
for f in sorted(src.glob("*.ndjson")):
    events[f.stem] = [json.loads(line) for line in f.read_text().splitlines() if line]
if not events:
    sys.exit(f"preprocess.py: no trace in {src}")
everything = [e for es in events.values() for e in es]
unmodeled = sorted({e["what"] for e in everything if e["event"] == "Unmodeled"})
if unmodeled:
    sys.exit(f"preprocess.py: {src}: the run took a path the model leaves out: {', '.join(unmodeled)}")
for name, es in events.items():
    for a, b in zip(es, es[1:]):
        if not (a["start"] <= a["end"] <= b["start"]):
            sys.exit(f"preprocess.py: {src}: {name}: events out of order: {a} then {b}")

ranks = {t: i for i, t in enumerate(sorted({e[k] for e in everything for k in ("start", "end")}))}
final = events["main"][-1]
lock_table = "locks" in final
keys = {k: i + 1 for i, k in enumerate(sorted(final["locks"] if lock_table else final["state"], key=str.encode))}
txns = {"0": 0}
for e in sorted(everything, key=lambda e: e["start"]):
    if "x" in e:
        txns.setdefault(e["x"], len(txns))
for e in everything:
    e["start"], e["end"] = ranks[e["start"]], ranks[e["end"]]
    for f in ("x", "u", "holder"):
        if f in e:
            e[f] = txns[e[f]]
    if "met" in e:
        e["met"] = [txns[u] for u in e["met"]]
    if "k" in e:
        e["k"] = keys[e["k"]]

trace = {"model": "Trace_lock" if lock_table else "Trace", "txns": len(txns) - 1, "keys": len(keys), "events": events}
by_key = sorted(keys, key=keys.get)
if lock_table:
    final["locks"] = [txns[final["locks"][k]] for k in by_key]
    trace["serves"] = {}
    for name, es in events.items():
        serves = {e["x"] for e in es if "x" in e}
        if len(serves) > 1:
            sys.exit(f"preprocess.py: {src}: {name} serves more than one transaction")
        trace["serves"][name] = min(serves, default=0)
else:
    state = final.pop("state")
    trace["external"], trace["max_age"] = final.pop("external"), final.pop("max_age")
    final["locks"] = [txns[state[k]["lock"]] for k in by_key]
    final["recs"] = [state[k]["recs"] for k in by_key]
    final["data"] = [state[k]["data"] for k in by_key]
    for registry in ("active", "inflight"):
        at = {txns[t]: ts for t, ts in final[registry].items()}
        final[registry] = [at.get(t, -1) for t in range(1, len(txns))]
out.write_text(json.dumps(trace, separators=(",", ":")) + "\n")
kinds = {}
for e in everything:
    kinds[e["event"]] = kinds.get(e["event"], 0) + 1
print(f"{out.name}: {len(events)} threads, {len(txns) - 1} transactions, {len(everything)} events; " +
      ", ".join(f"{k} {v}" for k, v in sorted(kinds.items())))
