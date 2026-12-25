#!/usr/bin/env python3
"""trace_summary.py <TLC log>: one line per step of the counterexample in a TLC log:
the thread that moved, the program counter it moved from and to, and the handle
fields and shared words that changed. The steps that only overwrite what an ended
operation read (Forget, MC.tla) are left out: they are no step of the code."""
import re, sys

def states(text):
    out, cur = [], None
    for line in text.splitlines():
        m = re.match(r"State (\d+): ", line)
        if m:
            cur = []
            out.append(cur)
        elif cur is not None:
            if line.startswith(("Error:", "Finished", "rc=")) or re.match(r"\d+ states generated", line):
                cur = None
            else:
                cur.append(line)
    return ["\n".join(s) for s in out]

def var(state, name):
    m = re.search(r"/\\ %s = (.*?)(?=\n/\\ |\Z)" % re.escape(name), state, re.S)
    return " ".join(m.group(1).split()) if m else None

def fmap(v):
    """(t1 :> x @@ t2 :> y) -> {t1: x, t2: y} for flat values."""
    if v is None:
        return {}
    v = v.strip()
    if v.startswith("(") and v.endswith(")"):
        v = v[1:-1]
    out = {}
    for part in re.split(r" @@ (?=\w+ :> )", v):
        k, _, x = part.partition(" :> ")
        out[k.strip()] = x.strip()
    return out

def hfields(v):
    out = {}
    for t, rec in re.findall(r"(\w+) :> \[(.*?)\](?= @@ \w+ :> \[|\s*\)?$)", v or "", re.S):
        out[t] = dict(f.strip().split(" |-> ", 1) for f in re.split(r", (?=\w+ \|-> )", rec))
    return out

def forgets(a, b):
    """Whether the step from state a to state b is Forget: fields of loc become DEAD."""
    la, lb = hfields(var(a, "loc")), hfields(var(b, "loc"))
    new = [x for t in lb for f, x in lb[t].items() if la.get(t, {}).get(f) != x]
    return bool(new) and set(new) == {"DEAD"}

def main():
    ss = []
    for s in states(open(sys.argv[1]).read()):
        if ss and forgets(ss[-1], s):
            ss.pop()
        ss.append(s)
    watch = ["nextTid", "released", "epoch", "first", "era", "tagged", "cell", "nodeSt",
             "pagePtr", "table", "refs", "bSt", "guards", "held", "phase", "aborted",
             "nullDeref", "badTrav"]
    prev = None
    for i, s in enumerate(ss, 1):
        pc = fmap(var(s, "pc"))
        if prev is None:
            print(f"{i:3}  init")
        else:
            ppc = fmap(var(prev, "pc"))
            moved = [t for t in pc if pc[t] != ppc.get(t)] or ["?"]
            t = moved[0]
            notes = []
            for name in watch:
                a, b = var(prev, name), var(s, name)
                if a != b:
                    notes.append(f"{name}={b}")
            ha, hb = hfields(var(prev, "h")), hfields(var(s, "h"))
            for th in hb:
                for f, x in hb[th].items():
                    if ha.get(th, {}).get(f) != x and f not in ("nTok",):
                        notes.append(f"h[{th}].{f}={x}")
            if t == "?":
                # A step that keeps its program counter (a loop): the thread whose handle
                # or locals changed, with the locals that did.
                la, lb = hfields(var(prev, "loc")), hfields(var(s, "loc"))
                t = next((th for th in hb if hb[th] != ha.get(th)), None) or \
                    next((th for th in lb if lb[th] != la.get(th)), "?")
                notes += [f"loc[{t}].{f}={x}" for f, x in lb.get(t, {}).items()
                          if x != "DEAD" and la.get(t, {}).get(f) != x]
            print(f"{i:3}  {t}: {ppc.get(t, '?'):>10} -> {pc.get(t, '?'):<10} {'; '.join(notes)}")
        prev = s

main()
