#!/usr/bin/env python3
"""trace_summary.py <TLC log>: one line per step of the counterexample in a TLC log:
the thread that moved, the program counter it moved from and to, and the shared
words, ghosts and locals that changed."""
import re, sys

TOKEN = re.compile(r'\s*("[^"]*"|<<|>>|\|->|:>|@@|[\[\](){},]|-?\d+|\w+)')

def parse(text):
    """A TLC value as Python data: records and functions are dicts."""
    toks, at = TOKEN.findall(text), 0

    def peek():
        return toks[at] if at < len(toks) else None

    def take(want=None):
        nonlocal at
        t = toks[at]
        assert want is None or t == want, (want, t, text[:80])
        at += 1
        return t

    def items(end):
        out = []
        while peek() != end:
            out.append(value())
            if peek() == ",":
                take()
        take(end)
        return out

    def value():
        t = take()
        if t == "<<":
            return dict(enumerate(items(">>"), 1))
        if t == "{":
            return "{" + ", ".join(sorted(map(show, items("}")))) + "}"
        if t == "[":
            out = {}
            while peek() != "]":
                k = take(); take("|->"); out[k] = value()
                if peek() == ",":
                    take()
            take("]")
            return out
        if t == "(":
            out = {}
            while True:
                k = value(); take(":>"); out[k] = value()
                if take() == ")":
                    return out
        return t.strip('"')
    return value()

def show(v):
    if isinstance(v, dict):
        return "[" + " ".join(f"{k}:{show(x)}" for k, x in v.items()) + "]"
    return str(v)

def states(text):
    out, cur = [], None
    for line in text.splitlines():
        if re.match(r"State \d+: |Back to state|\d+: Stuttering", line):
            cur = []
            out.append((line, cur))
        elif cur is not None:
            if line.startswith(("Error:", "Finished", "rc=")) or re.match(r"[\d,]+ states generated", line):
                cur = None
            else:
                cur.append(line)
    full = []
    for head, lines in out:
        body = " ".join(lines)
        parts = re.split(r"(?:^|\s)/\\ (?=\w+ = )", body)
        full.append((head, {p.split(" = ", 1)[0]: parse(p.split(" = ", 1)[1]) for p in parts if " = " in p}))
    return full

def main():
    prev = None
    for i, (head, s) in enumerate(states(open(sys.argv[1]).read()), 1):
        if not s:
            print(f"     {head.strip()}")
            continue
        if prev is None:
            print(f"{i:3}  init")
            prev = s
            continue
        moved = [t for t in s["pc"] if s["pc"][t] != prev["pc"][t]] or \
                [t for t in s.get("loc", {}) if s["loc"][t] != prev["loc"][t]] or ["-"]
        t, notes = moved[0], []
        for name, v in s.items():
            if name in ("pc", "loc", "cnt", "done") or v == prev[name]:
                continue
            if isinstance(v, dict) and isinstance(prev[name], dict) and v.keys() == prev[name].keys():
                notes += [f"{name}[{k}]={show(x)}" for k, x in v.items() if x != prev[name][k]]
            else:
                notes.append(f"{name}={show(v)}")
        if t != "-" and s["pc"][t] != "idle":
            la, lb = prev["loc"].get(t, {}), s["loc"].get(t, {})
            notes += [f"{k}:={show(x)}" for k, x in lb.items() if la.get(k) != x]
        a, b = (prev["pc"][t], s["pc"][t]) if t != "-" else ("", "")
        print(f"{i:3}  {t}: {a:>9} -> {b:<9} {'; '.join(notes)}".rstrip())
        prev = s

main()
