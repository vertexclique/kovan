#!/usr/bin/env python3
"""trace_summary.py <TLC log>: one line a step of the counterexample in a TLC log: which
transaction (or the collector, the resolver, a thread of the lock table) moved, from which
program counter to which, and every other part of the state that changed."""
import re, sys

TOKEN = re.compile(r'\s*(<<|>>|\|->|:>|@@|"[^"]*"|-?\d+|\w+|[\[\](){},])')
# What a reader of a counterexample does not need: the program of a transaction and its place in
# it, and the keys a loop has passed.
SKIP = {"prog", "ip", "held", "todo", "acq", "rset", "old", "rounds", "panics"}

def value(text):
    """A TLA+ value as TLC prints it: functions and records as dicts, sequences as dicts from 1."""
    tokens = TOKEN.findall(text)
    at = 0
    def take(want=None):
        nonlocal at
        t = tokens[at]
        at += 1
        assert want is None or t == want, f"{want} expected, {t} found in {text[:80]}"
        return t
    def items(end):
        out = []
        while tokens[at] != end:
            out.append(one())
            if tokens[at] == ",":
                take()
        take(end)
        return out
    def one():
        t = take()
        if t == "<<":
            return dict(enumerate(items(">>"), 1))
        if t == "{":
            return frozenset(map(show, items("}")))
        if t == "[":
            out = {}
            while tokens[at] != "]":
                name = take()
                take("|->")
                out[name] = one()
                if tokens[at] == ",":
                    take()
            take("]")
            return out
        if t == "(":
            out = {}
            while True:
                k = one()
                take(":>")
                out[k] = one()
                if take() == ")":
                    return out
        return t.strip('"')
    return one()

def show(v):
    if isinstance(v, dict):
        return "[" + " ".join(f"{k}={show(x)}" for k, x in v.items()) + "]"
    if isinstance(v, frozenset):
        return "{" + ", ".join(sorted(v)) + "}"
    return str(v)

def changes(path, a, b):
    if a == b:
        return
    if isinstance(a, dict) and isinstance(b, dict) and a.keys() == b.keys():
        for k in b:
            if k not in SKIP:
                yield from changes(f"{path}.{k}" if path else str(k), a[k], b[k])
    else:
        yield f"{path}={show(b)}"

def states(text):
    out = []
    for block in re.split(r"^State \d+: .*$", text, flags=re.M)[1:]:
        block = re.split(r"^\s*$", block.lstrip("\n"), flags=re.M)[0]
        parts = re.split(r"^/\\ (\w+) = ", block, flags=re.M)[1:]
        out.append({n: value(v) for n, v in zip(parts[::2], parts[1::2]) if n not in SKIP})
    return out

def main():
    before = None
    for i, s in enumerate(states(open(sys.argv[1]).read()), 1):
        if before is None:
            print(f"{i:3}  init")
        else:
            # The program counters: pc of a transaction, gc.pc, rs.pc, at.<thread>.pc.
            who, step = "?", ""
            for t, pc in s.get("pc", {}).items():
                if pc != before["pc"][t] or s["tx"][t] != before["tx"][t]:
                    who, step = t, f"{before['pc'][t]} -> {pc}"
            for t, walk in s.get("sr", {}).items():
                if who == "?" and walk != before["sr"][t]:
                    who, step = t, f"{s['pc'][t]} -> {s['pc'][t]}"
            for v in ("gc", "rs"):
                if who == "?" and v in s and s[v] != before[v]:
                    who, step = v, f"{before[v]['pc']} -> {s[v]['pc']}"
            for t, at in s.get("at", {}).items():
                if at != before["at"][t] or s["calls"][t] != before["calls"][t]:
                    who, step = t, f"{before['at'][t]['pc']} -> {at['pc']}"
            what = [c for c in changes("", before, s) if not re.match(r"(pc\.\w+|gc\.pc|rs\.pc|at\.\w+\.pc)=", c)]
            print(f"{i:3}  {who + ':':5} {step:24} {'; '.join(what)}".rstrip())
        before = s

main()
