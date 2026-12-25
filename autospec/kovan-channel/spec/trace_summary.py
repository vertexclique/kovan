#!/usr/bin/env python3
"""trace_summary.py <TLC log>: one line a step of the counterexample in a TLC log: the party
that moved, the label it moved from and to, and every variable that changed (of a function or
a record, the entries that did). For a violated temporal property, the last line says where
the lasso goes back to, or that the last state repeats for ever."""
import re, sys

TOKEN = re.compile(r'\s*(<<|>>|\|->|:>|@@|"(?:[^"\\]|\\.)*"|[\[\](){},]|[^\s\[\](){},:|<>@"]+)')

def tokens(text):
    out, i = [], 0
    text = text.strip()
    while i < len(text):
        m = TOKEN.match(text, i)
        if not m:
            raise ValueError(f"cannot read {text[i:i + 40]!r}")
        out.append(m.group(1))
        i = m.end()
    return out

def parse(text):
    """A value as TLC prints it: tuples as tuples, records and functions as dicts, sets as
    sets of their text, the rest as text."""
    ts = tokens(text)
    v, i = value(ts, 0)
    if i != len(ts):
        raise ValueError(f"left over: {ts[i:i + 5]}")
    return v

def value(ts, i):
    v, i = atom(ts, i)
    if i < len(ts) and ts[i] == ":>":
        f = {}
        while True:
            x, i = value(ts, i + 1)
            f[key(v)] = x
            if i >= len(ts) or ts[i] != "@@":
                return f, i
            v, i = atom(ts, i + 1)
            if ts[i] != ":>":
                raise ValueError("a function without :>")
    return v, i

def key(v):
    return show(v)

def atom(ts, i):
    t = ts[i]
    if t == "(":
        v, i = value(ts, i + 1)
        return v, i + 1
    if t in ("<<", "{"):
        end, items = {"<<": ">>", "{": "}"}[t], []
        i += 1
        while ts[i] != end:
            v, i = value(ts, i)
            items.append(v)
            if ts[i] == ",":
                i += 1
        i += 1
        return (tuple(items) if t == "<<" else frozenset(show(x) for x in items)), i
    if t == "[":
        r = {}
        i += 1
        while ts[i] != "]":
            name = ts[i]
            v, i = value(ts, i + 2)
            r[name] = v
            if ts[i] == ",":
                i += 1
        return r, i + 1
    return t, i + 1

def show(v):
    if isinstance(v, tuple):
        return "<<" + ", ".join(map(show, v)) + ">>"
    if isinstance(v, frozenset):
        return "{" + ", ".join(sorted(v)) + "}"
    if isinstance(v, dict):
        return "[" + ", ".join(f"{k} |-> {show(x)}" for k, x in v.items()) + "]"
    return v

def states(text):
    out, cur, last = [], None, ""
    for line in text.splitlines():
        m = re.match(r"State \d+: |State (\d+): Stuttering|Back to state (\d+)", line)
        if m:
            if line.endswith("Stuttering") or "Back to state" in line:
                last = line
                cur = None
                continue
            cur = []
            out.append(cur)
        elif cur is not None:
            if line.startswith(("Error:", "Finished", "rc=")) or re.match(r"[\d,]+ states generated", line):
                cur = None
            else:
                cur.append(line)
    parsed = []
    for s in out:
        body = "\n".join(s)
        variables = re.split(r"(?:\A|\n)/\\ ", body)[1:]
        parsed.append({v.split(" = ", 1)[0].strip(): parse(v.split(" = ", 1)[1]) for v in variables})
    return parsed, last

def entries(v):
    if isinstance(v, tuple):
        return {str(i + 1): x for i, x in enumerate(v)}
    return v if isinstance(v, dict) else None

def diff(name, a, b, out):
    """The entries of `b` that differ from `a`, as `name[i].f=value`."""
    ea, eb = entries(a), entries(b)
    if ea is None or eb is None or isinstance(a, dict) != isinstance(b, dict) or set(ea) - set(eb):
        out.append(f"{name}={show(b)}")
        return
    for k, x in eb.items():
        if k not in ea:
            out.append(f"{name}[{k}]={show(x)}")
        elif ea[k] != x:
            sub = f"{name}[{k}]" if isinstance(b, tuple) or not k.isidentifier() else f"{name}.{k}"
            if name.startswith("loc[") or entries(x) is None:
                out.append(f"{sub}={show(x)}")
            else:
                diff(sub, ea[k], x, out)

def main():
    log = open(sys.argv[1]).read()
    ss, last = states(log)
    if not ss:
        sys.exit("no counterexample in the log")
    prev = None
    for i, s in enumerate(ss, 1):
        if prev is None:
            print(f"{i:3}  init")
        else:
            pa, pb = entries(prev["pc"]), entries(s["pc"])
            moved = [t for t in pb if pb[t] != pa.get(t)]
            who = moved[0] if moved else "-"
            step = f"{who}: {pa[who]:>12} -> {pb[who]:<12}" if moved else f"{who}:"
            notes = []
            for name in s:
                if name in ("pc", "stack", "ip", "xp") or s[name] == prev.get(name):
                    continue
                diff(name, prev[name], s[name], notes)
            print(f"{i:3}  {step} {'; '.join(notes)}".rstrip())
        prev = s
    if last:
        print(f"     {last.replace(': ', ', ')}")

main()
