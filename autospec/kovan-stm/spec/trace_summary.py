#!/usr/bin/env python3
"""trace_summary.py <TLC log>: one line per step of the counterexample in a TLC log: the
action, the attempt that took it with what changed in it, and the shared words that changed.
An attempt is written <thread>#<number>; a node by the attempt that made it. For weak.tla a
line also says when a load returned an old value: which one, of how many."""
import re, sys

TOKEN = re.compile(r'<<|>>|\|->|:>|@@|[\[\](){},]|"[^"]*"|\w+')

def parse(text):
    """A TLC value: tuples and sets as tuples, records and functions as dicts."""
    tokens, at = TOKEN.findall(text), 0
    def value():
        nonlocal at
        tok = tokens[at]; at += 1
        if tok in ("<<", "{"):
            end, items = {"<<": ">>", "{": "}"}[tok], []
            while tokens[at] != end:
                items.append(value())
                at += tokens[at] == ","
            at += 1
            return tuple(items)
        if tok in ("[", "("):
            end, sep, items = {"[": "]", "(": ")"}[tok], {"[": "|->", "(": ":>"}[tok], {}
            while tokens[at] != end:
                key = value()
                assert tokens[at] == sep; at += 1
                items[key] = value()
                at += tokens[at] in (",", "@@")
            at += 1
            return items
        return int(tok) if tok.isdigit() else {"TRUE": True, "FALSE": False}.get(tok, tok.strip('"'))
    return value()

def steps(text):
    """(label, state) for every state of the counterexample, and how it ends."""
    out, cur, ends = [], None, None
    for line in text.splitlines():
        m = re.match(r"State (\d+): <?(.*?)( line \d+.*)?>?$", line)
        if m:
            cur = []
            out.append((m.group(2), cur))
        elif re.match(r"(Back to state|State \d+: Stuttering)", line):
            ends, cur = line.split(": ")[0] if line.startswith("Back") else "the last state stays", None
        elif cur is not None:
            if line == "" or line.startswith(("Error:", "Finished", "rc=")):
                cur = None
            else:
                cur.append(line)
    states = []
    for label, lines in out:
        fields = re.split(r"(?:^|\n)/\\ (?=\w+ = )", "\n".join(lines))
        states.append((label, {k: parse(v) for k, _, v in (f.partition(" = ") for f in fields if f)}))
    return states, ends

def name(v):
    if isinstance(v, tuple) and len(v) == 2 and isinstance(v[0], str) and isinstance(v[1], int):
        return f"{v[0]}#{v[1]}"
    if isinstance(v, dict):
        return "[" + ", ".join(f"{name(k)}: {name(x)}" for k, x in v.items()) + "]"
    if isinstance(v, tuple):
        return "{" + ", ".join(map(name, v)) + "}"
    return str(v)

def items(f):
    """A function or a sequence as pairs."""
    return f.items() if isinstance(f, dict) else enumerate(f, 1)

def notes(a, b):
    out = []
    for e, c in items(b["clock"]):
        if dict(items(a["clock"]))[e] != c:
            out.append(f"clock={c}" if len(b["clock"]) == 1 else f"clock of engine {e}={c}")
    for x, w in items(b["word"]):
        if dict(items(a["word"]))[x] != w:
            out.append(f"word[{x}]={w['ver']}{' locked' if w['lock'] else ''}")
    for x, c in items(b["chain"]):
        if dict(items(a["chain"]))[x] != c:
            out.append(f"node[{x}]={name(c[-1])}")
    for o in b["gone"]:
        if o not in a["gone"]:
            out.append(f"retired: variable {o[0]}'s node {name(o[1])}")
    return out + [f"*** {w}" for w in b["odd"] if w not in a["odd"]]

def base_line(label, a, b):
    """Who took the step from a to b, and what it changed: base.tla."""
    who, moved = "", []
    for t, frames in items(b["stack"]):
        was = dict(items(a["stack"]))[t]
        if frames == was:
            continue
        if len(frames) > len(was):
            f = frames[0]
            moved = [f"{f['kind']} transaction, {f['pc']}"]
        elif len(frames) < len(was):
            moved = [f"{was[0]['kind']} transaction over"]
        else:
            moved = changed(was[0], frames[0], ("pc", "bf", "n", "kind", "id"))
        f = (frames if len(frames) >= len(was) else was)[0]
        who = name(f["id"]) if f["id"] != "NULL" else t
    return who, moved + notes(a, b)

def changed(f, g, but):
    """What a step changed in an attempt."""
    return ([f"{f['pc']} -> {g['pc']}"] if f["pc"] != g["pc"] else []) + \
        [f"{k}={name(v)}" for k, v in g.items() if k not in but and f[k] != v and v not in (0, "NULL", ())]

def weak_line(label, a, b):
    """The same for weak.tla. Locations: 0 the clock, then the words, then the pointers."""
    n = (len(a["mem"]) - 1) // 2
    place = lambda l: "clock" if l == 0 else f"word[{l}]" if l <= n else f"node[{l - n}]"
    def value(l, m):
        v = m["val"]
        return str(v) if l == 0 else f"{v['ver']}{' locked' if v['lock'] else ''}" if l <= n else name(v["by"])
    who, out = re.search(r"\((\w+)", label).group(1), []
    f, g = a["at"][who], b["at"][who]
    act = label.split("(")[0]
    read = {"Begin": lambda: 0, "LoadWord": lambda: int(re.search(r",\s*(\d+)", label).group(1)), "LoadPtr": lambda: n + f["x"],
            "LoadAgain": lambda: f["x"], "LockLoad": lambda: f["x"], "Validate": lambda: min(f["todo"])}.get(act)
    if read:
        l = read(); i, last = b["view"][who][l], len(a["mem"][l])
        if i < last:
            out.append(f"{place(l)} read as {value(l, a['mem'][l][i - 1])}, an old value ({i} of {last})")
    out += [f"{place(l)}={value(l, ms[-1])}" for l, ms in b["mem"].items() if len(ms) > len(a["mem"][l])]
    return f"{who}#{max(f['k'], g['k'])}", changed(f, g, ("pc", "bf", "k", "i")) + out + [f"*** {w}" for w in b["odd"] if w not in a["odd"]]

def main():
    states, ends = steps(open(sys.argv[1]).read())
    before = None
    for i, (label, s) in enumerate(states, 1):
        if before is None:
            print(f"{i:3}  init"); before = s; continue
        who, what = (weak_line if "mem" in s else base_line)(label, before, s)
        print(f"{i:3}  {who:6} {label:14} {'; '.join(what)}".rstrip())
        before = s
    if ends:
        print(f"     {ends}")

main()
