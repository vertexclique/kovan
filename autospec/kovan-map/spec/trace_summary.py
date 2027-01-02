#!/usr/bin/env python3
"""trace_summary.py <TLC log>: one line per step of the counterexample in a TLC log: the
thread that moved, the program counter it moved from and to, and what changed in the shared
memory, the ghosts, and the locals of that thread."""
import re, sys

class Reader:
    """TLC's printed values: [a |-> x], (a :> x @@ b :> y), <<x, y>>, {x, y}, strings, numbers,
    TRUE, FALSE, model values. A function or record becomes a dict, a sequence a list."""
    def __init__(self, s):
        self.toks = re.findall(r'"[^"]*"|\|->|:>|@@|<<|>>|[\[\](){},]|[^\s\[\](){},:@|<>"]+', s)
        self.i = 0
    def peek(self):
        return self.toks[self.i] if self.i < len(self.toks) else None
    def take(self, want=None):
        t = self.peek()
        if want is not None and t != want:
            sys.exit(f"trace_summary.py: expected {want}, found {t}")
        self.i += 1
        return t
    def many(self, end, item):
        out = []
        while self.peek() != end:
            out.append(item())
            if self.peek() == ",":
                self.take()
        self.take(end)
        return out
    def pair(self, arrow):
        k = self.value()
        self.take(arrow)
        return k, self.value()
    def value(self):
        t = self.take()
        if t == "[":
            return dict(self.many("]", lambda: self.pair("|->")))
        if t == "<<":
            return self.many(">>", self.value)
        if t == "{":
            return ("set", tuple(sorted(map(show, self.many("}", self.value)))))
        if t == "(":
            out = {}
            while True:
                k, v = self.pair(":>")
                out[show(k)] = v
                if self.take() == ")":
                    return out
        return t

def show(v):
    if isinstance(v, dict):
        return "[" + ", ".join(f"{k}: {show(x)}" for k, x in v.items()) + "]"
    if isinstance(v, list):
        return "<" + ", ".join(map(show, v)) + ">"
    if isinstance(v, tuple):
        return "{" + ", ".join(v[1]) + "}"
    return str(v)

def diff(a, b, path):
    """The leaves that differ, as path=new value."""
    if a == b:
        return []
    if isinstance(a, dict) and isinstance(b, dict) and set(a) == set(b):
        return [d for k in b for d in diff(a[k], b[k], f"{path}.{k}" if path else str(k))]
    if isinstance(a, list) and isinstance(b, list) and len(a) == len(b) and path.startswith("mem"):
        return [d for i in range(len(b)) for d in diff(a[i], b[i], f"{path}.{i + 1}")]
    return [f"{path}={show(b)}"]

def states(text):
    """(heading, {variable: value}) for each state, and the closing line of a behaviour."""
    out = []
    for m in re.finditer(r"^State (\d+): (.*?)\n(.*?)(?=^State \d+: |^Error: |^\d+ states generated|^Finished |^The |^\Z)",
                         text, re.S | re.M):
        out.append((m.group(1), dict(re.findall(r"^/\\ (\w+) = (.*?)(?=^/\\ |\Z)", m.group(3), re.S | re.M))))
    end = re.search(r"^State \d+: Stuttering|^Back to state (\d+)|^State (\d+): Back", text, re.M)
    back = re.search(r"Back to state (\d+)", text)
    tail = f"back to state {back.group(1)}" if back else ("stuttering" if "Stuttering" in text else "")
    return [s for s in out if s[1]], tail

def main():
    ss, tail = states(open(sys.argv[1]).read())
    prev = None
    for n, raw in ss:
        cur = {k: Reader(v).value() for k, v in raw.items()}
        if prev is None:
            print(f"{n:>3}  start: {show(cur.get('mem', ''))[:600]}")
        else:
            ppc, pc = prev["pc"], cur["pc"]
            moved = [t for t in pc if pc[t] != ppc[t] or cur["loc"][t] != prev["loc"][t]] or ["?"]
            t = moved[0]
            notes = diff(prev["mem"], cur["mem"], "mem") + diff(prev["gh"], cur["gh"], "gh")
            if t != "?":
                notes += diff(prev["loc"][t], cur["loc"][t], "")
            frm, to = ppc.get(t, "?").strip('"'), pc.get(t, "?").strip('"')
            print(f"{n:>3}  {t}: {frm:>10} -> {to:<10} {'; '.join(notes)}"[:700].rstrip())
        prev = cur
    if tail:
        print(f"     {tail}")

main()
