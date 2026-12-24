#!/usr/bin/env python3
"""branch_coverage.py <dir of logs>: which branches of the models' steps the complete searches in it took,
from TLC's own counts (`-coverage 1`), which name the places of the expressions TLC evaluated. The
searches say nothing about a branch that none of them took.

A branch is a step's body, or what follows a THEN, an ELSE or the arrow of a CASE, when it leads to the
step's next state; it was taken when TLC evaluated something in it. Choices of a value inside a step
are left out (TLC does not name them all), and so are the branches only a planted defect leads to."""
import re, sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
COUNT = re.compile(r"line (\d+), col (\d+) to line \d+, col \d+ of module (\w+)>?: ([\d,]+)(?::([\d,]+))?")
TOKEN = re.compile(r'"[^"]*"|\b(?:IF|THEN|ELSE|LET|IN)\b|<<|>>|\[\]|[(\[{)\]},]|(?<!\|)->|'
                   r'/\\ At\(p, "\w+"\)|\w+(?:\([\w, ]*\))? ==|\n\s*\n')
OPEN, CLOSE = ("(", "[", "{", "<<"), (")", "]", "}", ">>")
PLANTED = ("Revalidate", "RetireEarly", "CountLate")   # steps that only a planted defect leads to


def end_of(text, tokens, step):
    """Where the branch before `tokens` ends: a step's body at its last line, an alternative earlier."""
    depth = ifs = lets = 0
    for at, _, t in tokens:
        if t[0] == "\n":
            return at
        if step or t[0] == '"':
            continue
        if t in OPEN:
            depth += 1
        elif t in CLOSE and depth:
            depth -= 1
        elif depth or t in ("THEN", "->") and ifs + lets:
            continue
        elif t in ("IF", "LET"):
            ifs, lets = ifs + (t == "IF"), lets + (t == "LET")
        elif t == "ELSE" and ifs:
            ifs -= 1
        elif t == "IN" and lets:
            lets -= 1
        elif not (t.endswith("==") and lets):
            return at
    return len(text)


def branches(text):
    """(start, end, planted) of every branch in a module's text, whose comments are blank."""
    tokens = [(m.start(), m.end(), m[0]) for m in TOKEN.finditer(text)]
    open_ifs, name = [], ""
    for i, (at, start, word) in enumerate(tokens):
        planted = name in PLANTED
        if word.endswith("=="):
            name = re.match(r"\w+", word)[0]
        elif word == "IF":
            open_ifs.append([start, ""])
        elif word == "THEN":
            open_ifs[-1][1] = text[open_ifs[-1][0]:at]
            planted |= "\\in Seeded" in open_ifs[-1][1]
        elif word == "ELSE":
            planted |= "\\notin Seeded" in open_ifs.pop()[1]
        if word == "->" and tokens[i - 1][2] == "[]" and text[tokens[i - 1][1]:at].strip() == "OTHER":
            start = tokens[i - 1][0]               # TLC counts `[] OTHER -> x` as a whole
        if word in ("THEN", "ELSE", "->") or word.startswith("/\\"):
            yield start, end_of(text, tokens[i + 1:], word.startswith("/\\")), planted


def steps(texts):
    """The operators that lead to a next state: To, and every operator of p that uses one of them."""
    bodies = re.findall(r"^(\w+)\(p\b[^)]*\) ==(.*?)(?=^\w|\Z)", "\n".join(texts), re.M | re.S)
    found = {"To"}
    while more := {n for n, body in bodies if n not in found and re.search(rf"\b({'|'.join(found)})\(p\b", body)}:
        found |= more
    return re.compile(rf"\b({'|'.join(found)})\(p\b")


for model in ("chained", "hopscotch"):
    taken, searches = {}, 0
    for log in sorted(Path(sys.argv[1]).glob(f"{model}-MC*.log")):
        text = log.read_text(errors="replace")
        if "Model checking completed. No error has been found" not in text:
            continue
        searches += 1
        for m in COUNT.finditer(text):
            if (m[5] or m[4]).strip("0,"):
                taken.setdefault(m[3], set()).add((int(m[1]), int(m[2])))
    texts = {f: re.sub(r"\\\*.*|^\(\*.*\*\)$", lambda m: " " * len(m[0]), f.read_text(), flags=re.M)
             for f in sorted((HERE / model).glob("*_*.tla"))}
    leads = steps(texts.values())
    count, missed = 0, []
    for module, text in texts.items():
        if module.stem.endswith("_state"):
            continue                               # what the steps share
        starts = [0] + [m.end() for m in re.finditer("\n", text)]
        places = [starts[line - 1] + col - 1 for line, col in taken.get(module.stem, ())]
        for start, end, planted in branches(text):
            if planted or not leads.search(text, start, end):
                continue
            count += 1
            if not any(start <= at < end for at in places):
                branch = " ".join(text[start:end].split())
                line = text.count("\n", 0, start + len(text[start:end]) - len(text[start:end].lstrip())) + 1
                missed.append(f"  {model}/{module.name}:{line}: {branch[:110]}")
    print(f"{model}: {searches} complete searches took {count - len(missed)} of {count} branches" +
          (", but not:" if missed else ""))
    print("".join(line + "\n" for line in missed), end="")
