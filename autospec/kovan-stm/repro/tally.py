"""tally.py <log of cargo test -- --nocapture>...: for each test file, how often each test
gave which result and how often each line was printed. Lines that differ only in a number are
counted together, with the least and the greatest of it."""
import re, sys

NOISE = re.compile(r"$|running \d+ test|test result:|note: run with|failures:|    \S+$|error: |warning|thread '"
                   r"| +(Compiling|Finished|Locking|Updating|Adding|Running unittests|Doc-tests|Blocking)|    `--test ")
NUMBER = re.compile(r"\d+(?:\.\d+)?")

files, order = {}, []
for path in sys.argv[1:]:
    at = test = None
    for line in open(path, errors="replace").read().splitlines():
        if m := re.match(r" +Running (tests/\S+\.rs)", line):
            at = m.group(1)
            if at not in files:
                files[at] = {}; order.append(at)
            continue
        if not at:
            continue
        # What another test prints can come between a test's name and its result.
        if m := re.match(r"test (\S+) \.\.\. (.*)", line):
            test, line = m.groups()
        if test and (m := re.match(r"(ok|FAILED|ignored)\b", line)):
            files[at].setdefault((0, f"{m.group(1):7} {test}"), []).append([])
            test = None
        elif not NOISE.match(line):
            key = (1, NUMBER.sub("#", line.strip()))
            files[at].setdefault(key, []).append(NUMBER.findall(line))
for at in sorted(order):
    print(at)
    for (kind, text), seen in sorted(files[at].items(), key=lambda e: e[0][0]):
        for numbers in zip(*seen):
            low, high = min(numbers, key=float), max(numbers, key=float)
            text = text.replace("#", low if low == high else f"{low} to {high}", 1)
        print(f"{len(seen):6} {text}" if kind == 0 else f"{len(seen):6}   {text}")
