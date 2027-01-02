#!/usr/bin/env bash
# run.sh [runs] [kovan tree]: the reproductions and their controls, `runs` times each (default 20),
# against this repository or against another tree of it (an earlier release), whose crates a copy of
# this one is pointed at. Prints how many runs ended how, and what they printed.
# Takes JOBS (cargo -j) and CARGO_TARGET_DIR.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
runs=${1:-20}; tree=${2:-$here/../../..}
tree=$(cd "$tree" && pwd)
work=$here/.work/$(basename "$tree"); rm -rf "$work"; mkdir -p "$work/logs"
cp -r "$here/src" "$here/tests" "$work/"
sed "s#\.\./\.\./\.\./#$tree/#" "$here/Cargo.toml" > "$work/Cargo.toml"
cd "$work"
ulimit -c 0 # the tests of D-11 end processes on purpose
cargo test --release -j "${JOBS:-4}" --no-run 2>&1 | tail -2
for n in $(seq 1 "$runs"); do
  timeout -k 10s 600s cargo test --release --no-fail-fast -- --nocapture --test-threads=1 \
    > "logs/$n.log" 2>&1 < /dev/null || true
done
echo "== $(basename "$tree"), kovan-mvcc $(sed -n 's/^version = "\(.*\)"/\1/p' "$tree/Cargo.toml" | head -1): number of runs with each result"
# With --nocapture a test's own output sits between its name and its result.
python3 - "$runs" logs <<'PY'
import collections, re, sys
runs, tally, printed = int(sys.argv[1]), collections.Counter(), collections.defaultdict(list)
for n in range(1, runs + 1):
    name = None
    for line in open(f"{sys.argv[2]}/{n}.log", errors="replace"):
        started = re.match(r"test (\S+) \.\.\. ?(.*)", line)
        if started:
            name, line = started.group(1), started.group(2)
        ended = re.search(r"\b(ok|FAILED)\s*$", line)
        if name and ended:
            tally[name, ended.group(1)] += 1
            name = None
        said = re.search(r"((?:D-\d+|control \d+)\b[^:]*: .*?)\s*(?:ok|FAILED)?$", line)
        if said:
            printed[re.sub(r"\d+(\.\d+)?", "#", said.group(1).split(":")[0])].append(said.group(1))
for (name, how), count in sorted(tally.items()):
    print(f"{count:6} test {name} ... {how}")
print("what they printed, each run:")
for _, lines in sorted(printed.items()):
    for line in lines:
        print("      ", line)
PY
echo "== the messages of the failing tests, with the number of times each was printed (numbers as #)"
grep -h -A1 "panicked at tests/" logs/*.log | grep -v "panicked at\|^--" \
  | sed -E 's/[0-9]+/#/g' | cut -c1-240 | sort | uniq -c
