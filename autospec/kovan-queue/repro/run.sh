#!/usr/bin/env bash
# run.sh [runs] [kovan tree]: every reproduction and control `runs` times (default 20) against
# the kovan and the kovan-queue of that tree (default: this repository). Prints how many runs
# ended with each result, and what the failing tests said, the numbers in it as least..most.
#
#   WORK   where the copy is built and the log is kept (default: .work beside this script)
#   JOBS   cargo's jobs (default 4)
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
runs=${1:-20}
tree=$(cd "${2:-$here/../../..}" && pwd)
work=${WORK:-$here/.work}
mkdir -p "$work"; rm -rf "$work"/{src,tests,shuttle/src,shuttle/tests}
for crate in . shuttle; do
  mkdir -p "$work/$crate"
  cp -r "$here/$crate"/{Cargo.toml,src,tests} "$work/$crate"
  sed -i "s|path = \"\(\.\./\)*|path = \"$tree/|" "$work/$crate/Cargo.toml"
  (cd "$work/$crate" && CARGO_TARGET_DIR=$work/target cargo test --release --no-run -j "${JOBS:-4}") > "$work/build.log" 2>&1 ||
    { cat "$work/build.log"; exit 1; }
done
cd "$work"
for _ in $(seq "$runs"); do
  # The tests have deadlines of their own; this one is for a run that hangs all the same.
  for crate in . shuttle; do
    (cd $crate && CARGO_TARGET_DIR=$work/target \
      timeout -k 10s 600s cargo test --release --no-fail-fast -- --test-threads 1 < /dev/null 2>&1) || true
  done
done > runs.log
python3 - runs.log <<'PY'
import collections, re, sys
lines = open(sys.argv[1], errors="replace").read().splitlines()
print("number of runs with each result")
results = collections.Counter(l for l in lines if re.match(r"test \w+ \.\.\. \w+$", l))
for l, n in sorted(results.items()):
    print(f"{n:7} {l}")
print("what the failing tests said, and how often")
said, inside = collections.OrderedDict(), False
for l in lines:
    if re.match(r"---- \w+ stdout ----$", l):
        inside = True
    elif l == "failures:" or l.startswith("test result:"):
        inside = False
    elif inside and l.strip() and not re.match(r"thread |note: run with|stack backtrace|running \d+ test|"
                                              r"test result|\s*(left|right): |error: test failed", l):
        numbers = re.findall(r"\d+(?:\.\d+)?", l)
        said.setdefault(re.sub(r"\d+(?:\.\d+)?", "#", l), []).append([float(x) for x in numbers])
for shape, all_numbers in said.items():
    ranges = iter([(min(c), max(c)) for c in zip(*all_numbers)])
    def put(_):
        low, high = next(ranges)
        return f"{low:g}" if low == high else f"{low:.10g}..{high:.10g}"
    print(f"{len(all_numbers):7} {re.sub('#', put, shape)}")
PY
