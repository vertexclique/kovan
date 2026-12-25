#!/usr/bin/env bash
# run.sh [runs]: instrument a private copy of kovan-channel, build the scenarios against it,
# run each scenario `runs` times (default 3), and write one trace a run to ../traces.
# With DEFECT set (see instrument.py) the copy carries a seeded defect and the traces go to
# ../traces/defects: negative controls, which the validation has to refuse.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$here/../../..
work=${WORK:-$here/.work}
runs=${1:-3}
rm -rf "$work" && mkdir -p "$work"
python3 "$here/instrument.py" "$repo/kovan-channel" "$work/kovan-channel" ${DEFECT:+"$DEFECT"}
mkdir "$work/kovan" && cp -rp "$repo/kovan/." "$work/kovan" && rm -rf "$work/kovan/target"
cp -rp "$here/scenarios" "$work/scenarios"
# The copy is a workspace of its own, with the package fields of the repository's.
python3 - "$repo/Cargo.toml" "$work/Cargo.toml" <<'PY'
import re, sys
root = open(sys.argv[1]).read()
package = re.search(r"\[workspace\.package\]\n(.*?)(?=\n\[)", root, re.S).group(0)
deps = re.search(r"\[workspace\.dependencies\]\nkovan = .*\n", root).group(0)
profile = re.search(r"\[profile\.release\]\n(.*?)(?=\n\[|\Z)", root, re.S).group(0)
open(sys.argv[2], "w").write(
    '[workspace]\nresolver = "2"\nmembers = ["kovan", "kovan-channel", "scenarios"]\n\n' + package + "\n\n" + deps + "\n" + profile + "\n")
PY
(cd "$work" && cargo build --release -p kovan-channel-autospec-harness 2>&1 | tail -3)
bin=${CARGO_TARGET_DIR:-$work/target}/release/kovan-channel-autospec-harness
traces=$here/../traces${DEFECT:+/defects}
mkdir -p "$traces"
# With no scenario given: all, in the order the harness lists them.
for scenario in ${SCENARIOS:-$("$bin" list . 2>&1 | grep '^  ' || true)}; do
  for n in $(seq 1 "$runs"); do
    raw=$work/raw/$scenario-$n
    rm -rf "$raw"
    timeout -k 10s 120s "$bin" "$scenario" "$raw" < /dev/null
    python3 "$here/preprocess.py" "$raw" "$traces/${DEFECT:+$DEFECT-}$scenario-$n.json"
  done
done
