#!/usr/bin/env bash
# run.sh [runs]: instrument a private copy of kovan-mvcc, build the scenarios against it, run
# each scenario `runs` times (default 2), and write one trace a run to ../traces.
# With DEFECT set (see instrument.py) the copy carries a planted defect and the traces go to
# ../traces/defects: negative controls, which the validation has to refuse.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../.." && pwd)
work=${WORK:-$here/.work}
runs=${1:-2}
mkdir -p "$work" && rm -rf "$work/raw" "$work/scenarios"
python3 "$here/instrument.py" "$repo/kovan-mvcc" "$work/kovan-mvcc" ${DEFECT:+"$DEFECT"}
cp -r "$here/scenarios" "$work/scenarios"
# The copy is a workspace of its own, with the package fields of the repository's; kovan and
# kovan-map are the repository's, as they are.
python3 - "$repo" "$work/Cargo.toml" <<'PY'
import re, sys
repo = sys.argv[1]
root = open(repo + "/Cargo.toml").read()
def section(name):
    return re.search(r"\[%s\]\n(.*?)(?=\n\[|\Z)" % re.escape(name), root, re.S).group(0)
crates = "[workspace.dependencies]\n" + "\n".join(
    line.replace('path = "', f'path = "{repo}/')
    for line in section("workspace.dependencies").splitlines() if re.match("kovan(-map)? =", line))
open(sys.argv[2], "w").write('[workspace]\nresolver = "2"\nmembers = ["kovan-mvcc", "scenarios"]\n\n' +
    "\n\n".join([section("workspace.package"), crates, section("profile.release")]) + "\n")
PY
cp "$repo/Cargo.lock" "$work/Cargo.lock"
(cd "$work" && cargo build --release -j "${JOBS:-4}" -p kovan-mvcc-autospec-harness 2>&1 | tail -3)
bin=$work/target/release/kovan-mvcc-autospec-harness
traces=$here/../traces${DEFECT:+/defects}
mkdir -p "$traces"
for scenario in ${SCENARIOS:-transfer skew levels collect external unwind locks queued late pinned aged}; do
  for n in $(seq 1 "$runs"); do
    raw=$work/raw/$scenario-$n
    timeout -k 10s 120s "$bin" "$scenario" "$raw" < /dev/null
    python3 "$here/preprocess.py" "$raw" "$traces/${DEFECT:+$DEFECT-}$scenario-$n.json"
  done
done
