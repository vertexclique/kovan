#!/usr/bin/env bash
# run.sh [runs]: instrument a private copy of kovan-stm, build the scenarios against it (and
# against the repository's kovan), run each scenario `runs` times (default 3), and write one
# trace a run to ../traces.
#
#   DEFECT=<name>   the copy carries a seeded defect (see instrument.py) and the traces go to
#                   ../traces/defects: negative controls, which the validation has to refuse
#   FINDINGS=1      the scenarios that take the path of a finding instead, on the code as it is;
#                   their traces go to ../traces/findings (../spec/findings.sh checks them)
#   STD_FREE=1      build kovan without its `std` feature; with FINDINGS=1, the scenario that
#                   needs it
#   SCENARIOS, WORK, JOBS   which scenarios, where to build, cargo's -j
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../.." && pwd)
work=${WORK:-$here/.work${STD_FREE:+-std-free}}
runs=${1:-3}
if [ -z "${FINDINGS:-}" ]; then known="transfer skew overlap ends inner"
elif [ -z "${STD_FREE:-}" ]; then known="blocked engines undone"
else known=panics; fi
mkdir -p "$work"
rm -rf "$work/kovan-stm" "$work/scenarios" "$work/raw"
python3 "$here/instrument.py" "$repo/kovan-stm" "$work/kovan-stm" ${DEFECT:+"$DEFECT"}
cp -r "$here/scenarios" "$work/scenarios"
# The copy is a workspace of its own, with the package fields and the release profile of the
# repository's, and the repository's kovan and kovan-map. Without `std` it goes without
# kovan-map, which no source file uses and which would turn the feature on again.
python3 - "$repo" "$work" "${STD_FREE:-}" <<'PY'
import re, sys
repo, work, std_free = sys.argv[1:]
root = open(f"{repo}/Cargo.toml").read()
package = re.search(r"\[workspace\.package\]\n(.*?)(?=\n\[)", root, re.S).group(0)
profile = re.search(r"\[profile\.release\]\n(.*?)(?=\n\[|\Z)", root, re.S).group(0)
kovan = f'kovan = {{ path = "{repo}/kovan"' + (", default-features = false" if std_free else "") + " }\n"
open(f"{work}/Cargo.toml", "w").write(
    '[workspace]\nresolver = "2"\nmembers = ["kovan-stm", "scenarios"]\n\n' + package
    + "\n\n[workspace.dependencies]\n" + kovan
    + ("" if std_free else f'kovan-map = {{ path = "{repo}/kovan-map" }}\n') + "\n" + profile + "\n")
if std_free:
    manifest = f"{work}/kovan-stm/Cargo.toml"
    text = re.sub(r'(?m)^kovan-map = .*\n|, "kovan-map/[a-z]*"', "", open(manifest).read())
    open(manifest, "w").write(text)
PY
(cd "$work" && cargo build --release -j "${JOBS:-4}" -p kovan-stm-autospec-harness 2>&1 | tail -3)
bin=$work/target/release/kovan-stm-autospec-harness
traces=$here/../traces${DEFECT:+/defects}${FINDINGS:+/findings}
mkdir -p "$traces"
for scenario in ${SCENARIOS:-$known}; do
  for n in $(seq 1 "$runs"); do
    raw=$work/raw/$scenario-$n
    # The program ends with 3 when the scenario's own check failed: right for a copy with a
    # seeded defect only.
    timeout -k 10s 120s "$bin" "$scenario" "$raw" "$n" < /dev/null || [ "$?.${DEFECT:-}" = "3.${DEFECT:-none}" ]
    python3 "$here/preprocess.py" "$raw" "$traces/${DEFECT:+$DEFECT-}$scenario-$n.json"
  done
done
