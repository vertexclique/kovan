#!/usr/bin/env bash
# run.sh [runs]: instrument a private copy of kovan, build the scenarios against it, run
# each scenario `runs` times (default 3), and write one trace a run to ../traces, compressed
# (gzip -n: no name and no time in the file, so the same trace gives the same bytes). The
# scenarios of a thread that finds no thread ID left run against a second copy whose table has
# one page, so 128 IDs (instrument.py, PAGES).
# With DEFECT set (see instrument.py) the copy carries a seeded defect and the traces go to
# ../traces/defects: negative controls, which the validation has to refuse.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$here/../../..
work=${WORK:-$here/.work}
runs=${1:-3}
rm -rf "$work"
build() { # directory pages (empty: as many as the code has)
  mkdir -p "$1"
  PAGES=$2 python3 "$here/instrument.py" "$repo/kovan" "$1/kovan" ${DEFECT:+"$DEFECT"}
  cp -r "$here/scenarios" "$1/scenarios"
  # The copy is a workspace of its own, with the package fields of the repository's.
  python3 - "$repo/Cargo.toml" "$1/Cargo.toml" <<'PY'
import re, sys
root = open(sys.argv[1]).read()
package = re.search(r"\[workspace\.package\]\n(.*?)(?=\n\[)", root, re.S).group(0)
profile = re.search(r"\[profile\.release\]\n(.*?)(?=\n\[|\Z)", root, re.S).group(0)
open(sys.argv[2], "w").write(
    '[workspace]\nresolver = "2"\nmembers = ["kovan", "scenarios"]\n\n' + package + "\n\n" + profile + "\n")
PY
  (cd "$1" && cargo build --release -p kovan-autospec-harness 2>&1 | tail -3)
}
traces=$here/../traces${DEFECT:+/defects}
mkdir -p "$traces"
for scenario in ${SCENARIOS:-first_use id_reuse second_page late_section replace kept_guard kept_by_destructor owed_exit no_id id_in_exit}; do
  case $scenario in
    no_id | id_in_exit) copy=$work/one-page pages=1 ;;
    *) copy=$work/whole pages= ;;
  esac
  [ -d "$copy" ] || build "$copy" "$pages"
  for n in $(seq 1 "$runs"); do
    raw=$work/raw/$scenario-$n trace=$traces/${DEFECT:+$DEFECT-}$scenario-$n.json
    rm -rf "$raw"
    timeout -k 10s 120s "$copy/target/release/kovan-autospec-harness" "$scenario" "$raw" < /dev/null
    python3 "$here/preprocess.py" "$raw" "$trace"
    gzip -nf "$trace"
  done
done
