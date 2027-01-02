#!/usr/bin/env bash
# coverage.sh [workers=4]: which branches of the models' steps the complete searches take, written to
# $OUT/coverage/branch-coverage.txt (branch_coverage.py says what a branch is). Runs some searches of
# check.sh once more with TLC's counts, which makes them half as long again: a short list that takes
# every branch any complete search takes. Takes the environment of run.sh.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
export OUT=${OUT:-$here/out}/coverage
rm -rf "$OUT"; mkdir -p "$OUT"
for search in \
  chained/MC_hunt_{clone_undo_two,iter,clear} chained/MC_fix_own_node \
  hopscotch/MC_hunt_{resize_live,displace_two,shrink_fails,conditional_absent,iter} \
  hopscotch/MC_fix_{reserved_wide_live,clear_wide}; do
  "$here/run.sh" "${search%/*}" "${search#*/}" "${1:-4}" 1800 -coverage 1 > /dev/null
done
python3 "$here/branch_coverage.py" "$OUT" | tee "$OUT/branch-coverage.txt"
