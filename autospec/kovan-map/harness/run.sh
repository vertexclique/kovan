#!/usr/bin/env bash
# run.sh [runs]: instrument a private copy of kovan-map, build the scenarios against it, run each
# scenario `runs` times (default 2; the `late_*` scenarios once, since they fix the order of their
# threads), and write one trace a run to ../traces/<map>/. A run is taken again with another seed, at
# most 20 times, when
#   - an event or an outcome the scenario is there for did not happen (`needs` below; "Beside" is a
#     step of another thread while one held the latch; the outcomes are named in preprocess.py),
#   - with DEFECT, the planted line did not run, or
#   - the threads hardly met: under 10 pairs of neighbouring events overlap (on a busy machine one
#     thread can be done before the next starts). Not asked of `late_*` and `iterate_moved`, which
#     hold their threads at the steps where they are to meet.
#
#   MAPS        chained hopscotch (default: both)
#   SCENARIOS   the scenarios to run (default: every one of the map)
#   DEFECT      plant this defect in the copy (hooks_chained.py, hooks_hopscotch.py: DEFECTS). The
#               traces go to ../traces/defects/<map>/: negative controls, which the validation has
#               to refuse
#   WORK        where to build (default .work)
#   TRACES      where the traces go (default ../traces)
#   JOBS        cargo's jobs (default 4)
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$here/../../..
work=${WORK:-$here/.work}
runs=${1:-2}
rm -rf "$work/kovan" "$work/kovan-map" "$work/scenarios" "$work/raw"
mkdir -p "$work"
PYTHONDONTWRITEBYTECODE=1 python3 "$here/instrument.py" "$repo/kovan-map" "$work/kovan-map" ${DEFECT:+"$DEFECT"}
# kovan is the code of the repository as it is.
mkdir "$work/kovan" && (cd "$repo/kovan" && tar cf - --exclude=target .) | (cd "$work/kovan" && tar xf -)
cp -r "$here/scenarios" "$work/scenarios"
# The copy is a workspace of its own, with the package fields and the profile of the repository's.
python3 - "$repo/Cargo.toml" "$work/Cargo.toml" <<'PY'
import re, sys
root = open(sys.argv[1]).read()
package = re.search(r"\[workspace\.package\]\n(.*?)(?=\n\[)", root, re.S).group(0)
profile = re.search(r"\[profile\.release\]\n(.*?)(?=\n\[|\Z)", root, re.S).group(0)
kovan = re.search(r"^kovan = .*$", root, re.M).group(0)
open(sys.argv[2], "w").write(
    '[workspace]\nresolver = "2"\nmembers = ["kovan", "kovan-map", "scenarios"]\n\n' + package +
    "\n\n[workspace.dependencies]\n" + kovan + "\n\n" + profile + "\n")
PY
(cd "$work" && cargo build --release -j "${JOBS:-4}" -p kovan-map-autospec-harness 2>&1 | grep -E '^(error|warning: unused)|^  *-->|Finished|panicked' | head -40)
bin=$work/target/release/kovan-map-autospec-harness
both="conditional churn grow shrink clear iterate iterate_grow clone_panic late_write late_read late_grow"
for map in ${MAPS:-chained hopscotch}; do
  traces=${TRACES:-$here/../traces}${DEFECT:+/defects}/$map
  mkdir -p "$traces"
  case $map in
    chained) all="$both held" ;;
    hopscotch) all="$both displace displace_two iterate_moved reserved shrink_fails late_move late_clear" ;;
  esac
  for scenario in ${SCENARIOS:-$all}; do
    case $map-$scenario in
      *-grow | *-shrink) needs="Publish Beside" ;;
      *-iterate_grow) needs=Publish ;;
      *-displace* | *-iterate_moved) needs=MoveStamp ;;
      *-reserved) needs="ReservedFill ReservedMet" ;;
      *-shrink_fails) needs=FailedShrink ;;
      chained-held) needs=HeldRefuse ;;
      chained-conditional) needs="HeldWrite ReadOwn" ;;
      hopscotch-conditional) needs=ReadOwn ;;
      *-clear) needs="ClearLatch Beside" ;;
      *-clone_panic) needs="Panicked Beside" ;;
      chained-late_write) needs="LinkFrozen FreezeLost" ;;
      chained-late_read) needs=PlaceLost ;;
      hopscotch-late_read) needs="StampChanged ReservedMet" ;;
      *-late_move) needs="MoveGone MoveTaken" ;;
      *) needs=Return ;;
    esac
    [[ $scenario == late_* ]] && times=1 || times=$runs
    for n in $(seq 1 "$times"); do
      raw=$work/raw/$map-$scenario-$n
      trace=$traces/${DEFECT:+$DEFECT-}$scenario-$n.json
      for attempt in $(seq 0 19); do
        rm -rf "$raw"
        timeout -k 10s 120s nice -n 10 "$bin" "$map-$scenario" "$raw" $((n + 100 * attempt)) < /dev/null
        said=$(python3 "$here/preprocess.py" "$raw" "$trace")
        for event in $needs; do [[ $said == *" $event "* ]] || continue 2; done
        [[ $scenario == late_* || $scenario == iterate_moved || ! $said =~ ,\ [0-9]\ overlaps ]] || continue
        [[ -z ${DEFECT:-} || $said == *" Planted "* ]] || continue
        echo "$said"
        continue 2
      done
      rm -f "$trace"
      echo "run.sh: $map-$scenario: no run in 20 had $needs${DEFECT:+, the planted line} and threads that met" >&2
      exit 1
    done
  done
done
