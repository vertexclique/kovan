#!/usr/bin/env bash
# check.sh [workers] [names]: the configurations of configurations.txt under TLC, one after
# the other (all, or those whose name matches the regular expression `names`), and one line
# a configuration in $OUT/RESULTS.txt: what TLC found, what the table expects, and how much
# was searched. Takes the environment of run.sh. A search stopped by its time limit is
# reported as not finished, never as a pass. With `names` the lines of the other
# configurations are kept. Exits with 1 if any line written is not as expected.
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}; mkdir -p "$out"
workers=${1:-8}; names=${2:-.}
results=$out/RESULTS.txt; touch "$results"
[ "$names" = . ] && : > "$results"
status=0
run() { # name module case planted fix expected seconds [more TLC arguments]
  local name=$1 module=$2 expect=$6 cap=$7; shift 7
  local t0=$SECONDS log=$out/$name.log found states outcome verdict=UNEXPECTED
  sed -i "/^$name /d" "$results"
  MODULE=$module "$here/run.sh" "$name" "$workers" "$cap" "$@" > /dev/null
  found=$(grep -o 'Invariant [A-Za-z]* is violated' "$log" | head -1 | awk '{print $2}')
  grep -qE 'Temporal propert(ies were|y [A-Za-z]* was) violated' "$log" && found=Temporal
  states=$(grep -o '[0-9,]* distinct states found' "$log" | tail -1)
  [ -z "$states" ] && states=$(grep -o 'Progress: [0-9,]* states checked, [0-9,]* traces generated' "$log" | tail -1)
  if [ -n "$found" ]; then outcome="violated $found"
  elif grep -q 'Model checking completed. No error has been found' "$log"; then outcome="no violation, search complete"
  elif grep -q '^Error: ' "$log"; then outcome="TLC error: $(grep -m1 '^Error: ' "$log" | cut -c1-120)"
  else outcome="no violation found, search NOT finished (stopped at ${cap}s)"; fi
  case "$expect:$outcome" in
    none:no\ violation,\ search\ complete) verdict=as-expected ;;
    walks:no\ violation\ found*) verdict=as-expected ;;
    none:no\ violation\ found*) verdict=unfinished ;;
    *) [ "$outcome" = "violated $expect" ] && verdict=as-expected ;;
  esac
  [ $verdict = as-expected ] || status=1
  printf '%-28s %-12s %s; expected %s; %s; %ss\n' "$name" "$verdict" "$outcome" "$expect" "${states:-no count}" "$((SECONDS - t0))" | tee -a "$results"
}
while read -r -a line; do
  [[ ${#line[@]} -eq 0 || ${line[0]} == \#* || ! ${line[0]} =~ $names ]] && continue
  run "${line[@]}"
done < "$here/configurations.txt"
exit $status
