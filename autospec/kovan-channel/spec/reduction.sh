#!/usr/bin/env bash
# reduction.sh [workers] [cases]: is anything lost by what keeps the searches of MC.tla small?
# Each case is searched with the reduction and the view (`MCNext`, `View`), and again with
# every step where it falls and with every state as it is. The two have to reach the same
# quiet states: those in which no party has a step that the reduction takes first, compared
# by the fingerprints of their views. One line a case in $OUT/REDUCTION.txt; exits with 1 if a
# case differs or did not end in 600 s. Takes the environment of run.sh.
set -u
here=$(cd "$(dirname "$0")" && pwd)
export OUT=${OUT:-$here/out}; mkdir -p "$OUT"
workers=${1:-4}
cases=${2:-one two fifo take race last close task both passon waker again slot full bdisc kept fullgone afull sagain room ack1 aack1 ack aack ackgone livefull livetask chunks}
results=$OUT/REDUCTION.txt; : > "$results"
status=0
search() { # case, specification, line of MC.cfg to leave out: prints the number of distinct
           # states; the quiet ones are left in $OUT/quiet_<case>_<specification>.txt
  local name=quiet_$1_$2
  sed -e "s/Case = .*/Case = \"$1\"/" -e "s/^SPECIFICATION .*/SPECIFICATION $2/" \
    -e "/^$3/d" -e '/^INVARIANTS/,$d' "$here/MC.cfg" > "$here/$name.cfg"
  printf 'INVARIANTS\n    ShowQuiet\n' >> "$here/$name.cfg"
  "$here/run.sh" "$name" "$workers" 600 -fp 0 > /dev/null; rm -f "$here/$name.cfg"
  grep -o '"QUIET", -*[0-9]*' "$OUT/$name.log" | sort -u > "$OUT/$name.txt"
  grep '[0-9] distinct states found' "$OUT/$name.log" | tail -1 | grep -o '[0-9,]* distinct' | tr -dc 0-9
  grep -q 'Model checking completed. No error has been found' "$OUT/$name.log"
}
for case in $cases; do
  verdict=same
  few=$(search "$case" MCSpec NOTHING) || verdict=unfinished
  all=$(search "$case" FullSpec VIEW) || verdict=unfinished
  quiet=$(wc -l < "$OUT/quiet_${case}_MCSpec.txt")
  [ $verdict = same ] && { cmp -s "$OUT/quiet_${case}_MCSpec.txt" "$OUT/quiet_${case}_FullSpec.txt" || verdict=DIFFERENT; }
  [ "$quiet" -gt 0 ] || verdict=NOTHING
  [ $verdict = same ] || status=1
  printf '%-10s %-10s %7s quiet states; %8s distinct states instead of %8s\n' "$case" "$verdict" "$quiet" "$few" "$all" | tee -a "$results"
done
exit $status
