#!/usr/bin/env bash
# miri.sh [seeds] [parts]: what Miri says, in three parts (default: 123, all of them).
#   1. The data races of D-7 and D-11 have to be reported, and nothing in their controls.
#   2. tests/control_with_weak_memory.rs: what the models found right, with the older values that
#      weak memory lets a load return. `seeds` schedules (default 100) that seldom change from one
#      thread to another, and as many that often do. Has to pass.
#   3. The same file against copies of the crate with one memory ordering weakened in each. Has to
#      fail every time, or part 2 says nothing about that ordering. The load and the swap of a
#      SegQueue cell's state are weakened together: the swap alone is not found, because the load
#      before it orders the value too unless the pop ran out of patience.
#
#   WORK   where all of it is built (default: .work beside this script)
# Needs a nightly toolchain with Miri. Uses every processor it may run on (see taskset).
set -uo pipefail
cd "$(dirname "$0")"
seeds=${1:-100} parts=${2:-123}
export CARGO_TARGET_DIR=${WORK:-$PWD/.work}/miri
tree=$PWD/../../.. copy=$CARGO_TARGET_DIR/weak
unexpected=0

run() { # run <race | passes | fails> <flags> <test file> [test]
  local expected=$1 flags="-Zmiri-disable-isolation $2" file=$3 out got why
  shift 3
  if out=$(MIRIFLAGS=$flags cargo +nightly miri test --test "$file" -- "$@" 2>&1 < /dev/null); then
    got=passes
  else
    why=$(grep -m1 -A1 'error: Undefined Behavior: \|^thread .* panicked at ' <<< "$out" |
      sed "s/^.*\(error: Undefined Behavior\)/\1/; s|$copy/||; s/^ */         /")
    # A run that ends without either did not build, or something else went wrong.
    case $why in *": Data race"*) got=race ;; ?*) got=fails ;; *) got="ends without a reason" ;; esac
    [ "$expected" = fails ] && [ $got = race ] && got=fails
  fi
  if [ "$got" = "$expected" ]; then
    echo "  ok      $got: $file $*"
  else
    echo "  NOT OK  $got: $file $*"; tail -40 <<< "$out"; unexpected=1
  fi
  [ -z "${why:-}" ] || echo "$why"
}

cargo +nightly miri --version
if [[ $parts = *1* ]]; then
echo "1. the data races and their controls"
# The aliasing rules are off where a race is wanted, or they are what the run breaks first.
run race "-Zmiri-disable-stacked-borrows" test_bug7_safe_wait_strategy a_strategy
run passes "" test_bug7_safe_wait_strategy control
run race "-Zmiri-disable-stacked-borrows" test_bug11_two_producers_one_slot two_producers_do_not_write
run passes "" test_bug11_two_producers_one_slot control_with_a_consumer_every_event_has_one_writer
fi

many="-Zmiri-ignore-leaks -Zmiri-many-seeds=0..$seeds -Zmiri-preemption-rate"
if [[ $parts = *2* ]]; then
echo "2. what the models found right, with weak memory, twice $seeds schedules"
run passes "$many=0.01" control_with_weak_memory
run passes "$many=0.1" control_with_weak_memory
fi

[[ $parts = *3* ]] || exit $unexpected
echo "3. the same with one ordering weakened"
while IFS='|' read -r file weaker; do
  rm -rf "$copy"
  mkdir -p "$copy/autospec/kovan-queue/repro"
  cp -r "$tree"/{Cargo.toml,kovan,kovan-queue} "$copy"
  cp -r Cargo.toml src tests "$copy/autospec/kovan-queue/repro"
  python3 - "$copy/kovan-queue/src/$file" "$weaker" <<'PY' || exit 1
import sys
path, weaker = sys.argv[1:]
text = open(path).read()
for change in weaker.split("|"):
    strong, weak = change.split(" -> ")
    assert strong in text, f"{path} has no {strong!r}"
    text = text.replace(strong, weak)
open(path, "w").write(text)
PY
  echo " $file: $weaker"
  pushd "$copy/autospec/kovan-queue/repro" > /dev/null
  run fails "$many=0.1" control_with_weak_memory
  popd > /dev/null
done <<'LIST'
array_queue.rs|stamp.store(tail + 1, Ordering::Release) -> stamp.store(tail + 1, Ordering::Relaxed)
array_queue.rs|self.one_lap), Ordering::Release) -> self.one_lap), Ordering::Relaxed)
array_queue.rs|stamp.load(Ordering::Acquire) -> stamp.load(Ordering::Relaxed)
array_queue.rs|fence(Ordering::SeqCst) -> fence(Ordering::Acquire)
array_queue.rs|let tail = self.tail.load(Ordering::SeqCst) -> let tail = self.tail.load(Ordering::Relaxed)
seg_queue.rs|(EMPTY, FULL, SeqCst, SeqCst) -> (EMPTY, FULL, Relaxed, Relaxed)
seg_queue.rs|state.load(SeqCst) -> state.load(Relaxed)|state.swap(TAKEN, SeqCst) -> state.swap(TAKEN, Relaxed)
seg_queue.rs|let tw = self.tail.word.load(SeqCst) -> let tw = self.tail.word.load(Relaxed)
disruptor.rs|self.value.store(value, Ordering::Release) -> self.value.store(value, Ordering::Relaxed)
disruptor.rs|self.value.load(Ordering::Acquire) -> self.value.load(Ordering::Relaxed)
disruptor.rs|store(sequence, Ordering::Release) -> store(sequence, Ordering::Relaxed)
disruptor.rs|[index].load(Ordering::Acquire) -> [index].load(Ordering::Relaxed)
disruptor.rs|alerted.store(true, Ordering::Release) -> alerted.store(true, Ordering::Relaxed)
disruptor.rs|alerted.load(Ordering::Acquire) -> alerted.load(Ordering::Relaxed)
LIST
rm -rf "$copy"
exit $unexpected
