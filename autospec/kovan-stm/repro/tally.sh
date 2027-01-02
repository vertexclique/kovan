#!/usr/bin/env bash
# tally.sh [runs] [name]: runs the tests of this crate `runs` times (default 20), then
# std_free/run.sh as often, and prints how often each test gave which result and what was
# printed (tally.py). results/tally.txt holds this for two versions of kovan. For another version,
# copy this directory to autospec/kovan-stm/repro of its checkout and run it there.
set -eu
cd "$(dirname "$0")"
runs=${1:-20}; name=${2:-this tree}; logs=results/logs
rm -rf "$logs"; mkdir -p "$logs"
for i in $(seq "$runs"); do
  cargo test --release --no-fail-fast -- --nocapture > "$logs/run-$i.log" 2>&1 || true
done
echo "== $name: cargo test --release --no-fail-fast, $runs runs"
python3 tally.py "$logs"/run-*.log
echo
echo "== $name, kovan without its std feature: std_free/run.sh $runs"
std_free/run.sh "$runs" > /dev/null || echo "exit $?: a run did not end as it should"
python3 tally.py .std-free-work/run-*.log
