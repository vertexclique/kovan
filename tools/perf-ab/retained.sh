#!/usr/bin/env bash
# The bytes each structure holds under a producer and a consumer, built in one tree of kovan
# (src/bin/retained.rs says what is counted).
#
#   tools/perf-ab/retained.sh <label> <tree directory>
#
# Builds as run.sh does and writes results/<label>-retained.csv beside this script,
# `workload,peak_bytes,ops_per_second`.
set -euo pipefail

[ $# -eq 2 ] || { echo "usage: $0 <label> <tree directory>" >&2; exit 2; }
here=$(cd "$(dirname "$0")" && pwd -P)
tree=$(cd "$2" && pwd -P)
BUILD_ONLY=1 "$here/run.sh" "$1" "$tree"
mkdir -p "$here/results"
"$tree/tools/perf-ab/target/release/retained" > "$here/results/$1-retained.csv"
echo "$here/results/$1-retained.csv"
