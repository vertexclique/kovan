#!/usr/bin/env bash
# run.sh: the two fixes of STM-3 that are code (one_clock.patch, check.patch; entry 3 of
# ../../confirmed-bugs.md), each on a private copy of kovan-stm in ../.engines-work. The crate is
# not touched, and neither patch is meant as the final text. For the crate as it is and for each
# patch it prints what the tests of STM-3 and the crate's own tests say, and the instructions a
# transaction takes (steps.c counts them, so the machine may be busy). Then the transactions a
# second of eight threads that share no variable, with one engine and with an engine each, in 10
# rounds of a second for each. What else the machine does moves these numbers, so each is
# also given as a part of the crate's own, with an engine each, in the same round.
# results.txt is its output on the machine it names.
set -eu
here=$(cd "$(dirname "$0")" && pwd); repo=$(cd "$here/../../../.." && pwd); work=$here/../.engines-work
rm -rf "$work"; mkdir -p "$work"
cc -O2 -o "$work/steps" "$here/steps.c"
echo "$(rustc -V), $(uname -srm), $(nproc) threads, load average $(cut -d' ' -f1-3 /proc/loadavg)"
for name in as_is one_clock check; do
  at=$work/$name; mkdir -p "$at/cost/src" "$at/cost/tests"
  cp -r "$repo/kovan-stm" "$at/"
  ln -s "$repo/kovan" "$at/kovan"   # the crate's tests share kovan's harnesses by this path
  [ "$name" = as_is ] || (cd "$at" && git apply -p0 "$here/$name.patch")
  {
    printf '[workspace]\nresolver = "2"\nmembers = ["kovan-stm", "cost"]\n\n'
    sed -n '/^\[workspace.package\]/,/^$/p; /^\[profile.release\]/,/^$/p' "$repo/Cargo.toml"
    printf '[workspace.dependencies]\nkovan = { path = "%s/kovan" }\nkovan-map = { path = "%s/kovan-map" }\n' "$repo" "$repo"
  } > "$at/Cargo.toml"
  printf '[package]\nname = "cost"\nversion = "0.0.0"\nedition = "2024"\npublish = false\n\n[dependencies]\nkovan = { workspace = true }\nkovan-stm = { path = "../kovan-stm" }\n' > "$at/cost/Cargo.toml"
  cp "$here/cost.rs" "$at/cost/src/main.rs"
  cp -r "$here/../tests/common" "$here/../tests/test_bug3_two_engines.rs" "$here/../tests/control_one_engine.rs" "$at/cost/tests/"
  cd "$at"
  printf '\n== %s\n' "$name"
  cargo test --release --no-fail-fast -p cost > "$at/tests.log" 2>&1 || true
  sed -nE 's/^ +Running tests\/(\S+) .*/\1/p; s/^test (\S+) \.\.\. (ok|FAILED)/  \2 \1/p' "$at/tests.log"
  grep -o 'This variable belongs to .*' "$at/tests.log" | sort | uniq -c || true
  cargo test --release --no-fail-fast -p kovan-stm > "$at/crate.log" 2>&1 || true
  awk '/^test result:/ { ok += $4; bad += $6 } END { printf "the tests of kovan-stm: %d passed, %d failed\n", ok, bad }' "$at/crate.log"
  cargo build --release -p cost 2> "$at/build.log"
  # The instructions of one transaction: the start and the end of the process cancel out.
  # 256 is a multiple of 64, so whole batches of retired nodes are counted.
  each() {
    local few many
    few=$("$work/steps" target/release/cost steps "$1" "$2" 256); many=$("$work/steps" target/release/cost steps "$1" "$2" 512)
    awk "BEGIN { printf \"%.1f\", ($many - $few) / 256 }"
  }
  none=$(each 0 0); one=$(each 1 0); eight=$(each 8 0); update=$(each 1 1)
  echo "instructions: $none a transaction that does nothing, $one one load, $eight eight loads, $update one load and one store"
done
for round in $(seq 10); do
  for name in as_is one_clock check; do
    for engines in 1 8; do "$work/$name/target/release/cost" apart 8 "$engines" >> "$work/$name.$engines"; done
  done
done
printf '\n== eight threads, no variable shared, load average %s\n' "$(cut -d' ' -f1-3 /proc/loadavg)"
python3 - "$work" <<'PY'
import statistics, sys
rounds = {(name, engines): [float(line) for line in open(f"{sys.argv[1]}/{name}.{engines}")]
          for name in ("as_is", "one_clock", "check") for engines in (1, 8)}
for (name, engines), got in rounds.items():
    part = statistics.median(a / b for a, b in zip(got, rounds["as_is", 8]))
    print(f"{name}, {engines} engine(s): {statistics.median(got):.1f} million transactions a second"
          f" ({min(got)} to {max(got)}), {part:.2f} of as_is with 8 engines")
PY
