#!/usr/bin/env bash
# run.sh [runs]: STM-2 in a build of kovan without its `std` feature, which is what catches a
# destructor's panic (kovan/src/reclaim.rs, free_batch_list). kovan-stm as it is always builds
# kovan with that feature. So this makes a copy of kovan-stm in ../.std-free-work whose manifest
# leaves the feature out (and leaves out kovan-map, which no source file uses and which would
# turn the feature on again); the sources are not touched. Then it runs the first test of
# ../tests/test_bug2_panic_crosses_a_commit.rs and the controls against the copy, `runs` times
# (default 1). Exits 0 when every run ended as confirmed-bugs.md says: the test failed, the
# controls passed.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../../.." && pwd)
work=$here/../.std-free-work
rm -rf "$work"; mkdir -p "$work/tests-std-free"
cp -r "$repo/kovan-stm" "$work/kovan-stm"
sed -i -e '/^kovan-map = /d' -e 's/, "kovan-map\/[a-z]*"//' "$work/kovan-stm/Cargo.toml"
{
  printf '[workspace]\nresolver = "2"\nmembers = ["kovan-stm", "tests-std-free"]\n\n'
  sed -n '/^\[workspace.package\]/,/^$/p' "$repo/Cargo.toml"
  printf '[workspace.dependencies]\nkovan = { path = "%s/kovan", default-features = false }\n' "$repo"
} > "$work/Cargo.toml"
cat > "$work/tests-std-free/Cargo.toml" <<'TOML'
[package]
name = "kovan-stm-autospec-std-free"
version = "0.0.0"
edition = "2024"
publish = false

[dev-dependencies]
kovan = { workspace = true }
kovan-stm = { path = "../kovan-stm" }
TOML
mkdir "$work/tests-std-free/src"; cp "$here/../src/lib.rs" "$work/tests-std-free/src/"
cp -r "$here/../tests" "$work/tests-std-free/tests"
cd "$work/tests-std-free"
if cargo tree -e features,all -i kovan 2>/dev/null | grep -q 'kovan feature "std"'; then
  echo "kovan's std feature is on in this build: it shows nothing" >&2; exit 2
fi
bad=0
for i in $(seq "${1:-1}"); do
  log=$work/run-$i.log
  cargo test --release --no-fail-fast --test test_bug2_panic_crosses_a_commit \
    -- --nocapture a_destructor_that_panics > "$log" 2>&1 || true
  cargo test --release --no-fail-fast --test control_destructor_in_a_commit \
    --test control_one_engine --test control_ends_of_a_transaction >> "$log" 2>&1 || true
  grep -E '^test |^the transaction |^ *(left|right): ' "$log" || true
  grep -q '^test a_destructor_that_panics_in_a_commit_leaves_no_lock_behind ... .*FAILED' "$log" \
    || grep -q 'test result: FAILED. 0 passed; 1 failed' "$log" || bad=1
  [ "$(grep -c '^test .* \.\.\. ok' "$log")" -ge 9 ] || bad=1
done
exit $bad
