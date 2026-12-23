#!/usr/bin/env bash
# kovan without `std`.
#
#   .github/workflows/no-std.sh
#
# 1. The library builds, and passes clippy, for targets that have no `std`: a bare 64-bit one
#    (x86_64-unknown-none) and a 32-bit microcontroller (thumbv7em-none-eabihf, which has no
#    64-bit atomics), with the thread's state named by the program and with `single-thread`.
# 2. The whole test suite of the crate runs through the std-free paths. The test programs
#    have `std`, the library under test is built without it, and each thread's state is one
#    the program keeps and names with `kovan::local!` (tests/support/local.rs).
# 3. The program with one thread runs with `single-thread`.
# 4. A program that has no `kovan::local!` line does not link, and the linker names the
#    symbol that is missing.
#
# Needs the two targets: rustup target add x86_64-unknown-none thumbv7em-none-eabihf
set -euo pipefail

x86="${RUSTFLAGS:--C target-feature=+cmpxchg16b}"
bare=(x86_64-unknown-none thumbv7em-none-eabihf)

for target in "${bare[@]}"; do
    # The x86-64 flag names no feature of another architecture.
    flags=""
    [ "$target" = x86_64-unknown-none ] && flags="$x86"
    for features in "" "single-thread"; do
        echo "== build and clippy: $target, features [$features]"
        RUSTFLAGS="$flags" cargo build -p kovan --no-default-features --features "$features" --target "$target"
        RUSTFLAGS="$flags" cargo clippy -p kovan --no-default-features --features "$features" --target "$target" -- -D warnings
    done
done

echo "== clippy: every target of the crate, without std"
RUSTFLAGS="$x86" cargo clippy -p kovan --no-default-features --all-targets -- -D warnings

echo "== tests through the std-free paths"
RUSTFLAGS="$x86" cargo test -p kovan --release --no-default-features --lib --tests

echo "== one thread: single-thread"
RUSTFLAGS="$x86" cargo test -p kovan --release --no-default-features --features single-thread --test single_thread

echo "== a program without a kovan::local! line does not link"
if out="$(RUSTFLAGS="$x86" cargo build -p kovan --release --no-default-features --example first_use 2>&1)"; then
    echo "a program without a kovan::local! line linked" >&2
    exit 1
fi
if ! grep -q '_kovan_local' <<<"$out"; then
    echo "$out" >&2
    echo "the build failed, but not for the missing symbol _kovan_local" >&2
    exit 1
fi
echo "no-std: ok"
