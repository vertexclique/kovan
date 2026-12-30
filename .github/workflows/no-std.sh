#!/usr/bin/env bash
# The kovan crates without `std`: `--no-default-features --features no-std`.
#
#   .github/workflows/no-std.sh [crate ...]
#
# With no argument, every crate that builds without `std`; CI runs one crate a job. For each:
#
# 1. The library builds, and passes clippy, for targets that have no `std`: a bare 64-bit one
#    (x86_64-unknown-none) and a 32-bit microcontroller (thumbv7em-none-eabihf, which has no
#    64-bit atomics). kovan also with `single-thread`.
# 2. Every target of the crate passes clippy without `std`, and the crate's whole test suite
#    runs through the std-free paths. The test programs have `std`, the library under test is
#    built without it, and each thread's state is one the program keeps and names with
#    `kovan::local!` (kovan/tests/support/local.rs).
# 3. A crate without `std` on a kovan that has it passes clippy: another crate of a program
#    can turn kovan's `std` on, and `std` wins.
# 4. What a program without a line it needs does: kovan without `kovan::local!` does not
#    link, and the linker names the symbol; kovan-channel without `kovan_channel::clock!`
#    links while the program makes no timed call, and does not once it calls `after`.
# 5. `--no-default-features` alone is the build with `std`, as it is for every manifest
#    written before the `no-std` feature: the crate's whole test suite runs in it, and kovan's
#    `first_use` example, which has no `kovan::local!` line, links.
#
# One cargo call a crate: crates built together share their features.
#
# Needs the two targets: rustup target add x86_64-unknown-none thumbv7em-none-eabihf
set -euo pipefail

x86="${RUSTFLAGS:--C target-feature=+cmpxchg16b}"
bare=(x86_64-unknown-none thumbv7em-none-eabihf)
crates=("$@")
[ ${#crates[@]} -eq 0 ] && crates=(kovan kovan-map kovan-stm kovan-queue kovan-channel kovan-mvcc)

# The x86-64 flag names no feature of another architecture.
flags_of() {
    if [ "$1" = x86_64-unknown-none ]; then echo "$x86"; fi
}

# A build that must fail to link for want of the symbol $1; the rest is the cargo command.
must_miss() {
    local symbol="$1" out
    shift
    if out="$("$@" 2>&1)"; then
        echo "a program without the line that defines $symbol linked" >&2
        exit 1
    fi
    if ! grep -q "$symbol" <<<"$out"; then
        echo "$out" >&2
        echo "the build failed, but not for the missing symbol $symbol" >&2
        exit 1
    fi
}

for crate in "${crates[@]}"; do
    for target in "${bare[@]}"; do
        echo "== $crate: build and clippy for $target"
        RUSTFLAGS="$(flags_of "$target")" cargo build -p "$crate" --no-default-features --features no-std --target "$target"
        RUSTFLAGS="$(flags_of "$target")" cargo clippy -p "$crate" --no-default-features --features no-std --target "$target" -- -D warnings
    done

    echo "== $crate: clippy of every target, without std"
    RUSTFLAGS="$x86" cargo clippy -p "$crate" --no-default-features --features no-std --all-targets -- -D warnings

    echo "== $crate: tests through the std-free paths"
    RUSTFLAGS="$x86" cargo test -p "$crate" --release --no-default-features --features no-std --lib --tests

    echo "== $crate: default features off and no no-std is the std build"
    RUSTFLAGS="$x86" cargo test -p "$crate" --release --no-default-features --lib --tests

    if [ "$crate" = kovan ]; then
        echo "== kovan: default features off, a program without a kovan::local! line links"
        RUSTFLAGS="$x86" cargo build -p kovan --release --no-default-features --example first_use

        for target in "${bare[@]}"; do
            echo "== kovan: build and clippy for $target, single-thread"
            RUSTFLAGS="$(flags_of "$target")" cargo build -p kovan --no-default-features --features single-thread --target "$target"
            RUSTFLAGS="$(flags_of "$target")" cargo clippy -p kovan --no-default-features --features single-thread --target "$target" -- -D warnings
        done

        echo "== kovan: one thread, single-thread"
        RUSTFLAGS="$x86" cargo test -p kovan --release --no-default-features --features single-thread --test single_thread

        echo "== kovan: a program without a kovan::local! line does not link"
        RUSTFLAGS="$x86" must_miss _kovan_local \
            cargo build -p kovan --release --no-default-features --features no-std --example first_use
    else
        echo "== $crate: clippy without std on a kovan that has it"
        RUSTFLAGS="$x86" cargo clippy -p "$crate" --no-default-features --features no-std,kovan/std -- -D warnings
    fi

    if [ "$crate" = kovan-channel ]; then
        echo "== kovan-channel: a program without timed calls links and runs without a clock! line"
        RUSTFLAGS="$x86" cargo run -p kovan-channel --release --no-default-features --features no-std --example without_a_clock

        echo "== kovan-channel: with a call of after it does not link"
        KOVAN_CHANNEL_USE_AFTER=1 RUSTFLAGS="$x86" must_miss _kovan_channel_clock \
            cargo build -p kovan-channel --release --no-default-features --features no-std --example without_a_clock
    fi
done
echo "no-std: ok"
