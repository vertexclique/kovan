# D-3: HashMap is covariant in K and V, so safe code can read a value back as a type it is not

Status: REPRODUCED. The full record is entry 3 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12) and its 50 pull requests (#1 to #54),
titles and bodies; the regression ledger `docs/REGRESSIONS.md` (R1 to R24); `CHANGELOG.md`; the
commit subjects; the comments and tests of `kovan-map`. Review threads were not searched. No
report. Pull request #41 (R9 of the ledger) corrected the map's Send and Sync bounds, not its
variance. The marker is from pull request #13 (`c1fb3d0`, 2026-06-10) and was kept by #24
(`0f88841`).

## Developer intent

Nothing in the crate mentions variance. The hopscotch map's table holds its entries in
`kovan::Atomic`, whose marker is `PhantomData<*mut T>`, so that map is invariant.

## Reproduction

Level 0 (public API, no source modification):
`../../repro/tests/test_bug3_value_type_narrowed_through_a_shared_map.rs`. The test fails in 20 of
20 runs on this tree and 20 of 20 runs on kovan 0.2.6 (`../../repro/results/tally.txt`). The
control is the hopscotch map: the same program with it is refused by the compiler (a
`compile_fail` test in `repro/src/lib.rs`).

## Model

Not a matter of a state machine: the type checker decides it.
