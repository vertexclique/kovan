//! Reproductions of the defects recorded in `autospec/kovan-stm/confirmed-bugs.md`, one test file
//! for each under `tests/`, and controls that run the same schedules without the defect's
//! cause. Every test states what a caller can expect of a transaction and fails where the
//! crate does otherwise.
