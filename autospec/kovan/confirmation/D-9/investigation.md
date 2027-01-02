# D-9: A destructor that drops the last guard of a section after the exit runs the exit inside the flush that runs it

Status: REPRODUCED: another thread gets the ID of a flush that is still running. No visible
effect of it was produced. The full record is entry 9 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By reading the exit for the fix of D-8, and then in the model: the exit run by the drop of a
section's last guard had no regard to where that drop happened.

## Novelty

Searched as for D-2. Nothing on an exit that runs inside a flush or a retire.

## Developer intent

The comment above the release of the ID says that it is given back once the destructors have
run, since one may pin or load. The case here is the other way round: the exit runs inside a
destructor, and the flush around it goes on with the ID.

## Reproduction

Level 0 (public API, no source modification):
`../../repro/tests/test_bug9_exit_inside_a_flush.rs`. With every other ID in use, another
thread's pin gets the flushing thread's ID while the flush runs, 20 of 20 runs on kovan 0.2.6;
its control passes. On the code as it is both pass, 20 of 20
(`../../repro/results/tally.txt`).

What the flush does with an ID it no longer has is to help, in the slots of that ID, a thread
whose load is in the slow path. The thread that has the ID by then works in the same slots
when it helps. No run was made to show what follows from that, and the model leaves the slow
path out.

## Model

`MC_seeded_exit_inside` (ExitOutside: the exit starts inside a reclamation of its handle),
`MC_seeded_exit_inside_id` (AdvanceHasId: the flush advances the epoch in the slots of an ID
that is no longer its thread's); `MC_owed_exit` and `MC_owed_exit_beside` hold on the code as
it is.
