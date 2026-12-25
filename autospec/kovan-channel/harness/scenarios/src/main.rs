//! `kovan-channel-autospec-harness <scenario> <directory>`: runs one scenario against the
//! instrumented copy of kovan-channel and writes each thread's events to
//! `<directory>/<thread>.ndjson` and its channels, or its clock, to `<directory>/header.json`.

mod free;
mod gated;
mod party;
mod timed;

use party::Run;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [scenario, dir] = &args[..] else {
        eprintln!("usage: kovan-channel-autospec-harness <scenario> <directory>");
        std::process::exit(2);
    };
    let mut run = Run::default();
    // Threads that no gate orders make pauses of their own.
    let all = [(free::ALL, true), (gated::ALL, false), (timed::ALL, true)];
    let found = all.iter().find_map(|(all, free)| {
        let (_, scenario) = all.iter().find(|(name, _)| name == scenario)?;
        Some((scenario, *free))
    });
    let Some((scenario, free)) = found else {
        eprintln!("unknown scenario {scenario}; there are");
        for (all, _) in all {
            let names: Vec<&str> = all.iter().map(|(name, _)| *name).collect();
            eprintln!("  {}", names.join(" "));
        }
        std::process::exit(2);
    };
    run.free = free;
    scenario(&mut run);
    run.end(dir).expect("the trace could not be written");
}
