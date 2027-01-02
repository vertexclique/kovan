//! Scenarios for the trace validation of kovan-map (`autospec/kovan-map/`).
//!
//! `kovan-map-autospec-harness <map>-<scenario> <directory> <seed>` runs one scenario against
//! the instrumented copy of the crate and writes each thread's events to
//! `<directory>/<thread>.ndjson`, and what the trace specification needs to know of the run to
//! `<directory>/meta.json`. The seed picks the calls each thread makes; when they meet is up to
//! the machine.
//!
//! The harness records the start and the answer of each call (`Call`, `Return`, `Panicked`); the
//! instrumented copy records every step inside it. Keys and values are numbers, a key is its own
//! hash, and every write brings a value of its own (thread * 1000 + n).

mod maps;
mod scenarios;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let [_, name, dir, seed] = &args[..] else {
        panic!("usage: {} <map>-<scenario> <directory> <seed>", args[0]);
    };
    let seed = seed.parse().expect("the seed is a number");
    let (map, scenario) = name.split_once('-').expect("<map>-<scenario>");
    // The one panic a scenario makes on purpose says nothing on standard error.
    std::panic::set_hook(Box::new(|info| {
        if !info.payload().is::<maps::Armed>() {
            eprintln!("{info}");
        }
    }));
    let cap = match map {
        "chained" => scenarios::run::<maps::Chained>(scenario, seed),
        "hopscotch" => scenarios::run::<maps::Hopscotch>(scenario, seed),
        other => panic!("no map {other}: chained or hopscotch"),
    };
    kovan_map::autospec::dump(dir).expect("the trace directory is writable");
    let panics = scenario == "clone_panic";
    std::fs::write(
        format!("{dir}/meta.json"),
        format!("{{\"map\":\"{map}\",\"seed\":{seed},\"cap\":{cap},\"panics\":{panics}}}\n"),
    )
    .expect("the trace directory is writable");
}
