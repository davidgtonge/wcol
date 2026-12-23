//! WCOL as a Node.js add-on: the native half of the `wcol` npm package (`nodejs/`), the only code
//! that loads it. `events.js` starts a query, says each time it takes a batch, and stops it early.
//! `cli.js` runs the `wcol` command.
//!
//! - [`run`]: a query on a thread of its own, from its request to its last event.
//! - [`values`]: an answer's columns as the JavaScript side reads them.
//! - [`gate`]: how far a query runs ahead of its reader, and its end when nobody reads on.
//! - [`napi`]: Node-API, with every `unsafe` of the crate.

#![deny(unused, dead_code)]

mod gate;
mod napi;
mod run;
mod values;

use std::sync::Arc;

use gate::Gate;
use napi::{Call, Js};
use serde::de::DeserializeOwned;
use wcol::{alloc_track, command};

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// What the add-on exports.
const FUNCTIONS: &[(&str, napi::Function)] = &[
    ("start", start),
    ("grant", grant),
    ("stop", stop),
    ("giveBack", give_back),
    ("command", run_command),
];

/// `start(request, on)`: run the query of `request`, JSON, and call `on` with each of its events
/// ([`run`]). What it returns is for `grant` and `stop`, and stops the query once it is garbage.
fn start(call: &Call) -> Result<Js, String> {
    let request = json(call)?;
    let gate = Arc::new(Gate::new());
    let own = Arc::clone(&gate);
    call.spawn(1, &gate, move |to| run::run(&request, &own, &to))?;
    Ok(Js::Query(gate))
}

/// `grant(query)`: a batch was taken, so there is room for another.
fn grant(call: &Call) -> Result<Js, String> {
    call.gate(0)?.grant();
    Ok(Js::Undefined)
}

/// `stop(query)`: nobody reads on.
fn stop(call: &Call) -> Result<Js, String> {
    call.gate(0)?.stop();
    Ok(Js::Undefined)
}

/// `giveBack(on)`: return to the system the memory that queries have freed. It takes some 30 ms a
/// GiB, so on a thread as a query's is, which has nothing to tell `on`.
fn give_back(call: &Call) -> Result<Js, String> {
    let gate = Arc::new(Gate::new());
    call.spawn(0, &gate, |_| alloc_track::give_back_freed())?;
    Ok(Js::Undefined)
}

/// `command(args)`: run the `wcol` command with `args`, a JSON array, and give its exit code. For
/// `cli.js` alone: it takes the process, and its JavaScript thread until the answer is out.
fn run_command(call: &Call) -> Result<Js, String> {
    let args: Vec<String> = json(call)?;
    Ok(Js::Number(command::run(args.into_iter()).into()))
}

/// The first argument of `call`, JSON.
fn json<T: DeserializeOwned>(call: &Call) -> Result<T, String> {
    serde_json::from_str(&call.text(0)?).map_err(|err| format!("a request: {err}"))
}
