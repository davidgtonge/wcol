//! WCOL as a Node.js add-on: the native half of the `@wcol/node` npm package (`nodejs/`), the only code
//! that loads it. `events.js` connects to tables, starts a query of them, says each time it takes
//! a batch, and stops it early. `cli.js` runs the `wcol` command.
//!
//! - [`run`]: a query on a thread of its own, from its request to its last event.
//! - [`params`]: the values of its parameters, from JavaScript.
//! - [`values`]: an answer's columns as the JavaScript side reads them.
//! - [`arrow`]: an answer as the bytes of an Arrow IPC stream.
//! - [`gate`]: how far a query runs ahead of its reader, and its end when nobody reads on.
//! - [`napi`]: Node-API, with every `unsafe` of the crate.

#![deny(unused, dead_code)]
// Only `napi` holds `unsafe`.
#![deny(unsafe_code)]
#![warn(clippy::unwrap_used)]

mod arrow;
mod gate;
mod napi;
mod params;
mod run;
mod values;

use std::sync::Arc;

use gate::{Gate, Reader};
use napi::{Call, Js};
use serde::de::DeserializeOwned;
use wcol::command;
use wcol::package::{Connection, Files};
use wcol::remote::Stores;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_host::alloc_track;

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// What the add-on exports.
const FUNCTIONS: &[(&str, napi::Function)] = &[
    ("connect", connect),
    ("close", close),
    ("start", start),
    ("take", take),
    ("stop", stop),
    ("giveBack", give_back),
    ("command", run_command),
];

/// `connect(tables, remote)`: tables for `start` to query, JSON ([`Named`](wcol::package::Named), an
/// array of each), whose files may be in S3 and at URLs too if `remote`, JSON, is true. It opens
/// nothing yet.
fn connect(call: &Call) -> WcolResult<Js> {
    let files = match json(call, 1)? {
        true => Files::HereOrS3(Stores::default()),
        false => Files::Here,
    };
    let connection = Arc::new(Connection::new(json(call, 0)?, files));
    Ok(Js::Held(Box::new(connection)))
}

/// `close(connection)`: close its files, once the queries that read them have ended.
fn close(call: &Call) -> WcolResult<Js> {
    call.held::<Arc<Connection>>(0)?.close();
    Ok(Js::Undefined)
}

/// `start(connection, request, on)`: run the query of `request`, JSON, and call `on` with each of
/// its events ([`run`]). What it returns is for `take` and `stop`, and stops the query once it is
/// garbage.
fn start(call: &Call) -> WcolResult<Js> {
    let connection = Arc::clone(call.held::<Arc<Connection>>(0)?);
    let request = json(call, 1)?;
    let gate = Arc::new(Gate::new());
    let own = Arc::clone(&gate);
    call.spawn(2, Some(&gate), move |to| {
        run::run(&connection, request, &own, &to);
    })?;
    Ok(Js::Held(Box::new(Reader(gate))))
}

/// `take(query)`: an array of a batch's [`Values`](gate::Values), once for each `"batch"`. It makes
/// room for another first, as long text takes JavaScript's thread 10 ms a batch to copy.
fn take(call: &Call) -> WcolResult<Js> {
    let batch = call.held::<Reader>(0)?.0.take();
    batch.map(Js::List).ok_or_else(|| "no batch to take".into())
}

/// `stop(query)`: nobody reads on.
fn stop(call: &Call) -> WcolResult<Js> {
    call.held::<Reader>(0)?.0.stop();
    Ok(Js::Undefined)
}

/// `giveBack(on)`: return to the system the memory that queries have freed. It takes some 30 ms a
/// GiB, so on a thread as a query's is, which has nothing to tell `on`.
fn give_back(call: &Call) -> WcolResult<Js> {
    call.spawn(0, None, |_| alloc_track::give_back_freed())?;
    Ok(Js::Undefined)
}

/// `command(args)`: run the `wcol` command with `args`, a JSON array, and give its exit code. For
/// `cli.js` alone: it takes the process, and its JavaScript thread until the answer is out.
fn run_command(call: &Call) -> WcolResult<Js> {
    let args: Vec<String> = json(call, 0)?;
    Ok(Js::Number(command::run(args.into_iter()).into()))
}

/// Argument `at` of `call`, JSON.
fn json<T: DeserializeOwned>(call: &Call, at: usize) -> WcolResult<T> {
    request(&call.text(at)?)
}

/// What `text`, JSON, asks for. JSON that says something else is the caller's: `index.js` passes
/// on the tables and options it was given.
fn request<T: DeserializeOwned>(text: &str) -> WcolResult<T> {
    let wrong = |err| WcolError::new(ErrorClass::BadInput, format!("a request: {err}"));
    serde_json::from_str(text).map_err(wrong)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_that_is_not_what_was_asked_for_is_bad_input() {
        let error = request::<Vec<String>>("[1]").unwrap_err();
        assert_eq!(error.class(), ErrorClass::BadInput);
        assert_eq!(
            error.as_str(),
            "a request: invalid type: integer `1`, expected a string at line 1 column 2"
        );
        assert_eq!(request::<Vec<String>>(r#"["a"]"#).unwrap(), ["a"]);
    }
}
