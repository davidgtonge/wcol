//! Amazon Athena beside a query server, which answers what it can itself.
//!
//! [`Beside`] hands Athena the queries that the server did not answer, and answers Athena's own API
//! (its `api`), so that Athena's clients need no more than the server's address. Of the server it
//! knows only that it is [`Here`]: something that answers SQL, or says why it does not.

#![forbid(unsafe_code)]

mod api;
mod beside;
mod client;
mod executions;
mod output;
mod result_set;

use std::sync::atomic::AtomicBool;

use wcol_data::error::WcolResult;
use wcol_plan::plan::ResultType;

pub use beside::{Beside, Handed};
pub use client::Athena;

/// What answers queries here, before Athena is asked.
pub trait Here: Send + Sync {
    /// The answer to `sql`, unless `stop` is set. An error is why Athena must answer it.
    fn answer(&self, sql: &str, stop: &AtomicBool) -> WcolResult<Answer>;
}

pub struct Answer {
    /// Its columns' names and its rows, as WCOL prints them.
    pub json: String,
    /// Its columns' types.
    pub types: Vec<ResultType>,
}
