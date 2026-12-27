//! Amazon Athena beside a query server, which answers what it can itself.
//!
//! [`Beside`] hands Athena the queries that the server did not answer, and answers Athena's own API
//! (its `api`), so that Athena's clients need no more than the server's address. Of the server it
//! knows only that it is [`Here`]: something that answers SQL, or says why it does not.

#![forbid(unsafe_code)]
#![warn(clippy::unwrap_used)]

mod api;
mod beside;
mod client;
mod executions;
mod output;
mod request;
mod result_set;

use wcol_data::error::WcolResult;
use wcol_plan::plan::ResultType;
use wcol_request::room::Share;
use wcol_request::stop::Watch;

pub use beside::{Beside, Handed, Times};
pub use client::Athena;

/// What answers queries here, before Athena is asked.
pub trait Here: Send + Sync {
    /// The answer to `sql`, unless `watch` stops it. An error is why Athena must answer it.
    fn answer(&self, sql: &str, watch: &mut Watch<'_>) -> WcolResult<Answer>;
}

pub struct Answer {
    /// Its columns' names and its rows, as WCOL prints them.
    pub json: String,
    /// Its columns' types.
    pub types: Vec<ResultType>,
    /// The room that it has.
    pub share: Share,
}
