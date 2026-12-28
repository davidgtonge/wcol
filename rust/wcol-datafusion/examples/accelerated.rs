//! A query of your own in an accelerated session, and which part of it WCOL does (`WcolExec`):
//!
//! ```text
//! cargo run --release --example accelerated -- hits.parquet 'SELECT ... FROM t ...'
//! ```
//!
//! The first argument, a Parquet file or a folder of them, is the table `t`.

use datafusion::error::Result;
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use wcol_datafusion::accelerated;

#[tokio::main]
async fn main() -> Result<()> {
    let mut arguments = std::env::args().skip(1);
    let (Some(path), Some(sql)) = (arguments.next(), arguments.next()) else {
        eprintln!("usage: accelerated <Parquet file or folder> <SQL over t>");
        std::process::exit(2);
    };
    let context = accelerated(SessionContext::new());
    context
        .register_parquet("t", path, ParquetReadOptions::default())
        .await?;
    let explain = format!("EXPLAIN {sql}");
    context.sql(&explain).await?.show().await?;
    context.sql(&sql).await?.show().await
}
