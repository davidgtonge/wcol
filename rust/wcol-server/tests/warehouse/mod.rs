//! `wcol-lake`'s warehouse, and an engine that reads it.

#![allow(dead_code, unused_imports, reason = "each test uses a part of it")]

#[path = "../../../wcol-lake/tests/warehouse/mod.rs"]
mod lake;

use std::sync::Arc;

use wcol_cache::Blocks;
use wcol_host::file_at::temp_file;
use wcol_lake::Lake;
use wcol_tables::engine::Engine;
use wcol_tables::remote::{CacheFile, Remote};
use wcol_tables::tables::Table;

pub use lake::{expected, fixtures, serve, warehouse, Served, TOKEN};

pub fn client(served: &Arc<Served>, token: &str) -> Engine {
    remote(Some(lake::lake(served, token)))
}

pub fn table(name: &str, table: &str) -> Table {
    Table::Iceberg {
        name: name.into(),
        of: lake::name(table),
    }
}

/// An engine that reads files elsewhere too, and has kept nothing.
pub fn remote(lake: Option<Lake>) -> Engine {
    let blocks = Blocks::new(CacheFile(temp_file().unwrap()), 64 << 20).unwrap();
    let remote = Some(Remote::new(lake.map(wcol_tables::lake::Lake::new), blocks));
    Engine { remote }
}
