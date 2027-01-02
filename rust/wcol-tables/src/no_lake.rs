//! `lake` in a build without the `iceberg` feature: there is no catalog, and no table of one.

use wcol::query;
use wcol_data::error::WcolResult;
use wcol_data::stop::Until;
use wcol_plan::plan::job::{IcebergName, Sql};
use wcol_remote::client::Usage;

use crate::engine::Took;
use crate::tables::Version;

/// None there is.
pub enum Lake {}

/// None there is.
#[derive(Clone, PartialEq)]
pub enum Snapshot {}

impl Lake {
    pub(crate) fn usage(&self) -> Usage {
        match *self {}
    }

    pub(crate) fn locate(&self, _: &str, _: &IcebergName, _: &Until) -> WcolResult<Snapshot> {
        match *self {}
    }

    pub(crate) fn warm(&self, _: &Snapshot, _: &Until) -> WcolResult<()> {
        match *self {}
    }

    pub(crate) fn open(
        &self,
        _: &[&Snapshot],
        _: Sql<'_>,
        _: &Until,
    ) -> WcolResult<(Vec<query::Tables>, Took)> {
        match *self {}
    }
}

pub(crate) fn at(version: Snapshot, _: &[String]) -> Version {
    match version {}
}
