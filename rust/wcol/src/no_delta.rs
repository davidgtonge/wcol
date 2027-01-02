//! `delta` in a build without the feature of that name: no folder is a table.

use std::path::PathBuf;

use wcol_data::error::WcolResult;

use crate::open_file::OpenFile;
use crate::query::Table;

/// None there is.
pub(crate) enum DeltaFolder {}

impl DeltaFolder {
    pub fn find(_: &mut Table) -> WcolResult<Option<Self>> {
        Ok(None)
    }

    pub fn data_files(&self, _: Vec<OpenFile>) -> WcolResult<Vec<OpenFile>> {
        match *self {}
    }

    pub fn next_commit(&self) -> PathBuf {
        match *self {}
    }
}
