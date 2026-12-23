//! `iceberg_table` in a build without the `iceberg` feature: no Iceberg table can be read, so
//! none is, and a job that names one is refused.

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_parquet::footer_plan::Plan;

use crate::plan::TableFile;

/// None there is.
#[derive(Clone, Debug, PartialEq)]
pub enum IcebergTable {}

impl IcebergTable {
    pub fn parse(_: &[u8]) -> WcolResult<Self> {
        Err(not_built())
    }

    pub(crate) fn file_count(&self) -> usize {
        match *self {}
    }

    pub(crate) fn without_rows(&self) -> Plan {
        match *self {}
    }

    pub(crate) fn data_files(&self, _: &[TableFile]) -> WcolResult<Vec<TableFile>> {
        match *self {}
    }
}

pub fn read_table_wire(_: &[u8]) -> WcolResult<String> {
    Err(not_built())
}

pub(crate) fn not_built() -> WcolError {
    WcolError::new(
        ErrorClass::Refused,
        "this WCOL was built without the iceberg feature, which an Iceberg table needs",
    )
}
