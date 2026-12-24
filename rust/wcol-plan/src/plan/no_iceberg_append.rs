//! `iceberg_append` in a build without the `iceberg` feature: no Iceberg table can be appended
//! to, so none is, and a job that asks to is refused (`job_sources`).

use wcol_data::error::WcolResult;

use crate::plan::execution_graph::ExecutionPlan;
use crate::plan::iceberg_table::not_built;

/// None there is.
pub enum AppendTarget {}

impl AppendTarget {
    pub fn parse(_: &[u8]) -> WcolResult<Self> {
        Err(not_built())
    }

    pub(crate) fn write_as(&self, _: &mut ExecutionPlan) -> WcolResult<()> {
        match *self {}
    }
}

pub fn append_wire(_: &[u8]) -> WcolResult<Vec<u8>> {
    Err(not_built())
}
