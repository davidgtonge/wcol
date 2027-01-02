//! The data files of a lake's tables as a run opens them: each with its footer, kept in memory
//! between queries.

use std::sync::Arc;

use wcol::query::RemoteVersion;
use wcol::remote::open_parquet;
use wcol_cache::Kept;
use wcol_data::error::WcolResult;
use wcol_data::stop::Until;
use wcol_parquet::footer_plan::{Bounds, Plan, SplitHint};
use wcol_remote::concurrent;
use wcol_remote::s3::{Object, S3};

use crate::remote::REQUESTS;

/// Memory for footers.
pub const FOOTER_BYTES: u64 = 256 << 20;

/// A data file as it was when its footer was read.
pub struct DataFile {
    pub file: Arc<dyn RemoteVersion>,
    /// What planning needs of it.
    pub plan: Arc<Plan>,
}

pub struct Footers(Kept<Arc<DataFile>>);

impl Default for Footers {
    fn default() -> Self {
        Self(Kept::new(FOOTER_BYTES))
    }
}

impl Footers {
    /// The files of each of `tables`, whose objects are in `s3`, waited for `until` then.
    pub fn of(
        &self,
        s3: &Arc<S3>,
        tables: &[&[Object]],
        until: &Until,
    ) -> WcolResult<Vec<Vec<Arc<DataFile>>>> {
        let objects: Vec<&Object> = tables.iter().copied().flatten().collect();
        let files = concurrent::map(&objects, REQUESTS, |object| {
            self.0.get(object.to_string(), || {
                // Its end is not kept: the cache has a small file whole from the first read of it.
                let (file, plan) = open_parquet(s3, Object::clone(object), false, until)?;
                let bytes = plan_bytes(&plan);
                let (file, plan) = (Arc::new(file), Arc::new(plan));
                Ok((bytes, Arc::new(DataFile { file, plan })))
            })
        })?;
        let mut files = files.into_iter();
        let own = |table: &&[Object]| files.by_ref().take(table.len()).collect();
        Ok(tables.iter().map(own).collect())
    }
}

/// The heap a parsed footer holds, near enough to bound what is kept by: its column chunks, row
/// groups, leaves and each leaf's split hint.
fn plan_bytes(plan: &Plan) -> u64 {
    let hints = plan.split_hints.iter().map(|hint| match hint {
        SplitHint::Bytes(Bounds { min, max }) => {
            [min, max].into_iter().flatten().map(Vec::len).sum()
        }
        SplitHint::Unknown | SplitHint::Float(_) => 0,
    });
    let names: usize = plan.leaves.iter().map(|leaf| leaf.name.len()).sum();
    let bytes = size_of_val(plan.chunks.as_slice())
        + size_of_val(plan.row_groups.as_slice())
        + size_of_val(plan.leaves.as_slice())
        + size_of_val(plan.field_ids.as_slice())
        + names
        + size_of_val(plan.split_hints.as_slice())
        + hints.sum::<usize>();
    bytes as u64
}
