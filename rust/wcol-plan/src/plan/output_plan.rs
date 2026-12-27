//! Query output layout and post-graph finalisation (concat, manifest).

use wcol_data::error::WcolResult;

use crate::plan::physical_plan::Shape;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutputLayout {
    SingleFile,
    /// One object per writing task.
    Partitioned,
    /// One object or more per `partitionBy` value per task, under Hive paths. The node sink
    /// frames its files (`formats::parquet::partitioned`), and the host splits them.
    Hive,
}

/// Where a Parquet job's files go.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutputDestination {
    /// Under `prefix` of `bucket`, where `{prefix}_manifest.json` names them.
    Prefix { bucket: String, prefix: String },
    /// Where the host that runs the plan puts them.
    Host,
}

impl OutputDestination {
    /// Its bucket and prefix, for the wire to a host that is told them.
    pub(crate) fn prefix(&self) -> WcolResult<(&str, &str)> {
        match self {
            Self::Prefix { bucket, prefix } => Ok((bucket, prefix)),
            Self::Host => Err("an export to where its host puts it has no bucket".into()),
        }
    }
}

/// Where and how a Parquet job writes its files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputPlan {
    pub destination: OutputDestination,
    pub layout: OutputLayout,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutputFinalizer {
    None,
    /// Concatenate committed Parquet shards in this task-id order.
    ConcatParquet {
        partition_order: Vec<u32>,
    },
}

/// Pick layout when the job body did not specify one.
pub fn default_layout_for_parquet_job(
    shape: &Shape,
    estimated_output_bytes: u64,
    target_file_bytes: u64,
) -> OutputLayout {
    let ordered = match shape {
        // Each scan writes its own part.
        Shape::Parts { .. } => return OutputLayout::Partitioned,
        Shape::RangeSort { .. } => true,
        Shape::Rows { sort, limit, .. } | Shape::HashWindows { sort, limit, .. } => {
            !sort.is_empty() || limit.is_some()
        }
        Shape::Gather(merge) | Shape::Hash { merge, .. } => {
            !merge.sort.is_empty() || merge.limit.is_some()
        }
    };
    if ordered || estimated_output_bytes <= target_file_bytes.max(1) {
        // A sorted or limited result is one writer's: one file.
        OutputLayout::SingleFile
    } else {
        OutputLayout::Partitioned
    }
}

/// Build finaliser for single-file parquet: concat shard tasks in stable task-id order.
pub fn concat_finalizer_for_graph_tasks(task_ids: &[u32]) -> OutputFinalizer {
    if task_ids.is_empty() {
        OutputFinalizer::None
    } else {
        OutputFinalizer::ConcatParquet {
            partition_order: task_ids.to_vec(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unordered_export_defaults_partitioned() {
        let shape = Shape::Parts {
            format: wcol_exec::tasks::finalise::coordinator::ExportFormat::plain(1),
            partition_columns: Vec::new(),
        };
        assert!(matches!(
            default_layout_for_parquet_job(&shape, 1, 1),
            OutputLayout::Partitioned
        ));
    }
}
