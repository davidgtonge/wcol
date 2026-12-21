//! Query output layout and post-graph finalisation (concat, manifest).

use crate::plan::physical_plan::Shape;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutputFormat {
    Json,
    Parquet,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutputLayout {
    SingleFile,
    /// One object per writing task.
    Partitioned,
    /// One object or more per `partitionBy` value per task, under Hive paths. The node sink
    /// frames its files (`formats::parquet::partitioned`), and the host splits them.
    Hive,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputDestination {
    pub bucket: String,
    /// Public prefix for parquet jobs (`{prefix}_manifest.json` pointer).
    pub prefix: String,
    /// When set, the final single object is written at this key (concat jobs).
    pub object_key: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputPlan {
    pub format: OutputFormat,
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
    /// Reserved; not implemented.
    #[allow(dead_code)]
    ConcatJson {
        partition_order: Vec<u32>,
    },
}

impl OutputPlan {
    pub fn parquet(bucket: String, prefix: String, layout: OutputLayout) -> Self {
        Self {
            format: OutputFormat::Parquet,
            destination: OutputDestination {
                bucket,
                prefix,
                object_key: None,
            },
            layout,
        }
    }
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

pub fn parse_layout_from_job(body: &str) -> Option<OutputLayout> {
    let value: serde_json::Value = serde_json::from_str(body).ok()?;
    let output = value.get("output")?;
    let layout = output.get("layout")?.as_str()?;
    match layout {
        "single-file" | "single_file" => Some(OutputLayout::SingleFile),
        "partitioned" => Some(OutputLayout::Partitioned),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unordered_export_defaults_partitioned() {
        let shape = Shape::Parts {
            project: None,
            row_group_rows: 1,
            partition_columns: Vec::new(),
        };
        assert!(matches!(
            default_layout_for_parquet_job(&shape, 1, 1),
            OutputLayout::Partitioned
        ));
    }
}
