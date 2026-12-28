//! A Parquet export's graphs: where its files go, how they are laid out and written.

use super::tables::job_tables;
use super::{next_graph, JobPlan, Next, ParquetGraph, PlanRequest, Planned, Stage};
use crate::plan::execution_graph::{
    attach_output_plan, parquet_export_shard_task_ids, ExecutionPlan,
};
use crate::plan::iceberg_append::AppendTarget;
use crate::plan::job::{bind_partition_columns, ExportFiles, ExportTo, JobRequest};
use crate::plan::output_plan::{
    concat_finalizer_for_graph_tasks, default_layout_for_parquet_job, workers_for_target_file,
    OutputDestination, OutputFinalizer, OutputLayout, OutputPlan, TARGET_ROW_GROUP_ROWS,
};
use crate::plan::physical_plan::{
    CrossSlot, GroupBytes, PhysicalPlannerConfig, Sink, WcolPhysicalPlan,
};
use crate::plan::refusal::refused;
use crate::plan::result::check_exported;
use crate::plan::sql_parser::OutputItem;
use wcol_data::error::WcolResult;
use wcol_exec::program::result_columns::ResultColumn;
use wcol_exec::tasks::finalise::coordinator::ExportFormat;
use wcol_parquet::Codec;

/// The next graph of a Parquet export.
pub(super) fn plan_export(
    host: &PlanRequest,
    steps: &[&[u8]],
    config: PhysicalPlannerConfig,
) -> WcolResult<JobPlan> {
    let request = &host.job.request;
    let JobRequest::Parquet {
        sql,
        to,
        files,
        target_file_bytes,
        target_row_group_rows,
        ..
    } = request
    else {
        return Err("only a Parquet job plans an export".into());
    };
    let destination = Destination::of(to, files, host.append.as_ref())?;
    let batch_rows = host.batch_rows;
    let mut sources = job_tables(host)?;
    let sql = export_sql(sql, &request.sources()[0].table);
    let by = match files {
        ExportFiles::By(columns) => Some(columns),
        ExportFiles::Planned | ExportFiles::Single | ExportFiles::Partitioned => None,
    };
    let format = export_format(*target_row_group_rows, by.is_some(), &config);
    // A top-k a JSON answer reads late is exported from the same two graphs. A
    // partitioned export of a top-k is refused below, as one pass refuses it.
    let late = by.is_none().then_some(Sink::Parquet(format));
    let planned = match next_graph(
        host.job.written(&sql),
        &mut sources,
        steps,
        batch_rows,
        &config,
        late,
    )? {
        Next::Subquery(exec, columns, group_bytes) => {
            let step = destination.graph(exec, columns, group_bytes);
            return Ok(JobPlan::Parquet(Stage::Step, step));
        }
        // The pick carries the export's output plan, as the read-back does.
        Next::Pick(exec, columns, group_bytes) => {
            let step = destination.graph(destination.late(exec)?, columns, group_bytes);
            return Ok(JobPlan::Parquet(Stage::Step, step));
        }
        Next::ReadBack(mut exec, columns) => {
            destination.written_as(&mut exec)?;
            let last = destination.graph(destination.late(exec)?, columns, GroupBytes::NONE);
            return Ok(JobPlan::Parquet(Stage::Last, last));
        }
        Next::OneRow(..) => return Err(refused("a SELECT without FROM has no Parquet export")),
        Next::Groups(..) => return Err("a fingerprint query's groups for an export".into()),
        Next::Query(planned) => planned,
    };
    check_exported(planned.output())?;
    let estimated = planned.estimated_bytes()?;
    let max_nodes = match &planned {
        // Each scan writes its own files.
        Planned::Table(..) => {
            workers_for_target_file(estimated, *target_file_bytes, host.max_nodes as usize) as u32
        }
        // Its join tasks write them, however many scans they read from.
        Planned::Join(_) => config.max_nodes,
    };
    let config = PhysicalPlannerConfig {
        max_nodes: max_nodes.max(1),
        sink: Sink::Parquet(format),
        // `partitionBy` names output columns, which the query planned says before it is
        // placed: each of its items is a result column, in order.
        partition_columns: match by {
            Some(by) => partition_columns(by, planned.output())?,
            None => Vec::new(),
        },
        ..config
    };
    let (exec, plan, columns) = planned.place(batch_rows, &config)?;
    let WcolPhysicalPlan::Scans(plan) = &plan else {
        return Err("a Parquet export the footer answers".into());
    };
    let layout = destination.layout.clone().unwrap_or_else(|| {
        default_layout_for_parquet_job(&plan.shape, estimated, *target_file_bytes)
    });
    let finalizer = finalizer_for_single_file_layout(&exec, &layout);
    let mut exec = attach_output_plan(exec, destination.output(layout), finalizer)?;
    destination.written_as(&mut exec)?;
    let last = destination.graph(exec, columns, plan.estimated_group_bytes);
    Ok(JobPlan::Parquet(Stage::Last, last))
}

/// Where a Parquet export's files go.
struct Destination<'h> {
    to: OutputDestination,
    /// The Iceberg table they are appended to, if they are.
    append: Option<&'h AppendTarget>,
    /// How they are laid out, where that is decided before the export is planned.
    layout: Option<OutputLayout>,
}

impl<'h> Destination<'h> {
    /// A job's files go under its prefix, or where its host puts them, laid out as it asks with
    /// `files`. An append's go where the table says, which the host knows (`append`); its steps'
    /// tables go to the job's bucket, as every job's do. Iceberg takes any number of files, so
    /// they are not joined into one.
    fn of(
        to: &ExportTo,
        files: &ExportFiles,
        append: Option<&'h AppendTarget>,
    ) -> WcolResult<Self> {
        let layout = match files {
            ExportFiles::Planned => None,
            ExportFiles::Single => Some(OutputLayout::SingleFile),
            ExportFiles::Partitioned => Some(OutputLayout::Partitioned),
            ExportFiles::By(_) => Some(OutputLayout::Hive),
        };
        match to {
            ExportTo::Prefix { bucket, prefix } => Ok(Self {
                to: OutputDestination::Prefix {
                    bucket: bucket.clone(),
                    prefix: prefix.clone(),
                },
                append: None,
                layout,
            }),
            ExportTo::Host => Ok(Self {
                to: OutputDestination::Host,
                append: None,
                layout,
            }),
            ExportTo::Append(_) => Ok(Self {
                to: OutputDestination::Prefix {
                    bucket: "output".to_owned(),
                    prefix: String::new(),
                },
                append: Some(append.ok_or("an append without the table it appends to")?),
                layout,
            }),
        }
    }

    fn output(&self, layout: OutputLayout) -> OutputPlan {
        OutputPlan {
            destination: self.to.clone(),
            layout,
        }
    }

    /// `exec` with the output plan of a late read's graph, which no task finalises: its one
    /// object laid out as the job asks, else as a single file, as an ordered export's is.
    fn late(&self, exec: ExecutionPlan) -> WcolResult<ExecutionPlan> {
        let layout = self.layout.clone().unwrap_or(OutputLayout::SingleFile);
        attach_output_plan(exec, self.output(layout), OutputFinalizer::None)
    }

    /// Make the files `exec` writes the table's, of an append.
    fn written_as(&self, exec: &mut ExecutionPlan) -> WcolResult<()> {
        match self.append {
            Some(target) => target.write_as(exec),
            None => Ok(()),
        }
    }

    /// The export's graph `exec`.
    fn graph(
        &self,
        exec: ExecutionPlan,
        columns: Vec<ResultColumn>,
        group_bytes: GroupBytes,
    ) -> ParquetGraph {
        ParquetGraph {
            exec,
            columns,
            to: self.to.clone(),
            group_bytes,
        }
    }
}

/// Which of an export's output `columns` its `partitionBy`, `by`, splits the files by.
fn partition_columns(by: &[String], columns: &[OutputItem]) -> WcolResult<Vec<u32>> {
    let names: Vec<String> = columns.iter().map(|col| col.name.clone()).collect();
    let split = bind_partition_columns(by, &names)?;
    // A path holds a stored integer or text, not a typed column's printed value.
    let typed = (split.iter())
        .filter_map(|&index| columns.get(index as usize))
        .find(|column| !column.print.is_stored());
    if let Some(typed) = typed {
        return Err(refused(format!(
                "partitionBy {} is a DATE, TIME, TIMESTAMP, DECIMAL or UUID, which a path does not print",
                typed.name
            ),
        ));
    }
    Ok(split)
}

/// An export's SQL. No SQL is the identity transform: every column, every row. The table's name
/// is quoted, as it may be a keyword or hold a hyphen.
fn export_sql(sql: &Option<String>, table: &str) -> String {
    sql.clone()
        .unwrap_or_else(|| format!("SELECT * FROM \"{table}\""))
}

fn finalizer_for_single_file_layout(
    exec: &ExecutionPlan,
    layout: &OutputLayout,
) -> OutputFinalizer {
    if !matches!(layout, OutputLayout::SingleFile) {
        return OutputFinalizer::None;
    }
    let ExecutionPlan::Graph(graph) = exec else {
        return OutputFinalizer::None;
    };
    let shard_ids = parquet_export_shard_task_ids(graph);
    if shard_ids.len() > 1 {
        return concat_finalizer_for_graph_tasks(&shard_ids);
    }
    OutputFinalizer::None
}

/// How a job writes its files. On Workers they stay as they were. The native host writes them to a
/// disk, where Snappy makes ClickBench's hits a third of the size or less, and in fewer row groups:
/// the file's footer grows by each of them, and is held until the end. A row group gathers there,
/// in pages of the rows held, up to an eighth of the memory. A partitioned export's scan has
/// several files open, so theirs end with each write.
fn export_format(rows: u32, partitioned: bool, config: &PhysicalPlannerConfig) -> ExportFormat {
    let plain = ExportFormat::plain(rows);
    match gathered_bytes(config) {
        None => plain,
        Some(_) if partitioned => ExportFormat {
            codec: Codec::Snappy,
            ..plain
        },
        Some(row_group_bytes) => ExportFormat {
            row_group_rows: rows,
            row_group_bytes,
            held_bytes: row_group_bytes / 4,
            codec: Codec::Snappy,
        },
    }
}

/// How a step writes the table the next one reads: uncompressed, a page a column, as it is read
/// once. The native host opens each task that writes one with room for all it may hold, so there it
/// holds no more rows than an export does.
pub(crate) fn table_format(config: &PhysicalPlannerConfig) -> ExportFormat {
    let plain = ExportFormat::plain(TARGET_ROW_GROUP_ROWS);
    ExportFormat {
        held_bytes: gathered_bytes(config).map_or(plain.held_bytes, |bytes| bytes / 4),
        ..plain
    }
}

/// The bytes a row group gathers on the native host: an eighth of the memory, within bounds.
/// `None` on Workers, where none gathers.
fn gathered_bytes(config: &PhysicalPlannerConfig) -> Option<u32> {
    match config.cross_slot {
        CrossSlot::DoRpcWcs => None,
        CrossSlot::Thread => {
            let share = config.memory.map_or(usize::MAX, |memory| memory.graph) / 8;
            Some(share.clamp(2 << 20, 16 << 20) as u32)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::job_plan::tests::hint;

    /// A job's files go to its prefix as it lays them out; an append needs its table.
    #[test]
    fn an_export_goes_to_its_prefix_or_its_table() {
        let to = ExportTo::Prefix {
            bucket: "b".into(),
            prefix: "p/".into(),
        };
        let files = ExportFiles::Single;
        let destination = Destination::of(&to, &files, None).unwrap();
        assert_eq!(destination.to.prefix().unwrap(), ("b", "p/"));
        assert!(destination.append.is_none());
        assert_eq!(destination.layout, Some(OutputLayout::SingleFile));

        let table = crate::plan::job::IcebergName {
            catalog: "c".into(),
            namespace: vec!["n".into()],
            table: "t".into(),
        };
        let unknown = Destination::of(&ExportTo::Append(table), &files, None);
        assert!(unknown.is_err(), "an append the host gave no table for");
    }

    /// A step's table is written within the memory its host has: what an export's sink holds
    /// there, and what it always did on Workers.
    #[test]
    fn a_steps_table_holds_no_more_rows_than_an_export() {
        let held = |body: &str| {
            let mut config = PhysicalPlannerConfig::default();
            hint(&mut config, body).unwrap();
            let format = table_format(&config);
            assert_eq!(
                (format.row_group_bytes, format.codec),
                (0, Codec::Uncompressed)
            );
            format.held_bytes
        };
        assert_eq!(held("{}"), 16 << 20);
        assert_eq!(held(r#"{"host":"native"}"#), 4 << 20);
        assert_eq!(held(r#"{"host":"native","memoryBytes":67108864}"#), 2 << 20);
        assert_eq!(
            held(r#"{"host":"native","memoryBytes":1048576}"#),
            512 << 10
        );
    }

    /// Workers' files stay as they are, uncompressed.
    #[test]
    fn only_a_native_hosts_export_is_compressed_and_gathers_its_row_groups() {
        let format = |body: &str, partitioned| {
            let mut config = PhysicalPlannerConfig::default();
            hint(&mut config, body).unwrap();
            export_format(1000, partitioned, &config)
        };
        let plain = ExportFormat::plain(1000);
        assert_eq!(format("{}", false), plain);
        assert_eq!(format(r#"{"memoryBytes":67108864}"#, false), plain);
        let gathered = |memory: &str| {
            let format = format(memory, false);
            assert_eq!((format.row_group_rows, format.codec), (1000, Codec::Snappy));
            (format.row_group_bytes >> 20, format.held_bytes >> 20)
        };
        assert_eq!(gathered(r#"{"host":"native"}"#), (16, 4));
        assert_eq!(
            gathered(r#"{"host":"native","memoryBytes":67108864}"#),
            (8, 2)
        );
        let snappy = ExportFormat {
            codec: Codec::Snappy,
            ..plain
        };
        assert_eq!(format(r#"{"host":"native"}"#, true), snappy);
    }
}
