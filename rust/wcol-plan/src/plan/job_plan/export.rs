//! A Parquet export's graphs: where its files go, how they are laid out and written.

use super::tables::job_tables;
use super::{next_graph, JobPlan, Next, PlanRequest, Planned};
use crate::plan::distributed::workers_for_target_file;
use crate::plan::execution_graph::{attach_output_plan, ExecutionPlan, RootOutputKind};
use crate::plan::iceberg_append::AppendTarget;
use crate::plan::job::{ExportTo, JobRequest};
use crate::plan::output_plan::{
    concat_finalizer_for_graph_tasks, default_layout_for_parquet_job, OutputFinalizer,
    OutputLayout, OutputPlan,
};
use crate::plan::physical_plan::{
    CrossSlot, GroupBytes, PhysicalPlannerConfig, Sink, WcolPhysicalPlan,
};
use crate::plan::refusal::refused;
use crate::plan::result::check_exported;
use wcol_data::error::WcolResult;
use wcol_exec::program::result_columns::{Print, ResultColumn};
use wcol_exec::tasks::finalise::coordinator::ExportFormat;
use wcol_parquet::codec::Codec;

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
        partition_by,
        layout,
        target_file_bytes,
        target_row_group_rows,
        ..
    } = request
    else {
        return Err("only a Parquet job plans an export".into());
    };
    let destination = Destination::of(to, layout, host.append.as_ref())?;
    let batch_rows = host.batch_rows;
    let mut sources = job_tables(request, &host.files, &host.iceberg)?;
    let sql = export_sql(sql, &request.sources()[0].table);
    // A top-k a JSON answer reads late is exported from the same two graphs. A
    // partitioned export of a top-k is refused below, as one pass refuses it.
    let format = export_format(*target_row_group_rows, !partition_by.is_empty(), &config);
    let late = (partition_by.is_empty()).then_some(Sink::Parquet(format));
    let planned = match next_graph(
        host.job.written(&sql),
        &mut sources,
        steps,
        batch_rows,
        &config,
        late,
    )? {
        Next::Subquery(exec, columns, group_bytes) => {
            return Ok(destination.step(exec, columns, group_bytes))
        }
        // The pick carries the export's output plan, as the read-back does.
        Next::Pick(exec, columns, group_bytes) => {
            return Ok(destination.step(destination.late(exec)?, columns, group_bytes))
        }
        Next::ReadBack(mut exec, columns) => {
            destination.written_as(&mut exec)?;
            return Ok(destination.export(destination.late(exec)?, columns, GroupBytes::NONE));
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
    let mut config = PhysicalPlannerConfig {
        max_nodes: max_nodes.max(1),
        sink: Sink::Parquet(format),
        ..config
    };
    let mut placed = planned.place(batch_rows, &config)?;
    if !partition_by.is_empty() {
        // `partitionBy` names output columns, which only the plan knows: plan once to
        // learn them, then again with the sink told which ordinals split the files.
        config.partition_columns = partition_columns(request, &placed.2)?;
        placed = planned.place(batch_rows, &config)?;
    }
    let (exec, plan, columns) = placed;
    let WcolPhysicalPlan::Scans(plan) = &plan else {
        return Err("a Parquet export the footer answers".into());
    };
    let layout = if partition_by.is_empty() {
        destination.layout.clone().unwrap_or_else(|| {
            default_layout_for_parquet_job(&plan.shape, estimated, *target_file_bytes)
        })
    } else {
        OutputLayout::Hive
    };
    let finalizer = finalizer_for_single_file_layout(&exec, &layout);
    let mut exec = attach_output_plan(exec, destination.output(layout), finalizer)?;
    destination.written_as(&mut exec)?;
    Ok(destination.export(exec, columns, plan.estimated_group_bytes))
}

/// Where a Parquet export's files go.
struct Destination<'h> {
    bucket: String,
    prefix: String,
    /// The Iceberg table they are appended to, if they are.
    append: Option<&'h AppendTarget>,
    /// How they are laid out, where that is decided before the export is planned.
    layout: Option<OutputLayout>,
}

impl<'h> Destination<'h> {
    /// A job's files go under its prefix, laid out as it asks with `layout`. An append's go
    /// where the table says, which the host knows (`append`); its steps' tables go to the
    /// job's bucket, as every job's do. Iceberg takes any number of files, so they are not
    /// joined into one.
    fn of(
        to: &ExportTo,
        layout: &Option<OutputLayout>,
        append: Option<&'h AppendTarget>,
    ) -> WcolResult<Self> {
        match to {
            ExportTo::Prefix { bucket, prefix } => Ok(Self {
                bucket: bucket.clone(),
                prefix: prefix.clone(),
                append: None,
                layout: layout.clone(),
            }),
            ExportTo::Append(_) => Ok(Self {
                bucket: "output".to_owned(),
                prefix: String::new(),
                append: Some(append.ok_or("an append without the table it appends to")?),
                layout: Some(OutputLayout::Partitioned),
            }),
        }
    }

    fn output(&self, layout: OutputLayout) -> OutputPlan {
        OutputPlan::parquet(self.bucket.clone(), self.prefix.clone(), layout)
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

    /// A step of the export: a graph whose result a later one reads.
    fn step(
        &self,
        exec: ExecutionPlan,
        columns: Vec<ResultColumn>,
        group_bytes: GroupBytes,
    ) -> JobPlan {
        JobPlan::StepParquet {
            exec,
            columns,
            bucket: self.bucket.clone(),
            prefix: self.prefix.clone(),
            group_bytes,
        }
    }

    /// The export's last graph, which writes its files.
    fn export(
        &self,
        exec: ExecutionPlan,
        columns: Vec<ResultColumn>,
        group_bytes: GroupBytes,
    ) -> JobPlan {
        JobPlan::Parquet {
            exec,
            columns,
            bucket: self.bucket.clone(),
            prefix: self.prefix.clone(),
            group_bytes,
        }
    }
}

/// Which of an export's output `columns` its `partitionBy` splits the files by.
fn partition_columns(request: &JobRequest, columns: &[ResultColumn]) -> WcolResult<Vec<u32>> {
    let names: Vec<String> = columns.iter().map(|col| col.name.clone()).collect();
    let split = request.bind_partition_by(&names)?;
    // A path holds a stored integer or text, not a typed column's printed value.
    let typed = (split.iter())
        .filter_map(|&index| columns.get(index as usize))
        .find(|column| column.print != Print::Plain);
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
    let ExecutionPlan::Graph {
        tasks,
        edges,
        root_output,
        ..
    } = exec
    else {
        return OutputFinalizer::None;
    };
    if !matches!(root_output, RootOutputKind::Parquet) {
        return OutputFinalizer::None;
    }
    let shard_ids = crate::plan::execution_graph::parquet_export_shard_task_ids(tasks, edges);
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
    match config.cross_slot {
        CrossSlot::DoRpcWcs => plain,
        CrossSlot::Thread if partitioned => ExportFormat {
            codec: Codec::Snappy,
            ..plain
        },
        CrossSlot::Thread => {
            let share = config.memory.unwrap_or(usize::MAX) / 8;
            let row_group_bytes = share.clamp(2 << 20, 16 << 20) as u32;
            ExportFormat {
                row_group_rows: rows,
                row_group_bytes,
                held_bytes: row_group_bytes / 4,
                codec: Codec::Snappy,
            }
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
        let layout = Some(OutputLayout::SingleFile);
        let destination = Destination::of(&to, &layout, None).unwrap();
        assert_eq!(destination.bucket, "b");
        assert_eq!(destination.prefix, "p/");
        assert!(destination.append.is_none());
        assert_eq!(destination.layout, layout);

        let table = crate::plan::job::IcebergName {
            catalog: "c".into(),
            namespace: vec!["n".into()],
            table: "t".into(),
        };
        let unknown = Destination::of(&ExportTo::Append(table), &layout, None);
        assert!(unknown.is_err(), "an append the host gave no table for");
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
