//! A JOIN's graph: each side's scans send the columns the join reads by their key's hash to the
//! join's tasks, which join each partition and run the rest of the query over the joined rows
//! through a scan's output stage, into the shape a scan's rows would feed. An INNER, FULL or LEFT
//! JOIN builds the side taken to send less once filtered; a SEMI or ANTI JOIN its right side, and
//! probes with the left, whose rows it keeps.

use crate::plan::column_types::{check_read, key_kind, narrowest};
use crate::plan::execution_graph::{build_join_graph, ExecutionGraph, ExecutionPlan, SentKeys};
use crate::plan::logical::WcolLogicalPlan;
use crate::plan::physical_plan::{
    join_shape, join_task_count, may_be_infinite, row_id_column, GraphMemory, LeafStats,
    ParquetMetadataCatalog, PhysicalPlannerConfig, ScanPlan, Sink, WcolPhysicalPlan,
    MAX_SIDE_SCANS,
};
use crate::plan::query_dispatch::{
    computed_catalog_column, leaf_columns, lower_rows, node_programs, row_id_catalog_column,
    shape_graph, sql_error, NodeProgram, Table, COMBINER_BYTES,
};
use crate::plan::refusal::refused;
use crate::plan::result::result_columns;
use crate::plan::scans::scan_output;
use crate::plan::sources::{SourceTable, Sources, StepColumns};
use crate::plan::sql_parser::{
    break_ties_at_limit, plan_lowered_join, Column, JoinKind as Kind, KeyKind, OutputItem, Query,
    Reads, SelectItem,
};
use crate::plan::table_files::TableFiles;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::WcolResult;
use wcol_exec::program::compute::Computed;
use wcol_exec::program::native::NativeHost;
use wcol_exec::program::types::NodeId;
use wcol_exec::tasks::join::{JoinKind, JoinProgram, KeyPair, Side, Sides};
use wcol_exec::tasks::scan::program::{
    Keep, RowGroups, RowSend, Rows, ScanInput, ScanOutput, ScanProgram, ScanSource,
};
use wcol_predicate::Predicate;

/// The part of the probe side's rows past which the keys sent keep too many for it to wait for
/// them: to test for the keys costs what it spares at about 0.8. No more of them are sent than
/// that, either.
const MOST_SENT: f64 = 0.75;

/// The most pairs of rows that a join on no equality may have to test, by its tables' rows: one
/// task tests them all, in seconds.
const MAX_PAIRS: u64 = 10_000_000;

mod kept;
mod split;
use kept::kept_part;
pub(super) use kept::known_part;
use split::{pair_every_row, split, Split, Typed};

/// A JOIN of two of a job's tables, planned but for where it runs and what takes its rows.
pub(crate) struct PlannedJoin<'s> {
    kind: Kind,
    pub read: [&'s SourceTable; 2],
    tables: [Table<'s>; 2],
    /// The columns the whole query computes, those of its sides' keys too.
    computed: Vec<Computed>,
    split: Split,
    /// Whether it pairs every row of a side with every row of the other, as no equality joins them:
    /// every row then has the one key.
    pairs_every_row: bool,
    /// Its result columns, as its SQL names them.
    pub output: Vec<OutputItem>,
}

/// `query`, a JOIN of two of `sources`' tables, whose result columns `written` names.
pub(crate) fn plan_join<'s>(
    query: Query<'_>,
    written: &[SelectItem<'_>],
    sources: &'s Sources,
) -> WcolResult<PlannedJoin<'s>> {
    let Reads::Join(join) = &query.from else {
        return Err("a join's plan of a query of one table".into());
    };
    let (kind, sides) = (join.kind, join.sides);
    let read = [sources.table(sides[0].0 .0)?, sources.table(sides[1].0 .0)?];
    let tables = [read[0].planned()?, read[1].planned()?];
    let leaves = [tables[0].files.leaves()?, tables[1].files.leaves()?];
    let columns: Vec<Column<'_>> = (sides.iter().zip(read).zip(leaves))
        .flat_map(|(((_, name), table), leaves)| {
            let named = |column| Column {
                side: Some(name.0),
                ..column
            };
            leaf_columns(leaves, table.numbers()).into_iter().map(named)
        })
        .collect();
    let (logical, output, mut on) =
        plan_lowered_join(query, written, &columns).map_err(sql_error)?;
    let mut logical = break_ties_at_limit(logical, &output).map_err(sql_error)?;
    let widths = catalog_widths(&tables);
    let pairs_every_row = pair_every_row(&mut logical, &mut on, kind, widths);
    if pairs_every_row {
        check_pairs(tables.each_ref().map(|table| table.files.most_rows()))?;
    }
    let names = sides.map(|(table, _)| table.0);
    let mut split = split(&logical, &on, kind, widths, names)?;
    for (side, table) in split.sides.iter_mut().zip(&tables) {
        if side.plan.columns.is_empty() {
            // Only its rows count.
            side.plan.columns.extend(narrowest(&table.files)?);
        }
        check_read(&side.plan.columns, &table.files)?;
    }
    Ok(PlannedJoin {
        kind,
        read,
        tables,
        computed: logical.computed,
        split,
        pairs_every_row,
        output,
    })
}

/// Refuses a join on no equality of two tables that have up to `rows` past [`MAX_PAIRS`]. It counts
/// what the tables have, not what a filter keeps, as no plan knows that.
fn check_pairs(rows: [u64; 2]) -> WcolResult<()> {
    let [left, right] = rows;
    if left.saturating_mul(right) <= MAX_PAIRS {
        return Ok(());
    }
    Err(refused(format!(
        "a JOIN on no equality of a column of each side, where its tables have more than \
         {MAX_PAIRS} pairs of rows, here up to {left} rows and {right}: join them on an equality, \
         or make a side smaller in a query of its own, with DISTINCT, GROUP BY or LIMIT"
    )))
}

/// Which side of a join its tasks hold the rows of, and which they probe those with: 0 the
/// left, 1 the right.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Roles {
    build: usize,
    probe: usize,
}

impl Roles {
    /// The join holds its build side's rows: the smaller by `sent_bytes`, what each side's scans
    /// are taken to send ([`kept_part`]). Of a SEMI or ANTI JOIN they are the right's: it stops
    /// at a left row's first match, where with the left's held it would look for the rows of every
    /// right one. So are those of a LEFT JOIN of equal sides: it then keeps no build row of no
    /// match to send at the end.
    fn of(kind: Kind, sent_bytes: [u64; 2]) -> Self {
        let [left, right] = sent_bytes;
        let build = match kind {
            Kind::Inner | Kind::Full => usize::from(right < left),
            Kind::Left => usize::from(right <= left),
            Kind::Semi | Kind::Anti => 1,
        };
        Self {
            build,
            probe: 1 - build,
        }
    }
}

fn join_kind(kind: Kind, roles: Roles) -> JoinKind {
    let left = match roles.build {
        0 => Side::Build,
        _ => Side::Probe,
    };
    match kind {
        Kind::Inner => JoinKind::Inner,
        Kind::Left => JoinKind::Outer(left),
        Kind::Full => JoinKind::Full,
        Kind::Semi => JoinKind::Semi,
        Kind::Anti => JoinKind::Anti,
    }
}

impl PlannedJoin<'_> {
    /// Its graph, its downstream's physical plan, and its result columns.
    pub(crate) fn place(
        &self,
        batch_rows: u32,
        config: &PhysicalPlannerConfig,
    ) -> WcolResult<(ExecutionPlan, WcolPhysicalPlan, StepColumns)> {
        let Self {
            tables,
            split,
            output,
            ..
        } = self;
        let bytes = [0, 1].map(|at| sent_bytes(&tables[at].files, &split.sides[at].plan));
        let rows = tables.each_ref().map(|table| table.files.rows());
        let parts =
            [0, 1].map(|at| kept_part(&split.sides[at].plan.filter, tables[at].files.objects()));
        let kept = [0, 1].map(|at| (bytes[at] as f64 * parts[at]) as u64);
        let roles = Roles::of(self.kind, kept);
        let tasks = match self.pairs_every_row {
            true => 1,
            false => join_task_count(
                bytes[roles.build],
                rows[roles.probe],
                &config.hash_aggregate,
            ),
        };

        let catalog = self.joined_catalog()?;
        let metadata = joined_metadata(tables, catalog_widths(tables));
        let joined = &split.joined;
        let (shape, group_bytes) =
            join_shape(joined, &metadata, tasks as usize, rows[roles.probe], config)?;
        let plan = ScanPlan {
            shape,
            scans: Default::default(),
            columns: joined.columns.clone(),
            filter: joined.filter.clone(),
            computed: joined.computed.clone(),
            estimated_group_bytes: group_bytes,
        };
        let result = result_columns(&WcolPhysicalPlan::Scans(plan.clone()), output)?;
        let lent: Vec<u32> = (joined.columns.iter().copied())
            .chain(joined.computed.iter().map(|column| column.id))
            .collect();
        let stage = scan_output(
            &plan.shape,
            &lent,
            &joined.computed,
            &catalog,
            COMBINER_BYTES,
            &result,
        )?;
        let stages = (0..tasks)
            .map(|task| producer(task, batch_rows, &catalog, joined, stage.clone()))
            .collect();
        let side_scans = self.side_scans(roles, tasks, batch_rows, config)?;
        let ports = side_scans.each_ref().map(|scans| scans.len() as u32);
        let join = |stage: ScanProgram| self.program(roles, ports, stage);
        let graph_over = |stages| shape_graph(&plan, stages, config, &result);
        let graph = ExecutionGraph {
            sent_keys: self.sent_keys(
                roles,
                ports,
                rows[roles.build] as f64 * parts[roles.build],
                config,
            ),
            ..build_join_graph(stages, graph_over, side_scans, join, config)?
        };
        let columns = StepColumns::new(result, output);
        Ok((
            ExecutionPlan::Graph(graph),
            WcolPhysicalPlan::Scans(plan),
            columns,
        ))
    }

    /// The keys that the build side's scans, taken to send `sent` rows, are to tell the probe
    /// side's of, `scans` of each: where the join drops probe rows of no match, and they are few
    /// enough beside the probe side's.
    fn sent_keys(
        &self,
        roles: Roles,
        scans: [u32; 2],
        sent: f64,
        config: &PhysicalPlannerConfig,
    ) -> Option<SentKeys> {
        let host = NativeHost::HERE?;
        // Of files that come from afar, waiting to read costs more than it spares.
        config.graph_rows?;
        // A key that every row has drops none.
        if self.pairs_every_row {
            return None;
        }
        match join_kind(self.kind, roles) {
            JoinKind::Inner | JoinKind::Semi | JoinKind::Outer(Side::Build) => {}
            JoinKind::Outer(Side::Probe) | JoinKind::Full | JoinKind::Anti => return None,
        }
        let order = [roles.build, roles.probe];
        let probe = &self.split.sides[roles.probe].plan;
        let [built, rows] = order.map(|side| self.tables[side].files.rows());
        // A probe row's key between the ends of the build side's is taken to be in that side's
        // file, as an order's customer is, until a filter drops it. A step's table may have dropped
        // any.
        let stored = match self.read[roles.build].is_own() {
            true => built,
            false => u64::MAX,
        };
        let room = config.memory.map_or(usize::MAX, |memory| memory.set()) as u64;
        let keys = self.split.keys.iter().enumerate();
        keys.filter(|(_, key)| !key.null_safe).find_map(|(at, _)| {
            let columns = order.map(|side| self.split.sides[side].hashed[at]);
            let build = integers(&self.tables[roles.build], columns[0])?;
            let probed = integers(&self.tables[roles.probe], columns[1])?;
            let (least, most) = (build.0.max(probed.0), build.1.min(probed.1));
            let span = most
                .checked_sub(least)?
                .checked_add(1)
                .filter(|&span| span > 0)? as u64;
            let is_listed = |one: &Predicate| {
                let of = columns[1];
                matches!(one, Predicate::In { column, negated: false, .. } if *column == of)
            };
            let within = span as f64 / (probed.1.abs_diff(probed.0) as f64 + 1.0);
            let matched = within * sent / span.min(stored) as f64;
            let pays = matched.max(sent / rows as f64) <= MOST_SENT
                && span / 8 <= rows.min(room)
                && !probe.filter.iter().any(is_listed);
            pays.then_some(SentKeys {
                scans,
                columns,
                least,
                span,
                host,
            })
        })
    }

    /// The joined rows' columns: each table's, those of a side the join pads with NULLs
    /// nullable, a row id's place, then each computed column, and each again, as a side that
    /// computes it for its key sends it ([`Joining::sent`]): there, of the type of the file's
    /// column it is equated with, which the comparison put in one unit with it ([`Typed`]).
    fn joined_catalog(&self) -> WcolResult<Vec<CatalogColumn>> {
        let Self {
            tables,
            computed,
            split,
            ..
        } = self;
        let widths = catalog_widths(tables);
        let mut catalog = [&tables[0].catalog[..], &tables[1].catalog[..]].concat();
        let (left, right) = catalog.split_at_mut(widths[0] as usize);
        for (padded, columns) in self.kind.pads().into_iter().zip([left, right]) {
            for column in columns.iter_mut().filter(|_| padded) {
                column.max_def = column.max_def.max(1);
                column.null_free = false;
            }
        }
        catalog.push(row_id_catalog_column());
        let range = |id: u32| {
            let (table, leaf) = match id.checked_sub(widths[0]) {
                None => (&tables[0], id),
                Some(leaf) => (&tables[1], leaf),
            };
            table.metadata.leaf(leaf)?.int_range
        };
        let infinite = |id, ticks| may_be_infinite(id, ticks, computed, &range);
        for column in computed {
            let entry = computed_catalog_column(column, &catalog, infinite)?;
            catalog.push(entry);
        }
        catalog.extend_from_within(catalog.len() - computed.len()..);
        for Typed { computed, stored } in split.keys.iter().filter_map(|key| key.typed) {
            catalog[computed as usize].logical = catalog[stored as usize].logical;
        }
        Ok(catalog)
    }

    /// Each side's scans, the build side's first, sending their rows to `tasks` join tasks by
    /// their key's hash. The two sides share the memory of a table's scans.
    fn side_scans(
        &self,
        roles: Roles,
        tasks: u32,
        batch_rows: u32,
        config: &PhysicalPlannerConfig,
    ) -> WcolResult<[Vec<NodeProgram>; 2]> {
        let config = PhysicalPlannerConfig {
            max_nodes: config.max_nodes.min(MAX_SIDE_SCANS),
            memory: config.memory.map(|memory| GraphMemory {
                scans: memory.scans / 2,
                ..memory
            }),
            sink: Sink::ROWS,
            partition_columns: Vec::new(),
            ..config.clone()
        };
        let scans = |at: usize| -> WcolResult<Vec<NodeProgram>> {
            let (side, table) = (&self.split.sides[at], &self.tables[at]);
            let planned = lower_rows(&side.plan, table, &config)?;
            let mut programs = node_programs(&planned, table, batch_rows, &config, &[])?;
            for program in &mut programs {
                let sent = side
                    .plan
                    .project()
                    .ok_or("a join side's scan sends its columns")?;
                sent_by_key(program, sent, &side.hashed, tasks, at as u16)?;
            }
            Ok(programs)
        };
        let build = scans(roles.build)?;
        Ok([build, scans(roles.probe)?])
    }

    /// A join task's program: it joins the rows of its sides' `ports`, the build side's then
    /// the probe side's, and runs `stage`, a scan's program, over the joined rows.
    fn program(&self, roles: Roles, ports: [u32; 2], stage: ScanProgram) -> JoinProgram {
        let split = &self.split;
        let sent = |at: usize| split.sides[at].renamed.clone();
        JoinProgram {
            kind: join_kind(self.kind, roles),
            build_ports: ports[0],
            probe_ports: ports[1],
            sides: Sides {
                build: sent(roles.build),
                probe: sent(roles.probe),
            },
            keys: (split.keys.iter())
                .map(|key| KeyPair {
                    build: key.sent[roles.build],
                    probe: key.sent[roles.probe],
                    null_safe: key.null_safe,
                })
                .collect(),
            residual: split.residual.clone(),
            batch_rows: stage.batch_rows,
            catalog: stage.catalog,
            computed: stage.computed,
            filter: stage.filter,
            output: stage.output,
        }
    }
}

/// The least and the greatest of `table`'s `column`, if it is of signed integers whose ends its
/// footers give.
fn integers(table: &Table<'_>, column: u32) -> Option<(i64, i64)> {
    let leaf = table.files.leaves().ok()?.get(column as usize)?;
    let range = table.metadata.leaf(column)?.int_range;
    range.filter(|_| key_kind(leaf) == Some(KeyKind::Integer))
}

/// How many columns each side's table has.
fn catalog_widths(tables: &[Table<'_>; 2]) -> [u32; 2] {
    tables.each_ref().map(|table| table.catalog.len() as u32)
}

/// What a side's scan of `files` sends, `side`: its columns' bytes once decompressed, and
/// eight bytes a row of each it computes.
fn sent_bytes(files: &TableFiles<'_>, side: &WcolLogicalPlan) -> u64 {
    let sent = side.project().unwrap_or(&[]);
    let computed = (side.computed.iter())
        .filter(|column| sent.contains(&column.id))
        .count() as u64;
    let read = files.uncompressed_bytes(|column| sent.contains(&column));
    files
        .rows()
        .saturating_mul(8 * computed)
        .saturating_add(read)
}

/// The statistics of a join's columns, each side's after the other's, `widths` wide.
fn joined_metadata(tables: &[Table<'_>; 2], widths: [u32; 2]) -> ParquetMetadataCatalog {
    let mut out = ParquetMetadataCatalog::default();
    for (table, width) in tables.iter().zip(widths) {
        let from = table.metadata.leaves.iter().take(width as usize).cloned();
        let end = out.leaves.len() + width as usize;
        out.leaves.extend(from);
        out.leaves.resize(end, LeafStats::default());
    }
    out.row_id = row_id_column((widths[0] + widths[1]) as usize);
    out
}

/// Join task `task`'s output stage, in a scan's program for the shape's graph builders to
/// place as they place a scan; [`build_join_graph`] makes it the join's program.
fn producer(
    task: u32,
    batch_rows: u32,
    catalog: &[CatalogColumn],
    joined: &WcolLogicalPlan,
    output: ScanOutput,
) -> NodeProgram {
    let source = ScanSource {
        input: ScanInput::Parquet(RowGroups::default()),
        claim_units: Vec::new(),
    };
    NodeProgram {
        node: NodeId(task),
        program: ScanProgram {
            batch_rows,
            catalog: catalog.to_vec(),
            source,
            computed: joined.computed.clone(),
            filter: joined.filter.clone(),
            output,
        },
        request_count: 0,
        fetched_bytes: 0,
        work: None,
    }
}

/// `scan`, side `side`'s, sending `sent`, its key first, to `tasks` join tasks by the key's
/// hash. Its units are claimed apart from the other side's, which may read the same objects.
fn sent_by_key(
    scan: &mut NodeProgram,
    sent: &[u32],
    keys: &[u32],
    tasks: u32,
    side: u16,
) -> WcolResult<()> {
    let ScanOutput::Rows(rows) = &mut scan.program.output else {
        return Err("a join side's scan sends rows".into());
    };
    *rows = Rows {
        columns: sent.to_vec(),
        keep: Keep::All,
        send: RowSend::Hash {
            keys: keys.to_vec(),
            partitions: tasks,
            tells: None,
        },
    };
    if let Some(work) = &mut scan.work {
        work.group.set = side;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
