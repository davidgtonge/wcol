//! A JOIN's graph: each side's scans send the
//! columns the join reads by their key's hash to the join's tasks, which join each partition
//! and run the rest of the query over the joined rows through a scan's output stage, into the
//! shape a scan's rows would feed. An INNER or FULL JOIN builds its smaller side; a LEFT, SEMI
//! or ANTI JOIN its right side, and probes with the left, whose rows it keeps.

use std::collections::BTreeSet;

use crate::plan::execution_graph::{build_join_graph, ExecutionPlan};
use crate::plan::logical::{Body, WcolLogicalPlan};
use crate::plan::physical_plan::{
    join_shape, join_task_count, row_id_column, ParquetMetadataCatalog, PhysicalPlannerConfig,
    ScanPlan, WcolPhysicalPlan, MAX_SIDE_SCANS,
};
use crate::plan::query_dispatch::{
    computed_catalog_column, leaf_columns, lower_rows, node_programs, row_id_catalog_column,
    shape_graph, sql_error, NodeProgram, Table, COMBINER_BYTES,
};
use crate::plan::result::result_columns;
use crate::plan::scans::scan_output;
use crate::plan::sql_parser::{
    break_ties_at_limit, plan_lowered_join, Column, JoinKind as Kind, JoinOn, OutputItem, Query,
    Reads, SelectItem,
};
use crate::plan::subquery::{SourceTable, Sources, StepColumns};
use crate::plan::table_files::TableFiles;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::program::compute::{ColumnExpr, Computed};
use wcol_exec::program::types::{NodeId, SortTarget, Window};
use wcol_exec::tasks::join::{JoinKind, JoinProgram, KeyPair, Renamed};
use wcol_exec::tasks::scan::program::{
    Keep, RowGroups, RowSend, Rows, ScanInput, ScanOutput, ScanProgram, ScanSource,
};
use wcol_predicate::{CmpOp, Literal, Predicate};

/// A JOIN of two of a job's tables, planned but for where it runs and what takes its rows.
pub(crate) struct PlannedJoin<'s> {
    kind: Kind,
    pub read: [&'s SourceTable; 2],
    tables: [Table<'s>; 2],
    /// The columns the whole query computes, those of its sides' keys too.
    computed: Vec<Computed>,
    split: Split,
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
    let tables = [
        Table::new(sides[0].0 .0, read[0].files())?,
        Table::new(sides[1].0 .0, read[1].files())?,
    ];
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
    let (logical, output, on) = plan_lowered_join(query, written, &columns).map_err(sql_error)?;
    let logical = break_ties_at_limit(logical, &output).map_err(sql_error)?;
    let split = split(
        &logical,
        &on,
        kind,
        catalog_widths(&tables),
        sides.map(|(table, _)| table.0),
    )?;
    for (side, table) in split.sides.iter().zip(&tables) {
        crate::plan::column_types::check_read(&side.plan.columns, &table.files)?;
    }
    Ok(PlannedJoin {
        kind,
        read,
        tables,
        computed: logical.computed,
        split,
        output,
    })
}

/// Which side of a join its tasks hold the rows of, and which they probe those with: 0 the
/// left, 1 the right.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Roles {
    build: usize,
    probe: usize,
}

impl Roles {
    /// The join holds its build side's rows: the smaller side of an INNER or a FULL JOIN, which
    /// treat both alike, else the right, whose rows match or not, while the left's are kept
    /// either way. `sent_bytes` is what each side's scans send.
    fn of(kind: Kind, sent_bytes: [u64; 2]) -> Self {
        let build = match kind {
            Kind::Inner | Kind::Full => usize::from(sent_bytes[1] < sent_bytes[0]),
            Kind::Left | Kind::Semi | Kind::Anti => 1,
        };
        Self {
            build,
            probe: 1 - build,
        }
    }

    /// The build side then the probe side, as a join's program orders them.
    fn each(self) -> [usize; 2] {
        [self.build, self.probe]
    }
}

fn join_kind(kind: Kind) -> JoinKind {
    match kind {
        Kind::Inner => JoinKind::Inner,
        Kind::Left => JoinKind::Left,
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
        let roles = Roles::of(self.kind, bytes);
        let tasks = join_task_count(
            bytes[roles.build],
            rows[roles.probe],
            &config.hash_aggregate,
        );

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
        )?;
        let producers = (0..tasks)
            .map(|task| producer(task, batch_rows, &catalog, joined, stage.clone()))
            .collect();
        let exec = shape_graph(&plan, producers, config, &result)?;

        let side_scans = self.side_scans(roles, tasks, batch_rows, config)?;
        let ports = side_scans.each_ref().map(|scans| scans.len() as u32);
        let join = |stage: ScanProgram| self.program(roles, ports, stage);
        let exec = build_join_graph(exec, side_scans, join, config)?;
        let columns = StepColumns::new(result, output);
        Ok((exec, WcolPhysicalPlan::Scans(plan), columns))
    }

    /// The joined rows' columns: each table's, those of a side the join pads with NULLs
    /// nullable, a row id's place, then each computed column, and each again, as a side that
    /// computes it for its key sends it ([`Joining::sent`]).
    fn joined_catalog(&self) -> WcolResult<Vec<CatalogColumn>> {
        let Self {
            tables, computed, ..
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
        for column in computed {
            let entry = computed_catalog_column(column, &catalog)?;
            catalog.push(entry);
        }
        catalog.extend_from_within(catalog.len() - computed.len()..);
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
            scans_memory: config.scans_memory.map(|memory| memory / 2),
            parquet: None,
            partition_columns: Vec::new(),
            ..config.clone()
        };
        let scans = |at: usize| -> WcolResult<Vec<NodeProgram>> {
            let (side, table) = (&self.split.sides[at], &self.tables[at]);
            let planned = lower_rows(&side.plan, table, config.max_nodes, &config)?;
            let mut programs = node_programs(&planned, table, batch_rows, &config)?;
            for program in &mut programs {
                let sent = side
                    .plan
                    .project()
                    .ok_or("a join side's scan sends its columns")?;
                let start = self.read[at].places().start;
                sent_by_key(program, sent, &side.hashed, tasks, start, at)?;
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
        JoinProgram {
            kind: join_kind(self.kind),
            build_ports: ports[0],
            probe_ports: ports[1],
            sides: roles.each().map(|at| split.sides[at].renamed.clone()),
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

/// How many columns each side's table has.
fn catalog_widths(tables: &[Table<'_>; 2]) -> [u32; 2] {
    tables.each_ref().map(|table| table.catalog.len() as u32)
}

/// A JOIN's plan split where it runs.
struct Split {
    sides: [Side; 2],
    keys: Vec<Key>,
    /// What a pair of equal keys must pass to match, of a join that keeps unmatched rows: its
    /// ON's predicates of both sides, or of the left side's alone but in a SEMI JOIN.
    residual: Vec<Predicate>,
    /// What the join's tasks run over the joined rows: the rest of the query.
    joined: WcolLogicalPlan,
}

/// A side of a join: its scan, and what the join makes of the columns it sends.
struct Side {
    /// In the side's own numbering: the predicates of its columns alone, its key's computed
    /// columns, and the columns it sends, its key first.
    plan: WcolLogicalPlan,
    /// Its key parts, the columns its scan hashes, in its own numbering.
    hashed: Vec<u32>,
    /// The columns it sends, in the joined rows' numbering.
    renamed: Vec<Renamed>,
}

/// A part of a join's key: its column of each side, in the joined rows' numbering, and whether
/// two NULLs are equal.
struct Key {
    columns: [u32; 2],
    /// The columns the joined rows hold it as ([`Joining::sent`]).
    sent: [u32; 2],
    null_safe: bool,
}

/// Which side's columns a column of a join's plan is made of: none (a constant), one, or both.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Of {
    Neither,
    Side(usize),
    Both,
}

impl Of {
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::Neither, of) | (of, Self::Neither) => of,
            (Self::Side(a), Self::Side(b)) if a == b => Self::Side(a),
            _ => Self::Both,
        }
    }
}

/// The columns of a join's plan, its two tables' `widths` wide, left then right, then those it
/// computes, in the order they are made.
struct Joining<'a> {
    widths: [u32; 2],
    computed: &'a [Computed],
}

impl Joining<'_> {
    /// The tables' columns are numbered below it.
    fn base(&self) -> u32 {
        self.widths[0] + self.widths[1]
    }

    /// The column the joined rows hold key column `id` as: a table's as it is, and one its side
    /// computes as another than theirs, which they compute where they read it. In a row of no
    /// match on that side the key sent is NULL, where an expression of NULLs may not be.
    fn sent(&self, id: u32) -> u32 {
        match id < self.base() {
            true => id,
            false => id + self.computed.len() as u32,
        }
    }

    fn computed(&self, id: u32) -> Option<&Computed> {
        self.computed.iter().find(|column| column.id == id)
    }

    fn of(&self, id: u32) -> Of {
        match self.computed(id) {
            Some(column) => (column.expr.inputs().map(|id| self.of(id))).fold(Of::Neither, Of::and),
            None => Of::Side(usize::from(id >= self.widths[0])),
        }
    }

    /// `columns` and all they are computed from.
    fn needs(&self, columns: impl IntoIterator<Item = u32>) -> BTreeSet<u32> {
        let mut needs: BTreeSet<u32> = columns.into_iter().collect();
        for column in self.computed.iter().rev() {
            if needs.contains(&column.id) {
                needs.extend(column.expr.inputs());
            }
        }
        needs
    }

    /// The two columns, left then right, that `predicate` finds equal, one of each side.
    fn pair(&self, predicate: &Predicate) -> Option<[u32; 2]> {
        let Predicate::Compare {
            column,
            op: CmpOp::Eq,
            value: Literal::Int(1),
        } = *predicate
        else {
            return None;
        };
        let ColumnExpr::Compare {
            op: CmpOp::Eq,
            left,
            right,
        } = self.computed(column)?.expr
        else {
            return None;
        };
        match (self.of(left), self.of(right)) {
            (Of::Side(0), Of::Side(1)) => Some([left, right]),
            (Of::Side(1), Of::Side(0)) => Some([right, left]),
            _ => None,
        }
    }

    /// The side whose table's column alone `predicate` tests.
    fn tests(&self, predicate: &Predicate) -> Option<usize> {
        let column = predicate.column();
        let alone = column < self.base() && predicate.columns().all(|other| other == column);
        match self.of(column) {
            Of::Side(side) if alone => Some(side),
            _ => None,
        }
    }
}

/// `logical`, a query of the columns of two sides, tables `tables` `widths` wide, left then
/// right, joined by `kind` on `on`, split: its key ([`keys`]); each predicate where it runs
/// ([`place`]); what the joined rows need of each side; and each side's scan ([`side`]).
fn split(
    logical: &WcolLogicalPlan,
    on: &JoinOn,
    kind: Kind,
    widths: [u32; 2],
    tables: [&str; 2],
) -> WcolResult<Split> {
    let joining = Joining {
        widths,
        computed: &logical.computed,
    };
    let keys = keys(&joining, logical, on, kind);
    if keys.is_empty() {
        return Err(refused(
            "a JOIN but on an equality of a column of each side, or a CROSS JOIN but with one, or \
             with a query of one row",
        ));
    }
    let Placed {
        sides: [left, right],
        residual,
        filter,
    } = place(&joining, logical, on, kind);

    let reads = filter.iter().flat_map(Predicate::columns);
    let after = joining.needs(reads.chain(body_reads(logical)));
    if matches!(kind, Kind::Semi | Kind::Anti) {
        let left_alone = |id: &u32| matches!(joining.of(*id), Of::Side(0) | Of::Neither);
        if !after.iter().all(left_alone) {
            return Err(refused(
                "a column of a SEMI or ANTI JOIN's right side after the join",
            ));
        }
    }
    let matching = residual.iter().flat_map(Predicate::columns);
    let used = joining.needs(after.into_iter().chain(matching));
    let computed = |column: &&Computed| used.contains(&column.id);
    let columns: Vec<u32> = (used.iter().copied())
        .filter(|&id| id < joining.base())
        .collect();
    let side = |at: usize, filter| {
        let own = |id: &u32| joining.of(*id) == Of::Side(at);
        let key = keys.iter().map(|key| key.columns[at]).collect();
        let after = columns.iter().copied().filter(own).collect();
        side(&joining, at, tables[at], key, after, filter)
    };
    Ok(Split {
        sides: [side(0, left)?, side(1, right)?],
        residual,
        joined: WcolLogicalPlan {
            table: String::new(),
            computed: logical.computed.iter().filter(computed).cloned().collect(),
            columns: columns.clone(),
            filter,
            ..logical.clone()
        },
        keys,
    })
}

/// The key of `logical`'s join: each equality of a column of each side in its ON, or in the WHERE
/// of an INNER JOIN, whose ON keeps rows as its WHERE does.
fn keys(joining: &Joining<'_>, logical: &WcolLogicalPlan, on: &JoinOn, kind: Kind) -> Vec<Key> {
    let wheres = match kind {
        Kind::Inner => &logical.filter[..],
        Kind::Left | Kind::Full | Kind::Semi | Kind::Anti => &[],
    };
    let named = on.keys.iter().map(|key| {
        let [a, b] = key.columns;
        let columns = match joining.of(a) {
            Of::Side(0) => [a, b],
            _ => [b, a],
        };
        (columns, key.null_safe)
    });
    let pairs = (on.predicates.iter().chain(wheres)).filter_map(|p| joining.pair(p));
    named
        .chain(pairs.map(|columns| (columns, false)))
        .map(|(columns, null_safe)| Key {
            columns,
            sent: columns.map(|id| joining.sent(id)),
            null_safe,
        })
        .collect()
}

/// Where each predicate of a join runs.
#[derive(Default)]
struct Placed {
    /// Each side's scan's, in the joined rows' numbering.
    sides: [Vec<Predicate>; 2],
    /// What a pair must pass to match.
    residual: Vec<Predicate>,
    /// What a joined row must pass.
    filter: Vec<Predicate>,
}

/// Each predicate of `logical`'s join but its key, where it keeps the same rows: on one side's
/// column alone in that side's scan, where a row it drops there leaves nothing the join keeps.
fn place(joining: &Joining<'_>, logical: &WcolLogicalPlan, on: &JoinOn, kind: Kind) -> Placed {
    let mut placed = Placed::default();
    let wheres = logical.filter.iter().map(|p| (kind == Kind::Inner, p));
    for (in_on, predicate) in on.predicates.iter().map(|p| (true, p)).chain(wheres) {
        if in_on && joining.pair(predicate).is_some() {
            continue;
        }
        let to = match (kind, in_on, joining.tests(predicate)) {
            (Kind::Inner, _, Some(side)) => &mut placed.sides[side],
            (Kind::Inner, ..) => &mut placed.filter,
            // A row of either side that fails keeps its place, paired with none.
            (Kind::Full, true, _) => &mut placed.residual,
            (Kind::Full, false, _) => &mut placed.filter,
            // The right side's ON predicates choose which of its rows pair; a left row they
            // all fail keeps no pair, as a SEMI JOIN's left ON predicate would.
            (_, true, Some(1)) => &mut placed.sides[1],
            (Kind::Semi, true, Some(0)) => &mut placed.sides[0],
            (_, true, _) => &mut placed.residual,
            (_, false, Some(0)) => &mut placed.sides[0],
            (_, false, _) => &mut placed.filter,
        };
        to.push(predicate.clone());
    }
    placed
}

/// Side `at` of a join, table `table`: it sends its key's columns `key` and those of its table
/// `after`, which the joined rows read, of the rows that pass `filter`, all in the joined rows'
/// numbering.
fn side(
    joining: &Joining<'_>,
    at: usize,
    table: &str,
    key: Vec<u32>,
    after: Vec<u32>,
    filter: Vec<Predicate>,
) -> WcolResult<Side> {
    let own = joining.needs(key.iter().copied());
    let computed: Vec<&Computed> = (joining.computed.iter())
        .filter(|column| own.contains(&column.id))
        .collect();
    // The side's table's columns, a row id's place, then those it computes, its inputs' first.
    let (width, offset) = (joining.widths[at], [0, joining.widths[0]][at]);
    let local = |id: u32| match computed.iter().position(|column| column.id == id) {
        Some(at) => width + 1 + at as u32,
        None => id - offset,
    };
    let mut renamed: Vec<Renamed> = Vec::new();
    let keys = key.iter().map(|&id| (id, joining.sent(id)));
    for (id, to) in keys.chain(after.iter().map(|&id| (id, id))) {
        let from = local(id);
        if renamed.iter().all(|sent| sent.from != from) {
            renamed.push(Renamed { from, to });
        }
    }
    let filter: Vec<Predicate> = (filter.into_iter())
        .map(|mut predicate| {
            predicate.set_column(local(predicate.column()));
            predicate
        })
        .collect();
    let read: BTreeSet<u32> = (renamed.iter().map(|sent| sent.from))
        .chain(filter.iter().map(Predicate::column))
        .chain(own.iter().map(|&id| local(id)))
        .filter(|&id| id < width)
        .collect();
    let computed = (computed.iter())
        .map(|column| {
            let expr = (column.expr.renumbered(local))
                .ok_or_else(|| refused("a JOIN key of a CASE of several columns"))?;
            let id = local(column.id);
            Ok(Computed { id, expr })
        })
        .collect::<WcolResult<_>>()?;
    Ok(Side {
        hashed: key.iter().map(|&id| local(id)).collect(),
        plan: WcolLogicalPlan {
            table: table.to_string(),
            columns: read.into_iter().collect(),
            computed,
            filter,
            body: Body::Rows {
                project: Some(renamed.iter().map(|sent| sent.from).collect()),
                windows: Vec::new(),
            },
            sort: Vec::new(),
            limit: None,
        },
        renamed,
    })
}

/// The columns `logical` reads after its filter: its projection (its columns without one) and
/// windows', or its keys and aggregates'; and those it sorts by.
fn body_reads(logical: &WcolLogicalPlan) -> Vec<u32> {
    let mut reads = Vec::new();
    match &logical.body {
        Body::Rows { project, windows } => {
            reads.extend(project.as_deref().unwrap_or(&logical.columns));
            reads.extend(windows.iter().flat_map(Window::inputs));
        }
        Body::Aggregate(aggregate) => {
            reads.extend(&aggregate.group_by);
            reads.extend(aggregate.aggregates.iter().filter_map(|agg| agg.column));
        }
    }
    reads.extend(logical.sort.iter().filter_map(|key| match key.target {
        SortTarget::Column(column) => Some(column),
        SortTarget::Aggregate(_) => None,
    }));
    reads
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
    fn append<T: Clone>(to: &mut Vec<T>, from: &[T], width: u32, unknown: T) {
        let start = to.len();
        to.extend(from.iter().take(width as usize).cloned());
        to.resize(start + width as usize, unknown);
    }
    let mut out = ParquetMetadataCatalog::default();
    for (table, width) in tables.iter().zip(widths) {
        let from = &table.metadata;
        append(&mut out.leaf_physical, &from.leaf_physical, width, -1);
        append(
            &mut out.leaf_distinct_upper,
            &from.leaf_distinct_upper,
            width,
            None,
        );
        append(
            &mut out.leaf_dictionary_bytes,
            &from.leaf_dictionary_bytes,
            width,
            None,
        );
        append(&mut out.leaf_min_i64, &from.leaf_min_i64, width, None);
        append(&mut out.leaf_max_i64, &from.leaf_max_i64, width, None);
        append(&mut out.leaf_min_bytes, &from.leaf_min_bytes, width, None);
        append(&mut out.leaf_max_bytes, &from.leaf_max_bytes, width, None);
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
/// hash, reading its objects where they stand among the job's, from `start`. Its units are
/// claimed apart from the other side's, which may read the same objects.
fn sent_by_key(
    scan: &mut NodeProgram,
    sent: &[u32],
    keys: &[u32],
    tasks: u32,
    start: usize,
    side: usize,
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
        },
    };
    scan.program.source.shift(start)?;
    if let Some(work) = &mut scan.work {
        work.group = ((side as u32) << 16) | (work.group + start as u32);
    }
    Ok(())
}

fn refused(why: &'static str) -> WcolError {
    WcolError::new(ErrorClass::Refused, why)
}

#[cfg(test)]
mod tests;
