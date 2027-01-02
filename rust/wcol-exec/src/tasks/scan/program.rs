//! The scan task program (`docs/scan-task.md`): what one scan reads, the rows it
//! keeps, and where they go. The planner builds one for each scan of its physical plan.

pub(crate) mod absent;
#[cfg(feature = "csv")]
pub mod csv;
#[cfg(feature = "native")]
pub mod held;
pub mod ingest;
pub mod scanner;
pub mod told;
#[cfg(feature = "vortex")]
pub mod vortex;
mod wire;

#[cfg(any(feature = "csv", feature = "native", feature = "vortex"))]
use wire::read_source;
pub(crate) use wire::{decode_output, encode_output};
pub use wire::{decode_scan_program, encode_scan_program};

use std::mem::size_of_val;

use crate::program::compute::{Branch, ColumnExpr, Computed, TextMap, Value};
use crate::program::native::NativeHost;
use crate::program::types::{AggExpr, AggKind, ClaimUnit, SortKey, Window, CLAIM_SOURCE};
use crate::tasks::finalise::coordinator::{ExportColumn, ExportFormat};
use crate::tasks::scan::program::ingest::IngestGroup;
use crate::tasks::scan::program::scanner::{
    chunk_columns, groups_footer, scan_budgets, Dictionaries, ScanFooter, ScannerSettings,
    Unscannable,
};
use crate::tasks::scan::program::told::Told;
use wcol_aggregate::combine::Route;
use wcol_data::catalog::{CatalogColumn, PhysicalType};
use wcol_parquet::{Budgets, FusionPlan};
use wcol_predicate::{Bits, Literal, Predicate};

/// What one scan reads, and the units of work it may claim.
#[derive(Clone, Debug, PartialEq)]
pub struct ScanSource {
    pub input: ScanInput,
    /// Empty: scan all of `input`. Otherwise the units it may claim, which hold all of it.
    pub claim_units: Vec<ClaimUnit>,
}

impl ScanSource {
    /// Read the objects of its table where they stand among a job's, the first at `start`.
    pub fn shift(&mut self, start: usize) -> Result<(), &'static str> {
        match &mut self.input {
            ScanInput::Parquet(parquet) => (parquet.groups.iter_mut())
                .try_for_each(|group| shift_source(&mut group.source, start)),
            #[cfg(feature = "csv")]
            ScanInput::Csv(csv) => shift_source(&mut csv.source, start),
            #[cfg(feature = "native")]
            ScanInput::Held(held) => shift_source(&mut held.source, start),
            #[cfg(feature = "vortex")]
            ScanInput::Vortex(vortex) => shift_source(&mut vortex.source, start),
        }
    }
}

fn shift_source(source: &mut u16, start: usize) -> Result<(), &'static str> {
    *source = u16::try_from(usize::from(*source).saturating_add(start))
        .ok()
        .filter(|&source| source != CLAIM_SOURCE)
        .ok_or("more than 65535 source objects")?;
    Ok(())
}

/// What a scan reads, by the format of its objects.
#[derive(Clone, Debug, PartialEq)]
pub enum ScanInput {
    Parquet(RowGroups),
    #[cfg(feature = "csv")]
    Csv(csv::CsvInput),
    #[cfg(feature = "native")]
    Held(held::HeldInput),
    #[cfg(feature = "vortex")]
    Vortex(vortex::VortexInput),
}

/// Row groups' chunks, of one Parquet file or several, and the settings the scanner was sized with.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RowGroups {
    pub groups: Vec<IngestGroup>,
    pub scan: ScannerSettings,
}

impl ScanInput {
    /// The job source (object) of the first of what it reads, if it reads anything.
    pub fn source(&self) -> Option<u16> {
        match self {
            Self::Parquet(parquet) => parquet.groups.first().map(|group| group.source),
            #[cfg(feature = "csv")]
            Self::Csv(csv) => Some(csv.source),
            #[cfg(feature = "native")]
            Self::Held(held) => Some(held.source),
            #[cfg(feature = "vortex")]
            Self::Vortex(vortex) => Some(vortex.source),
        }
    }

    /// The columns it reads, ascending.
    pub fn columns(&self) -> Vec<u32> {
        match self {
            Self::Parquet(parquet) => chunk_columns(&parquet.groups),
            #[cfg(feature = "csv")]
            Self::Csv(csv) => csv.columns.clone(),
            #[cfg(feature = "native")]
            Self::Held(held) => held.columns.clone(),
            #[cfg(feature = "vortex")]
            Self::Vortex(vortex) => vortex.columns(),
        }
    }

    /// The columns whose predicates a scanner may run as it decodes: Parquet's and Vortex's.
    pub fn scanned_columns(&self) -> Vec<u32> {
        match self {
            #[cfg(feature = "vortex")]
            Self::Vortex(vortex) => vortex.columns(),
            _ => chunk_columns(self.row_groups()),
        }
    }

    /// Which of `specs`, predicates on its scanned columns by their places, whose types are
    /// `physical`, its scanner runs.
    pub fn plan_fusion(&self, specs: &[Predicate], physical: &[PhysicalType]) -> FusionPlan {
        match self {
            #[cfg(feature = "vortex")]
            Self::Vortex(_) => vortex::plan_fusion(specs, physical),
            _ => wcol_parquet::plan_fusion(specs, physical),
        }
    }

    /// Whether neighbouring units lie partly in the same bytes, as a Vortex file's splits do: a scan
    /// that reads both reads those once.
    pub fn units_share_bytes(&self) -> bool {
        match self {
            #[cfg(feature = "vortex")]
            Self::Vortex(_) => true,
            _ => false,
        }
    }

    /// Its Parquet row groups: none of any other format.
    pub fn row_groups(&self) -> &[IngestGroup] {
        self.parquet().map_or(&[], |parquet| &parquet.groups)
    }

    pub fn parquet(&self) -> Option<&RowGroups> {
        match self {
            Self::Parquet(parquet) => Some(parquet),
            #[cfg(feature = "csv")]
            Self::Csv(_) => None,
            #[cfg(feature = "native")]
            Self::Held(_) => None,
            #[cfg(feature = "vortex")]
            Self::Vortex(_) => None,
        }
    }

    pub fn parquet_mut(&mut self) -> Option<&mut RowGroups> {
        match self {
            Self::Parquet(parquet) => Some(parquet),
            #[cfg(feature = "csv")]
            Self::Csv(_) => None,
            #[cfg(feature = "native")]
            Self::Held(_) => None,
            #[cfg(feature = "vortex")]
            Self::Vortex(_) => None,
        }
    }

    /// The most a batch it lends holds in one text column, and in its dictionaries, and the
    /// text a rows output first has room for.
    pub fn budgets(&self) -> Budgets {
        match self {
            Self::Parquet(parquet) => scan_budgets(&parquet.scan),
            #[cfg(feature = "csv")]
            Self::Csv(_) => csv::BUDGETS,
            #[cfg(feature = "native")]
            Self::Held(held) => held.budgets(),
            #[cfg(feature = "vortex")]
            Self::Vortex(_) => vortex::BUDGETS,
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Parquet(RowGroups { groups, .. }) => groups_bytes(groups),
            #[cfg(feature = "csv")]
            Self::Csv(csv) => vec_bytes(&csv.columns) + vec_bytes(&csv.splits),
            #[cfg(feature = "native")]
            Self::Held(held) => vec_bytes(&held.columns) + vec_bytes(&held.parts),
            #[cfg(feature = "vortex")]
            Self::Vortex(vortex) => vortex.heap_bytes(),
        }
    }
}

/// The bytes `groups` take in a decoded program.
pub fn groups_bytes(groups: &[IngestGroup]) -> usize {
    let group = |g: &IngestGroup| {
        let constants = g.constants.iter().filter_map(|(_, value)| value.as_deref());
        vec_bytes(&g.chunks)
            + vec_bytes(&g.deleted)
            + vec_bytes(&g.constants)
            + constants.map(<[u8]>::len).sum::<usize>()
    };
    vec_bytes(groups) + groups.iter().map(group).sum::<usize>()
}

/// The columns a scan that reads `read`, ascending, and computes `computed` lends: those it
/// reads, then those it computes, in order.
pub fn lent_columns(mut read: Vec<u32>, computed: &[Computed]) -> Vec<u32> {
    read.extend(computed.iter().map(|column| column.id));
    read
}

/// The column of `computed` that holds row ids, if one does.
pub fn row_id_of(computed: &[Computed]) -> Option<u32> {
    computed
        .iter()
        .find(|column| column.expr == ColumnExpr::RowId)
        .map(|column| column.id)
}

/// One scan of the host: its source, the rows it keeps, and what it makes of them.
#[derive(Clone, Debug, PartialEq)]
pub struct ScanProgram {
    pub batch_rows: u32,
    pub catalog: Vec<CatalogColumn>,
    pub source: ScanSource,
    /// Columns computed from those read ([`ColumnExpr`]), each from columns before it.
    pub computed: Vec<Computed>,
    /// Rows pass every predicate. Empty: every row passes.
    pub filter: Vec<Predicate>,
    pub output: ScanOutput,
}

impl ScanProgram {
    /// The footer of the chunks a scan of Parquet reads: of none, for any other format.
    pub fn footer(&self) -> Result<ScanFooter, Unscannable> {
        groups_footer(self.source.input.row_groups(), self.row_id(), &self.catalog)
    }

    pub fn row_id(&self) -> Option<u32> {
        row_id_of(&self.computed)
    }

    /// The heap the decoded program holds: a session holds it beside what its task allocates
    /// while the task opens, so the scan's floor counts it ([`super::task::task_bytes`]).
    /// Counted from lengths, as the decoder allocates its lists and strings exactly
    /// ([`crate::program::codec::exact`]): the same for the planner's program and its clone.
    /// Not its [`Self::sets`] nor the tables it looks rows up in, which clones share.
    pub fn heap_bytes(&self) -> usize {
        let names = self.catalog.iter().map(|c| c.name.len());
        let units = self
            .source
            .claim_units
            .iter()
            .map(|u| vec_bytes(&u.members));
        vec_bytes(&self.catalog)
            + names.sum::<usize>()
            + self.source.input.heap_bytes()
            + vec_bytes(&self.source.claim_units)
            + units.sum::<usize>()
            + computed_bytes(&self.computed)
            + predicates_bytes(&self.filter)
            + output_bytes(&self.output)
    }

    /// The sets of integers its filter tests for, which every clone of the program shares: a host
    /// counts each once for all the scans it runs.
    pub fn sets(&self) -> Vec<&Bits> {
        sets(&self.filter)
    }

    /// What it tells other scans of the rows it sends.
    pub fn tells(&self) -> Option<&Told> {
        match &self.output {
            ScanOutput::Rows(Rows {
                send: RowSend::Hash { tells, .. },
                ..
            }) => tells.as_ref(),
            _ => None,
        }
    }
}

pub(in crate::tasks) fn sets(predicates: &[Predicate]) -> Vec<&Bits> {
    fn of(predicate: &Predicate) -> Vec<&Bits> {
        match predicate {
            Predicate::In { values, .. } => match &values[..] {
                [Literal::Ints(bits)] => vec![bits],
                _ => Vec::new(),
            },
            Predicate::Or(branches) => branches.iter().flat_map(|branch| sets(branch)).collect(),
            _ => Vec::new(),
        }
    }
    predicates.iter().flat_map(of).collect()
}

pub(in crate::tasks) fn vec_bytes<T>(values: &[T]) -> usize {
    size_of_val(values)
}

fn literal_bytes(literal: &Literal) -> usize {
    match literal {
        Literal::Text(text) => text.len(),
        Literal::Int(_) | Literal::Float(_) | Literal::Ints(_) => 0,
    }
}

fn literals_bytes(literals: &[Literal]) -> usize {
    vec_bytes(literals) + literals.iter().map(literal_bytes).sum::<usize>()
}

/// The heap a list of `predicates` holds, decoded or cloned.
pub(in crate::tasks) fn predicates_bytes(predicates: &[Predicate]) -> usize {
    vec_bytes(predicates) + predicates.iter().map(predicate_bytes).sum::<usize>()
}

fn predicate_bytes(predicate: &Predicate) -> usize {
    match predicate {
        Predicate::Compare { value, .. } => literal_bytes(value),
        Predicate::In { values, .. } => literals_bytes(values),
        Predicate::Like { pattern, .. } | Predicate::Regex { pattern, .. } => pattern.len(),
        Predicate::IsNull { .. } => 0,
        Predicate::Or(branches) => {
            let branch = |branch: &Vec<Predicate>| predicates_bytes(branch);
            vec_bytes(branches) + branches.iter().map(branch).sum::<usize>()
        }
    }
}

/// The heap a list of `computed` columns holds, decoded or cloned.
pub(in crate::tasks) fn computed_bytes(computed: &[Computed]) -> usize {
    let exprs = computed.iter().map(|column| expr_bytes(&column.expr));
    vec_bytes(computed) + exprs.sum::<usize>()
}

fn expr_bytes(expr: &ColumnExpr) -> usize {
    match expr {
        ColumnExpr::MapText { map, .. } => match map {
            TextMap::RegexpReplace {
                pattern: a,
                replacement: b,
                ..
            }
            | TextMap::Replace { from: a, to: b }
            | TextMap::Affix {
                before: a,
                after: b,
            } => a.len() + b.len(),
            TextMap::Trim { of, .. } => of.len(),
            TextMap::SplitPart { separator, .. } => separator.len(),
            TextMap::Lower | TextMap::Upper | TextMap::Md5 | TextMap::Substring { .. } => 0,
        },
        ColumnExpr::Case { branches, .. } => {
            let branch = |branch: &Branch| {
                vec_bytes(&branch.when) + branch.when.iter().map(predicate_bytes).sum::<usize>()
            };
            vec_bytes(branches) + branches.iter().map(branch).sum::<usize>()
        }
        ColumnExpr::Constant(Value::Text(text)) => text.len(),
        ColumnExpr::Concat { parts } => vec_bytes(parts),
        ColumnExpr::Strftime { format, .. } => format.len(),
        ColumnExpr::RowId
        | ColumnExpr::Constant(Value::Int(_) | Value::Float(_))
        | ColumnExpr::Arith { .. }
        | ColumnExpr::Cast { .. }
        | ColumnExpr::Math { .. }
        | ColumnExpr::Round { .. }
        | ColumnExpr::Compare { .. }
        | ColumnExpr::Like { .. }
        | ColumnExpr::Day { .. }
        | ColumnExpr::MinuteOfHour { .. }
        | ColumnExpr::DatePart { .. }
        | ColumnExpr::DateTrunc { .. }
        | ColumnExpr::DateSub { .. }
        | ColumnExpr::AddDays { .. }
        | ColumnExpr::Printed { .. }
        | ColumnExpr::AddInterval { .. }
        | ColumnExpr::ByteLength { .. }
        | ColumnExpr::CharLength { .. }
        | ColumnExpr::Fingerprint { .. }
        | ColumnExpr::FingerprintHigh { .. }
        | ColumnExpr::Place { .. }
        | ColumnExpr::Found { .. } => 0,
    }
}

pub(in crate::tasks) fn output_bytes(output: &ScanOutput) -> usize {
    match output {
        ScanOutput::Combine(combines) => {
            let each = combines
                .iter()
                .map(|c| vec_bytes(&c.group_by) + vec_bytes(&c.aggregates));
            vec_bytes(combines) + each.sum::<usize>()
        }
        ScanOutput::Rows(rows) => {
            let keys = match &rows.keep {
                Keep::Top(top) => vec_bytes(&top.keys),
                Keep::First(window) => vec_bytes(&window.partition) + vec_bytes(&window.order),
                Keep::All | Keep::Any(_) | Keep::Bits(_) => 0,
            };
            let send = match &rows.send {
                RowSend::Coordinator => 0,
                #[cfg(feature = "kmeans")]
                RowSend::Resident(_) => 0,
                RowSend::Ranges { keys, splits } => {
                    vec_bytes(keys)
                        + vec_bytes(splits)
                        + splits
                            .iter()
                            .map(Vec::as_slice)
                            .map(literals_bytes)
                            .sum::<usize>()
                }
                RowSend::Hash { keys, .. } => vec_bytes(keys),
                RowSend::Parquet {
                    columns,
                    partition_columns,
                    ..
                } => {
                    let names = columns.iter().map(|column| column.name.len());
                    vec_bytes(columns) + names.sum::<usize>() + vec_bytes(partition_columns)
                }
            };
            vec_bytes(&rows.columns) + keys + send
        }
    }
}

/// What a scan makes of the rows that pass its filter.
#[derive(Clone, Debug, PartialEq)]
pub enum ScanOutput {
    /// One or more computations on the same decoded, filtered batch. Each writes partial frames
    /// on `partitions` ports; computation `i` uses ports `[i * partitions, (i + 1) * partitions)`.
    Combine(Vec<Combine>),
    /// The rows themselves.
    Rows(Rows),
}

impl ScanOutput {
    /// The scan's combine computations, if it combines.
    pub fn combines(&self) -> &[Combine] {
        match self {
            Self::Combine(combines) => combines,
            Self::Rows(_) => &[],
        }
    }

    /// How the scan holds its batches' dictionaries, which a planner sizes it for: rows
    /// outputs keep rows past the scanner's step, but a top-k copies the rows it keeps out of
    /// their dictionaries, and combines are done with each batch.
    pub fn dictionaries(&self) -> Dictionaries {
        match self {
            Self::Rows(rows) if rows.top_k().is_none() => Dictionaries::Copied,
            Self::Rows(_) | Self::Combine(_) => Dictionaries::Lent,
        }
    }
}

/// Computations a scan combines from one aggregate: each at the minimum cardinality it needs.
/// Decode and filter do not depend on this split; the scanner does not know why the planner
/// separated the aggregates.
///
/// Mixed grouped `COUNT(DISTINCT)` and ordinary aggregates become two computations:
/// group-keyed ordinary states, and pair-keyed distinct values. `COUNT(DISTINCT)`s of several
/// columns become one pair-keyed computation per column, after the ordinary states if any,
/// grouped or not. They converge through existing reduction after each distinct producer folds
/// its pairs into group counts.
pub fn scan_computations(
    group_by: &[u32],
    aggregates: &[AggExpr],
) -> Vec<(Vec<u32>, Vec<AggExpr>)> {
    let columns = distinct_columns(aggregates);
    let ordinary: Vec<_> = aggregates
        .iter()
        .filter(|agg| agg.distinct().is_none())
        .cloned()
        .collect();
    let mixed = !group_by.is_empty()
        && !columns.is_empty()
        && !ordinary.is_empty()
        && ordinary
            .iter()
            .all(|agg| agg.kind() != Some(AggKind::ApproxDistinct));
    if columns.len() < 2 && !mixed {
        return vec![(group_by.to_vec(), aggregates.to_vec())];
    }
    let distinct = columns.into_iter().map(|column| {
        let counts = aggregates
            .iter()
            .filter(|agg| agg.distinct() == Some(column));
        (group_by.to_vec(), counts.cloned().collect())
    });
    let ordinary = (!ordinary.is_empty()).then(|| (group_by.to_vec(), ordinary));
    ordinary.into_iter().chain(distinct).collect()
}

/// The columns `aggregates`' `COUNT(DISTINCT)`s count, each once, in order of first use.
pub fn distinct_columns(aggregates: &[AggExpr]) -> Vec<u32> {
    let mut columns = Vec::new();
    for column in aggregates.iter().filter_map(|agg| agg.distinct()) {
        if !columns.contains(&column) {
            columns.push(column);
        }
    }
    columns
}

#[derive(Clone, Debug, PartialEq)]
pub struct Combine {
    pub group_by: Vec<u32>,
    pub aggregates: Vec<AggExpr>,
    /// The reducers its groups go to, one port each; 1 when scans feed the finaliser directly.
    pub partitions: u32,
    /// What picks a COUNT(DISTINCT) pair's reducer: its group alone, so each reducer holds whole
    /// groups, or the whole (group, value) pair, so one large group's values spread. The planner
    /// sets it from the hash exchange's keys. Without pairs, both pick the same reducer.
    pub route: Route,
    /// The bytes its combiner may hold.
    pub table_bytes: u64,
    /// Only the `n` smallest groups by key are wanted (an ORDER BY of the group keys, or a LIMIT
    /// with no ORDER BY, under a LIMIT of `n`): the scan keeps only rows whose first key part is
    /// at most the `n`-th least value of it that it has kept ([`crate::tasks::output::combine::Least`]).
    pub smallest: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Rows {
    /// The columns copied out of a lent batch, in order: the one copy of a row.
    pub columns: Vec<u32>,
    pub keep: Keep,
    pub send: RowSend,
}

impl Rows {
    pub fn top_k(&self) -> Option<&TopK> {
        match &self.keep {
            Keep::Top(top) => Some(top),
            Keep::All | Keep::Any(_) | Keep::First(_) | Keep::Bits(_) => None,
        }
    }
}

/// Which of the rows that pass its filter a rows output sends.
#[derive(Clone, Debug, PartialEq)]
pub enum Keep {
    All,
    /// The first this many it comes to, whichever they are: its scan then ends, reading no more.
    Any(u64),
    Top(TopK),
    /// Those within the limit of this rank ([`Window::at_most`]) among the rows of their batch:
    /// all that the task which ranks every row keeps, and some that it drops.
    First(Window),
    /// The integers of its one column, each once, as the bits that [`BitsOf`] says.
    Bits(BitsOf),
}

/// Integers that a task gives as bits, a row for each [`INTEGERS_A_ROW`] of them that has any, and
/// a NULL if one of its rows is. Each is one of the `span` from `least` on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BitsOf {
    pub least: i64,
    pub span: u64,
    /// The most of them that are of use: its scan ends past as many.
    pub most: u64,
    pub host: NativeHost,
}

/// A row's low 32 bits are those of as many integers, and the rest how many such are before them.
pub const INTEGERS_A_ROW: u64 = 32;

/// The first `n` rows in `keys`' order.
#[derive(Clone, Debug, PartialEq)]
pub struct TopK {
    pub keys: Vec<SortKey>,
    pub n: u64,
}

/// Where a scan's rows go.
#[derive(Clone, Debug, PartialEq)]
pub enum RowSend {
    /// Row frames on port 0, to the coordinator's row tail.
    Coordinator,
    /// Row frames to range workers, one port each: a row goes to the first range whose split
    /// it sorts before, else to the last. `splits` holds one fewer than the ranges.
    Ranges {
        keys: Vec<SortKey>,
        splits: Vec<Vec<Literal>>,
    },
    /// Row frames to `partitions` tasks, one port each: a row goes to the partition its key of
    /// columns `keys` hashes to, as the aggregate's exchange sends that key's group.
    Hash {
        keys: Vec<u32>,
        partitions: u32,
        /// What a native host has the scan tell others of its rows, in no program it encodes.
        tells: Option<Told>,
    },
    /// Parquet written here, on port 0, its file's `columns` the output's, in order. Non-empty
    /// `partition_columns` writes a file per value.
    Parquet {
        format: ExportFormat,
        columns: Vec<ExportColumn>,
        partition_columns: Vec<u32>,
    },
    /// Kept here for a k-means model, sending nothing: the host then runs its rounds over them
    /// by command. Only a build with the `kmeans` feature has it; one without refuses tag 3.
    #[cfg(feature = "kmeans")]
    Resident(crate::kernels::kmeans::KMeansConfig),
}

#[cfg(test)]
mod tests;
