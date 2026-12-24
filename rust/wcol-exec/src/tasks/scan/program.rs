//! The scan task program (`docs/scan-task.md`): what one scan reads, the rows it
//! keeps, and where they go. The planner builds one for each scan of its physical plan.

pub(crate) mod absent;
#[cfg(feature = "csv")]
pub mod csv;
pub mod ingest;
pub mod scanner;

use std::mem::size_of_val;

use crate::program::codec::{
    decode_agg, decode_literal_list, decode_predicate, decode_sort_key, encode_agg,
    encode_literal_list, encode_predicate, encode_sort_key, push_u32, push_u64, push_var,
    push_var_signed, read_list, read_u32, read_u64, read_u8, read_var, read_var_list,
    read_var_signed, read_var_u32, LogicalWireError,
};
use crate::program::compute::{
    decode_computed, encode_computed, Branch, ColumnExpr, Computed, TextMap, Value,
};
use crate::program::stream_program::{encode_catalog, plan_header, PlanCursor, OP_SCAN};
use crate::program::types::{AggExpr, AggKind, ClaimUnit, SortKey, CLAIM_SOURCE};
use crate::tasks::finalise::coordinator::{
    push_export_columns, push_export_format, read_export_columns, read_export_format, ExportColumn,
    ExportFormat,
};
use crate::tasks::scan::program::ingest::{IngestGroup, IngestGroupChunk};
use crate::tasks::scan::program::scanner::{
    chunk_columns, groups_footer, scan_budgets, Dictionaries, ScanFooter, ScannerSettings,
    Unscannable,
};
use crate::tasks::scan::program::scanner::{decode_scanner_settings, encode_scanner_settings};
use wcol_aggregate::combine::Route;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{WcolError, WcolResult};
use wcol_parquet::Budgets;
use wcol_predicate::{Literal, Predicate};

const SCAN_WIRE_VERSION: u8 = 11;

/// What one scan reads, and the units of work it may claim.
#[derive(Clone, Debug, PartialEq)]
pub struct ScanSource {
    pub input: ScanInput,
    /// Empty: scan all of `input`. Otherwise the units it may claim, which hold all of it, and
    /// all of one object.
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
        }
    }

    /// The columns it reads, ascending.
    pub fn columns(&self) -> Vec<u32> {
        match self {
            Self::Parquet(parquet) => chunk_columns(&parquet.groups),
            #[cfg(feature = "csv")]
            Self::Csv(csv) => csv.columns.clone(),
        }
    }

    /// The columns whose predicates a scanner may run as it decodes: none but Parquet's.
    pub fn scanned_columns(&self) -> Vec<u32> {
        chunk_columns(self.row_groups())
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
        }
    }

    pub fn parquet_mut(&mut self) -> Option<&mut RowGroups> {
        match self {
            Self::Parquet(parquet) => Some(parquet),
            #[cfg(feature = "csv")]
            Self::Csv(_) => None,
        }
    }

    /// The most a batch it lends holds in one text column, and in its dictionaries, and the
    /// text a rows output first has room for.
    pub fn budgets(&self) -> Budgets {
        match self {
            Self::Parquet(parquet) => scan_budgets(&parquet.scan),
            #[cfg(feature = "csv")]
            Self::Csv(_) => csv::BUDGETS,
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Parquet(RowGroups { groups, .. }) => {
                let group = |g: &IngestGroup| vec_bytes(&g.chunks) + vec_bytes(&g.deleted);
                vec_bytes(groups) + groups.iter().map(group).sum::<usize>()
            }
            #[cfg(feature = "csv")]
            Self::Csv(csv) => vec_bytes(&csv.columns) + vec_bytes(&csv.splits),
        }
    }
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
    pub fn heap_bytes(&self) -> usize {
        let names = self.catalog.iter().map(|c| c.name.len());
        let units = self
            .source
            .claim_units
            .iter()
            .map(|u| vec_bytes(&u.row_groups));
        vec_bytes(&self.catalog)
            + names.sum::<usize>()
            + self.source.input.heap_bytes()
            + vec_bytes(&self.source.claim_units)
            + units.sum::<usize>()
            + vec_bytes(&self.computed)
            + self
                .computed
                .iter()
                .map(|c| expr_bytes(&c.expr))
                .sum::<usize>()
            + predicates_bytes(&self.filter)
            + output_bytes(&self.output)
    }
}

fn vec_bytes<T>(values: &[T]) -> usize {
    size_of_val(values)
}

fn literal_bytes(literal: &Literal) -> usize {
    match literal {
        Literal::Text(text) => text.len(),
        Literal::Int(_) | Literal::Float(_) => 0,
    }
}

fn literals_bytes(literals: &[Literal]) -> usize {
    vec_bytes(literals) + literals.iter().map(literal_bytes).sum::<usize>()
}

/// The heap a list of `predicates` holds, decoded or cloned.
pub(super) fn predicates_bytes(predicates: &[Predicate]) -> usize {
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

fn expr_bytes(expr: &ColumnExpr) -> usize {
    match expr {
        ColumnExpr::MapText { map, .. } => match map {
            TextMap::RegexpReplace {
                pattern: a,
                replacement: b,
            }
            | TextMap::Replace { from: a, to: b }
            | TextMap::Affix {
                before: a,
                after: b,
            } => a.len() + b.len(),
            TextMap::Lower
            | TextMap::Upper
            | TextMap::Trim
            | TextMap::TrimStart
            | TextMap::TrimEnd
            | TextMap::Substring { .. } => 0,
        },
        ColumnExpr::Case { branches, .. } => {
            let branch = |branch: &Branch| {
                vec_bytes(&branch.when) + branch.when.iter().map(predicate_bytes).sum::<usize>()
            };
            vec_bytes(branches) + branches.iter().map(branch).sum::<usize>()
        }
        ColumnExpr::Constant(Value::Text(text)) => text.len(),
        ColumnExpr::Concat { parts } => vec_bytes(parts),
        ColumnExpr::RowId
        | ColumnExpr::Constant(Value::Int(_) | Value::Float(_))
        | ColumnExpr::Arith { .. }
        | ColumnExpr::Cast { .. }
        | ColumnExpr::Floor { .. }
        | ColumnExpr::Round { .. }
        | ColumnExpr::Compare { .. }
        | ColumnExpr::TruncMinute { .. }
        | ColumnExpr::MinuteOfHour { .. }
        | ColumnExpr::DatePart { .. }
        | ColumnExpr::DateTrunc { .. }
        | ColumnExpr::ByteLength { .. }
        | ColumnExpr::CharLength { .. }
        | ColumnExpr::Fingerprint { .. }
        | ColumnExpr::FingerprintHigh { .. } => 0,
    }
}

fn output_bytes(output: &ScanOutput) -> usize {
    match output {
        ScanOutput::Combine(combines) => {
            let each = combines
                .iter()
                .map(|c| vec_bytes(&c.group_by) + vec_bytes(&c.aggregates));
            vec_bytes(combines) + each.sum::<usize>()
        }
        ScanOutput::Rows(rows) => {
            let keys = rows.top_k().map_or(0, |top| vec_bytes(&top.keys));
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
        .filter(|agg| agg.kind != AggKind::CountDistinct)
        .cloned()
        .collect();
    let mixed = !group_by.is_empty()
        && !columns.is_empty()
        && !ordinary.is_empty()
        && ordinary
            .iter()
            .all(|agg| agg.kind != AggKind::ApproxDistinct);
    if columns.len() < 2 && !mixed {
        return vec![(group_by.to_vec(), aggregates.to_vec())];
    }
    let distinct = columns.into_iter().map(|column| {
        let counts = aggregates
            .iter()
            .filter(|agg| agg.kind == AggKind::CountDistinct && agg.column == Some(column));
        (group_by.to_vec(), counts.cloned().collect())
    });
    let ordinary = (!ordinary.is_empty()).then(|| (group_by.to_vec(), ordinary));
    ordinary.into_iter().chain(distinct).collect()
}

/// The columns `aggregates`' `COUNT(DISTINCT)`s count, each once, in order of first use.
pub fn distinct_columns(aggregates: &[AggExpr]) -> Vec<u32> {
    let mut columns = Vec::new();
    let counted = aggregates
        .iter()
        .filter(|agg| agg.kind == AggKind::CountDistinct);
    for column in counted.filter_map(|agg| agg.column) {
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
    /// at most the `n`-th least value of it that it has kept ([`super::combine::Least`]).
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
            Keep::All | Keep::Any(_) => None,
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
}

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
    Hash { keys: Vec<u32>, partitions: u32 },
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

pub fn encode_scan_program(program: &ScanProgram) -> Vec<u8> {
    let mut body = vec![SCAN_WIRE_VERSION];
    encode_source(&program.source, &mut body);
    push_u32(&mut body, program.computed.len() as u32);
    for computed in &program.computed {
        encode_computed(computed, &mut body);
    }
    push_u32(&mut body, program.filter.len() as u32);
    for predicate in &program.filter {
        encode_predicate(predicate, &mut body);
    }
    encode_output(&program.output, &mut body);
    let mut out = plan_header(OP_SCAN);
    out.extend_from_slice(&program.batch_rows.to_le_bytes());
    encode_catalog(&mut out, &program.catalog);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&body);
    out
}

/// The body of a scan program, after its opcode.
pub fn decode_scan_program(cur: &mut PlanCursor<'_>) -> WcolResult<ScanProgram> {
    let batch_rows = cur.u32()?;
    let catalog = cur.catalog()?;
    let len = cur.u32()? as usize;
    let mut body = cur.bytes(len)?;
    if !cur.exhausted() {
        return Err(WcolError::from("trailing bytes after scan program"));
    }
    let wire = |err: LogicalWireError| WcolError::from(format!("scan program: {err:?}"));
    if read_u8(&mut body).map_err(wire)? != SCAN_WIRE_VERSION {
        return Err(wire(LogicalWireError::BadVersion));
    }
    let source = decode_source(&mut body).map_err(wire)?;
    let computed = read_list(&mut body, decode_computed).map_err(wire)?;
    let filter = read_list(&mut body, decode_predicate).map_err(wire)?;
    let output = decode_output(&mut body).map_err(wire)?;
    if !body.is_empty() {
        return Err(wire(LogicalWireError::TrailingBytes));
    }
    Ok(ScanProgram {
        batch_rows,
        catalog,
        source,
        computed,
        filter,
        output,
    })
}

fn encode_source(source: &ScanSource, out: &mut Vec<u8>) {
    push_var(out, source.claim_units.len() as u64);
    for unit in &source.claim_units {
        push_var(out, u64::from(unit.id));
        push_var_ids(out, &unit.row_groups);
    }
    match &source.input {
        ScanInput::Parquet(parquet) => {
            out.push(0);
            encode_row_groups(parquet, out);
        }
        #[cfg(feature = "csv")]
        ScanInput::Csv(csv) => {
            out.push(1);
            csv.encode(out);
        }
    }
}

fn decode_source(cur: &mut &[u8]) -> Result<ScanSource, LogicalWireError> {
    let claim_units = read_var_list(cur, |cur| {
        Ok(ClaimUnit {
            id: read_var_u32(cur)?,
            row_groups: read_var_list(cur, read_var_u32)?,
        })
    })?;
    let input = match read_u8(cur)? {
        0 => ScanInput::Parquet(decode_row_groups(cur)?),
        #[cfg(feature = "csv")]
        1 => ScanInput::Csv(csv::CsvInput::decode(cur)?),
        _ => return Err(LogicalWireError::UnknownTag),
    };
    Ok(ScanSource { input, claim_units })
}

fn read_source(cur: &mut &[u8]) -> Result<u16, LogicalWireError> {
    u16::try_from(read_var(cur)?).map_err(|_| LogicalWireError::UnknownTag)
}

fn encode_row_groups(RowGroups { groups, scan }: &RowGroups, out: &mut Vec<u8>) {
    encode_scanner_settings(scan, out);
    push_var(out, groups.len() as u64);
    for group in groups {
        push_var(out, u64::from(group.source));
        push_var(out, u64::from(group.row_group));
        push_var(out, group.rows);
        push_var(out, group.chunks.len() as u64);
        for chunk in &group.chunks {
            push_var(out, u64::from(chunk.column));
            push_var(out, chunk.offset);
            push_var_signed(out, i64::from(chunk.codec));
            push_var(out, u64::from(chunk.length));
            out.push(u8::from(chunk.dict_encoded));
            push_var(out, chunk.uncompressed);
            push_option(out, chunk.encodings);
            push_option(out, chunk.dictionary_bytes);
            match chunk.int_range {
                None => out.push(0),
                Some((min, max)) => {
                    out.push(1);
                    push_var_signed(out, min);
                    push_var_signed(out, max);
                }
            }
        }
        push_var(out, group.deleted.len() as u64);
        let mut next = 0;
        for &row in group.deleted.iter() {
            push_var(out, u64::from(row - next));
            next = row + 1;
        }
    }
}

fn decode_row_groups(cur: &mut &[u8]) -> Result<RowGroups, LogicalWireError> {
    let scan = decode_scanner_settings(cur)?;
    let groups = read_var_list(cur, |cur| {
        Ok(IngestGroup {
            source: read_source(cur)?,
            row_group: read_var_u32(cur)?,
            rows: read_var(cur)?,
            chunks: read_var_list(cur, |cur| {
                Ok(IngestGroupChunk {
                    column: read_var_u32(cur)?,
                    offset: read_var(cur)?,
                    codec: i32::try_from(read_var_signed(cur)?)
                        .map_err(|_| LogicalWireError::UnknownTag)?,
                    length: read_var_u32(cur)?,
                    dict_encoded: read_bool(cur)?,
                    uncompressed: read_var(cur)?,
                    encodings: read_option(cur)?,
                    dictionary_bytes: read_option(cur)?,
                    int_range: match read_u8(cur)? {
                        0 => None,
                        1 => Some((read_var_signed(cur)?, read_var_signed(cur)?)),
                        _ => return Err(LogicalWireError::UnknownTag),
                    },
                })
            })?,
            deleted: {
                let mut next = Some(0u32);
                read_var_list(cur, |cur| {
                    let row = next.and_then(|next| next.checked_add(read_var_u32(cur).ok()?));
                    next = row.and_then(|row| row.checked_add(1));
                    row.ok_or(LogicalWireError::UnknownTag)
                })?
                .into()
            },
        })
    })?;
    Ok(RowGroups { groups, scan })
}

fn encode_combine(combine: &Combine, out: &mut Vec<u8>) {
    push_u32_list(out, &combine.group_by);
    push_u32(out, combine.aggregates.len() as u32);
    for agg in &combine.aggregates {
        encode_agg(agg, out);
    }
    push_u32(out, combine.partitions);
    out.push(match combine.route {
        Route::Key => 0,
        Route::Group => 1,
    });
    push_u64(out, combine.table_bytes);
    push_u64(out, combine.smallest.unwrap_or(0));
}

fn decode_combine(cur: &mut &[u8]) -> Result<Combine, LogicalWireError> {
    let group_by = read_list(cur, read_u32)?;
    let aggregates = read_list(cur, decode_agg)?;
    let partitions = read_u32(cur)?;
    if partitions == 0 {
        return Err(LogicalWireError::UnknownTag);
    }
    let route = match read_u8(cur)? {
        0 => Route::Key,
        1 => Route::Group,
        _ => return Err(LogicalWireError::UnknownTag),
    };
    Ok(Combine {
        group_by,
        aggregates,
        partitions,
        route,
        table_bytes: read_u64(cur)?,
        smallest: Some(read_u64(cur)?).filter(|&n| n > 0),
    })
}

pub(crate) fn encode_output(output: &ScanOutput, out: &mut Vec<u8>) {
    match output {
        ScanOutput::Combine(combines) if combines.len() == 1 => {
            out.push(0);
            encode_combine(&combines[0], out);
        }
        ScanOutput::Combine(combines) => {
            out.push(2);
            push_u32(out, combines.len() as u32);
            for combine in combines {
                encode_combine(combine, out);
            }
        }
        ScanOutput::Rows(rows) => {
            out.push(1);
            push_u32_list(out, &rows.columns);
            match &rows.keep {
                Keep::All => out.push(0),
                Keep::Top(top) => {
                    out.push(1);
                    push_u64(out, top.n);
                    push_sort_keys(out, &top.keys);
                }
                Keep::Any(n) => {
                    out.push(2);
                    push_u64(out, *n);
                }
            }
            match &rows.send {
                RowSend::Coordinator => out.push(0),
                RowSend::Ranges { keys, splits } => {
                    out.push(1);
                    push_sort_keys(out, keys);
                    push_u32(out, splits.len() as u32);
                    for split in splits {
                        encode_literal_list(split, out);
                    }
                }
                RowSend::Parquet {
                    format,
                    columns,
                    partition_columns,
                } => {
                    out.push(2);
                    push_export_format(out, *format);
                    push_export_columns(out, columns);
                    push_u32_list(out, partition_columns);
                }
                RowSend::Hash { keys, partitions } => {
                    out.push(4);
                    push_u32_list(out, keys);
                    push_u32(out, *partitions);
                }
                #[cfg(feature = "kmeans")]
                RowSend::Resident(config) => {
                    out.push(3);
                    push_u32(out, config.dimensions as u32);
                    push_u32(out, config.clusters as u32);
                    push_u32(out, config.max_iterations);
                    push_u64(out, config.tolerance.to_bits());
                }
            }
        }
    }
}

pub(crate) fn decode_output(cur: &mut &[u8]) -> Result<ScanOutput, LogicalWireError> {
    Ok(match read_u8(cur)? {
        0 => ScanOutput::Combine(vec![decode_combine(cur)?]),
        2 => {
            let n = read_u32(cur)? as usize;
            if n < 2 {
                return Err(LogicalWireError::UnknownTag);
            }
            let mut combines = Vec::with_capacity(n);
            for _ in 0..n {
                combines.push(decode_combine(cur)?);
            }
            ScanOutput::Combine(combines)
        }
        1 => {
            let columns = read_list(cur, read_u32)?;
            let keep = match read_u8(cur)? {
                0 => Keep::All,
                1 => Keep::Top(TopK {
                    n: read_u64(cur)?,
                    keys: read_list(cur, decode_sort_key)?,
                }),
                2 => Keep::Any(read_u64(cur)?),
                _ => return Err(LogicalWireError::UnknownTag),
            };
            let send = match read_u8(cur)? {
                0 => RowSend::Coordinator,
                1 => RowSend::Ranges {
                    keys: read_list(cur, decode_sort_key)?,
                    splits: read_list(cur, decode_literal_list)?,
                },
                2 => RowSend::Parquet {
                    format: read_export_format(cur)?,
                    columns: read_export_columns(cur)?,
                    partition_columns: read_list(cur, read_u32)?,
                },
                4 => RowSend::Hash {
                    keys: read_list(cur, read_u32)?,
                    partitions: read_u32(cur)?,
                },
                #[cfg(feature = "kmeans")]
                3 => RowSend::Resident(crate::kernels::kmeans::KMeansConfig {
                    dimensions: read_u32(cur)? as usize,
                    clusters: read_u32(cur)? as usize,
                    max_iterations: read_u32(cur)?,
                    tolerance: f64::from_bits(read_u64(cur)?),
                }),
                _ => return Err(LogicalWireError::UnknownTag),
            };
            ScanOutput::Rows(Rows {
                columns,
                keep,
                send,
            })
        }
        _ => return Err(LogicalWireError::UnknownTag),
    })
}

fn push_u32_list(out: &mut Vec<u8>, values: &[u32]) {
    push_u32(out, values.len() as u32);
    for value in values {
        push_u32(out, *value);
    }
}

fn push_sort_keys(out: &mut Vec<u8>, keys: &[SortKey]) {
    push_u32(out, keys.len() as u32);
    for key in keys {
        encode_sort_key(key, out);
    }
}

fn push_var_ids(out: &mut Vec<u8>, ids: &[u32]) {
    push_var(out, ids.len() as u64);
    for id in ids {
        push_var(out, u64::from(*id));
    }
}

fn push_option(out: &mut Vec<u8>, value: Option<u64>) {
    match value {
        None => out.push(0),
        Some(value) => {
            out.push(1);
            push_var(out, value);
        }
    }
}

fn read_option(cur: &mut &[u8]) -> Result<Option<u64>, LogicalWireError> {
    match read_u8(cur)? {
        0 => Ok(None),
        1 => Ok(Some(read_var(cur)?)),
        _ => Err(LogicalWireError::UnknownTag),
    }
}

fn read_bool(cur: &mut &[u8]) -> Result<bool, LogicalWireError> {
    match read_u8(cur)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(LogicalWireError::UnknownTag),
    }
}

#[cfg(test)]
mod tests;
