//! The v2 host's scan task program (`docs/scan-task.md`): what one scan reads, the rows it
//! keeps, and where they go. [`scan_program`] translates a planner's node fragment into one;
//! a fragment the v2 host cannot run is refused, never run another way.

use std::fmt;

use wcol_engine::for_v2::error::{WcolError, WcolResult};
use wcol_engine::for_v2::ir::{CatalogColumn, Scalar};
use wcol_engine::for_v2::program::codec::{
    decode_agg, decode_predicate, decode_scalar_list, decode_sort_key, encode_agg,
    encode_predicate, encode_scalar_list, encode_sort_key, push_u32, push_u64, push_var,
    push_var_signed, read_list, read_u32, read_u64, read_u8, read_var, read_var_signed,
    read_var_u32, LogicalWireError,
};
use wcol_engine::for_v2::program::{
    decode_scan_v2, encode_catalog, encode_scan_v2, plan_header, read_var_list, AggExpr, AggKind,
    ClaimUnit, FragmentError, FragmentStep, IngestGroup, IngestGroupChunk, KMeansConfig,
    NodeFragment, PartitionInput, PlanCursor, Predicate, SortKey, OP_SCAN_V2,
};
use wcol_engine::for_v2::scan::{
    chunk_columns, groups_footer, FragmentFooter, Scan, ScanV2, ScanV2Error,
};

const SCAN_WIRE_VERSION: u8 = 1;

/// What one scanner v2 scan reads: its object, its row groups' chunks, the settings it was
/// sized with, and the units of work it may claim.
#[derive(Clone, Debug, PartialEq)]
pub struct ScanSource {
    /// ReadAt source (index into the job's sources) of the object it reads.
    pub source: u16,
    pub groups: Vec<IngestGroup>,
    /// Column the scan fills with each row's row id, if any.
    pub row_id: Option<u32>,
    pub scan: ScanV2,
    /// Empty: scan every group. Otherwise the units it may claim, which hold its groups.
    pub claim_units: Vec<ClaimUnit>,
}

impl ScanSource {
    /// What `fragment`, sized as `scan`, reads.
    pub fn of(fragment: &NodeFragment, scan: ScanV2) -> Result<Self, FragmentError> {
        Ok(Self {
            source: fragment.source,
            groups: fragment.ingest_groups()?,
            row_id: fragment.row_id,
            scan,
            claim_units: fragment.claim_units.clone(),
        })
    }

    pub fn footer(&self, catalog: &[CatalogColumn]) -> Result<FragmentFooter, ScanV2Error> {
        groups_footer(&self.groups, self.row_id, catalog)
    }
}

/// One scan of the v2 host: its source, the rows it keeps, and what it makes of them.
#[derive(Clone, Debug, PartialEq)]
pub struct ScanProgram {
    pub batch_rows: u32,
    pub catalog: Vec<CatalogColumn>,
    pub source: ScanSource,
    /// Rows pass every predicate. Empty: every row passes.
    pub filter: Vec<Predicate>,
    pub output: ScanOutput,
}

/// What a scan makes of the rows that pass its filter.
#[derive(Clone, Debug, PartialEq)]
pub enum ScanOutput {
    /// One or more computations on the same decoded, filtered batch. Each writes v2 frames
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
}

/// Computations a scan combines from one aggregate: each at the minimum cardinality it needs.
/// Decode and filter do not depend on this split; the scanner does not know why the planner
/// separated the aggregates.
///
/// Mixed grouped `COUNT(DISTINCT)` and ordinary aggregates become two computations:
/// group-keyed ordinary states, and pair-keyed distinct values. They converge through
/// existing reduction after the distinct producer folds pairs into group counts.
pub fn scan_computations(
    group_by: &[u32],
    aggregates: &[AggExpr],
) -> Vec<(Vec<u32>, Vec<AggExpr>)> {
    let split = !group_by.is_empty()
        && aggregates
            .iter()
            .any(|agg| agg.kind == AggKind::CountDistinct)
        && aggregates
            .iter()
            .any(|agg| agg.kind != AggKind::CountDistinct)
        && aggregates
            .iter()
            .all(|agg| agg.kind != AggKind::ApproxDistinct);
    if !split {
        return vec![(group_by.to_vec(), aggregates.to_vec())];
    }
    let ordinary: Vec<_> = aggregates
        .iter()
        .filter(|agg| agg.kind != AggKind::CountDistinct)
        .cloned()
        .collect();
    let distinct: Vec<_> = aggregates
        .iter()
        .filter(|agg| agg.kind == AggKind::CountDistinct)
        .cloned()
        .collect();
    vec![(group_by.to_vec(), ordinary), (group_by.to_vec(), distinct)]
}

#[derive(Clone, Debug, PartialEq)]
pub struct Combine {
    pub group_by: Vec<u32>,
    pub aggregates: Vec<AggExpr>,
    /// The reducers its groups go to, one port each; 1 when scans feed the finaliser directly.
    pub partitions: u32,
    /// The bytes its combiner may hold.
    pub table_bytes: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Rows {
    /// The columns copied out of a lent batch, in order: the one copy of a row.
    pub columns: Vec<u32>,
    /// Then only the first `n` rows in `keys`' order.
    pub top_k: Option<TopK>,
    pub send: RowSend,
}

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
        splits: Vec<Vec<Scalar>>,
    },
    /// Parquet written here, on port 0. Non-empty `partition_columns` writes a file per value.
    Parquet {
        row_group_rows: u32,
        partition_columns: Vec<u32>,
    },
    /// Kept here for a k-means model, sending nothing: the host then runs its rounds over them
    /// by command.
    Resident(KMeansConfig),
}

/// Why a node fragment is not a v2 scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanProgramError {
    /// Its scan was not sized for scanner v2.
    NotSized,
    Fragment(FragmentError),
    /// The engine's resident step: a v2 model's scans keep their rows by their destination,
    /// `RowSend::Resident`, which the planner sets on the scan program.
    Resident,
    /// Raw rows hashed to reducers: every v2 scan combines instead.
    HashedRows,
    /// Partials partitioned with no aggregate to make them.
    PartitionWithoutAggregate,
    /// A partial aggregate with a row step: project, top-k, Parquet or a range partition.
    AggregateWithRowStep,
    /// Its rows go both to Parquet and to range workers.
    TwoDestinations,
    /// A step that may appear once appears twice.
    Repeated,
    /// A range partition whose split count is not one fewer than its partitions.
    RangeSplits,
}

impl fmt::Display for ScanProgramError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let reason = match self {
            Self::NotSized => "its scan was not sized for scanner v2",
            Self::Fragment(err) => return write!(f, "v2 scan: {err}"),
            Self::Resident => "the engine's resident step; v2 sets the scan's destination",
            Self::HashedRows => "raw rows hashed to reducers; v2 scans combine",
            Self::PartitionWithoutAggregate => "partials partitioned without an aggregate",
            Self::AggregateWithRowStep => "a partial aggregate with a row step",
            Self::TwoDestinations => "rows sent both to Parquet and to range workers",
            Self::Repeated => "a step repeated",
            Self::RangeSplits => "a range partition's splits do not match its partitions",
        };
        write!(f, "v2 scan: {reason}")
    }
}

impl std::error::Error for ScanProgramError {}

/// The v2 scan that runs `fragment`, whose combiner, if it aggregates, holds `table_bytes`.
pub fn scan_program(
    batch_rows: u32,
    catalog: &[CatalogColumn],
    fragment: &NodeFragment,
    table_bytes: u64,
) -> Result<ScanProgram, ScanProgramError> {
    let Scan::V2(scan) = fragment.scan else {
        return Err(ScanProgramError::NotSized);
    };
    let source = ScanSource::of(fragment, scan).map_err(ScanProgramError::Fragment)?;
    let steps = Steps::of(&fragment.steps)?;
    let output = match steps.aggregate {
        Some((group_by, aggregates)) => {
            if steps.project.is_some()
                || steps.top_k.is_some()
                || steps.parquet.is_some()
                || steps.ranges.is_some()
            {
                return Err(ScanProgramError::AggregateWithRowStep);
            }
            {
                let partitions = steps.partitions.unwrap_or(1);
                // Several computations need several output ports. A gather scan has one
                // port to the finaliser, so it keeps a single combine.
                let parts = if partitions > 1 {
                    scan_computations(group_by, aggregates)
                } else {
                    vec![(group_by.clone(), aggregates.clone())]
                };
                let each = table_bytes / parts.len().max(1) as u64;
                ScanOutput::Combine(
                    parts
                        .into_iter()
                        .map(|(group_by, aggregates)| Combine {
                            group_by,
                            aggregates,
                            partitions,
                            table_bytes: each.max(1),
                        })
                        .collect(),
                )
            }
        }
        None if steps.partitions.is_some() => {
            return Err(ScanProgramError::PartitionWithoutAggregate)
        }
        None => {
            let send = match (steps.parquet, steps.ranges) {
                (Some(_), Some(_)) => return Err(ScanProgramError::TwoDestinations),
                (Some((row_group_rows, partition_columns)), None) => RowSend::Parquet {
                    row_group_rows,
                    partition_columns: partition_columns.clone(),
                },
                (None, Some((keys, splits))) => RowSend::Ranges {
                    keys: keys.clone(),
                    splits: splits.clone(),
                },
                (None, None) => RowSend::Coordinator,
            };
            let columns = match (steps.project, &send) {
                (Some(columns), _) => columns.clone(),
                // As the engine's sink: the first group's columns.
                (None, RowSend::Parquet { .. }) => fragment
                    .decode
                    .first()
                    .map(|group| group.columns.clone())
                    .unwrap_or_default(),
                // Every column the scan lends: the chunks' columns, ascending, then the row id.
                (None, _) => lent_columns(&source),
            };
            ScanOutput::Rows(Rows {
                columns,
                top_k: steps.top_k.map(|(keys, n)| TopK {
                    keys: keys.clone(),
                    n,
                }),
                send,
            })
        }
    };
    Ok(ScanProgram {
        batch_rows,
        catalog: catalog.to_vec(),
        source,
        filter: steps.filter,
        output,
    })
}

/// A fragment's steps, each at most once except filters, whose predicates all apply.
#[derive(Default)]
struct Steps<'f> {
    filter: Vec<Predicate>,
    project: Option<&'f Vec<u32>>,
    aggregate: Option<(&'f Vec<u32>, &'f Vec<AggExpr>)>,
    top_k: Option<(&'f Vec<SortKey>, u64)>,
    parquet: Option<(u32, &'f Vec<u32>)>,
    /// The partitions of the aggregate's partials.
    partitions: Option<u32>,
    ranges: Option<(&'f Vec<SortKey>, &'f Vec<Vec<Scalar>>)>,
}

impl<'f> Steps<'f> {
    fn of(steps: &'f [FragmentStep]) -> Result<Self, ScanProgramError> {
        fn once<T>(slot: &mut Option<T>, value: T) -> Result<(), ScanProgramError> {
            match slot.replace(value) {
                Some(_) => Err(ScanProgramError::Repeated),
                None => Ok(()),
            }
        }
        let mut out = Self::default();
        for step in steps {
            match step {
                FragmentStep::Resident(_) => return Err(ScanProgramError::Resident),
                FragmentStep::Filter(predicates) => out.filter.extend(predicates.iter().cloned()),
                FragmentStep::Project(columns) => once(&mut out.project, columns)?,
                FragmentStep::PartialAggregate {
                    group_by,
                    aggregates,
                } => once(&mut out.aggregate, (group_by, aggregates))?,
                FragmentStep::TopK { keys, n } => once(&mut out.top_k, (keys, *n))?,
                FragmentStep::Parquet {
                    target_row_group_rows,
                    partition_columns,
                } => once(
                    &mut out.parquet,
                    (*target_row_group_rows, partition_columns),
                )?,
                FragmentStep::HashPartition {
                    input: PartitionInput::Rows { .. },
                    ..
                } => return Err(ScanProgramError::HashedRows),
                FragmentStep::HashPartition {
                    input: PartitionInput::Partials { .. },
                    partitions,
                    ..
                } => once(&mut out.partitions, *partitions)?,
                FragmentStep::RangePartition {
                    keys,
                    partitions,
                    splits,
                } => {
                    if splits.len().checked_add(1) != Some(*partitions as usize) {
                        return Err(ScanProgramError::RangeSplits);
                    }
                    once(&mut out.ranges, (keys, splits))?;
                }
            }
        }
        Ok(out)
    }
}

/// The columns a scan of `source` lends: its chunks' columns, ascending, then its row id.
fn lent_columns(source: &ScanSource) -> Vec<u32> {
    let mut columns = chunk_columns(&source.groups);
    columns.extend(source.row_id);
    columns
}

pub fn encode_scan_program(program: &ScanProgram) -> Vec<u8> {
    let mut body = vec![SCAN_WIRE_VERSION];
    encode_source(&program.source, &mut body);
    push_u32(&mut body, program.filter.len() as u32);
    for predicate in &program.filter {
        encode_predicate(predicate, &mut body);
    }
    encode_output(&program.output, &mut body);
    let mut out = plan_header(OP_SCAN_V2);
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
    let wire = |err: LogicalWireError| WcolError::msg(format!("scan program: {err:?}"));
    if read_u8(&mut body).map_err(wire)? != SCAN_WIRE_VERSION {
        return Err(wire(LogicalWireError::BadVersion));
    }
    let source = decode_source(&mut body).map_err(wire)?;
    let filter = read_list(&mut body, decode_predicate).map_err(wire)?;
    let output = decode_output(&mut body).map_err(wire)?;
    if !body.is_empty() {
        return Err(wire(LogicalWireError::TrailingBytes));
    }
    Ok(ScanProgram {
        batch_rows,
        catalog,
        source,
        filter,
        output,
    })
}

fn encode_source(source: &ScanSource, out: &mut Vec<u8>) {
    push_var(out, u64::from(source.source));
    push_option(out, source.row_id.map(u64::from));
    encode_scan_v2(&source.scan, out);
    push_var(out, source.claim_units.len() as u64);
    for unit in &source.claim_units {
        push_var(out, u64::from(unit.id));
        push_var_ids(out, &unit.row_groups);
    }
    push_var(out, source.groups.len() as u64);
    for group in &source.groups {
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
        }
    }
}

fn decode_source(cur: &mut &[u8]) -> Result<ScanSource, LogicalWireError> {
    let source = u16::try_from(read_var(cur)?).map_err(|_| LogicalWireError::UnknownTag)?;
    let row_id = read_option(cur)?
        .map(|column| u32::try_from(column).map_err(|_| LogicalWireError::UnknownTag))
        .transpose()?;
    let scan = decode_scan_v2(cur)?;
    let claim_units = read_var_list(cur, |cur| {
        Ok(ClaimUnit {
            id: read_var_u32(cur)?,
            row_groups: read_var_list(cur, read_var_u32)?,
        })
    })?;
    let groups = read_var_list(cur, |cur| {
        Ok(IngestGroup {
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
                })
            })?,
        })
    })?;
    Ok(ScanSource {
        source,
        groups,
        row_id,
        scan,
        claim_units,
    })
}

fn encode_combine(combine: &Combine, out: &mut Vec<u8>) {
    push_u32_list(out, &combine.group_by);
    push_u32(out, combine.aggregates.len() as u32);
    for agg in &combine.aggregates {
        encode_agg(agg, out);
    }
    push_u32(out, combine.partitions);
    push_u64(out, combine.table_bytes);
}

fn decode_combine(cur: &mut &[u8]) -> Result<Combine, LogicalWireError> {
    let group_by = read_list(cur, read_u32)?;
    let aggregates = read_list(cur, decode_agg)?;
    let partitions = read_u32(cur)?;
    if partitions == 0 {
        return Err(LogicalWireError::UnknownTag);
    }
    Ok(Combine {
        group_by,
        aggregates,
        partitions,
        table_bytes: read_u64(cur)?,
    })
}

fn encode_output(output: &ScanOutput, out: &mut Vec<u8>) {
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
            match &rows.top_k {
                None => out.push(0),
                Some(top_k) => {
                    out.push(1);
                    push_u64(out, top_k.n);
                    push_sort_keys(out, &top_k.keys);
                }
            }
            match &rows.send {
                RowSend::Coordinator => out.push(0),
                RowSend::Ranges { keys, splits } => {
                    out.push(1);
                    push_sort_keys(out, keys);
                    push_u32(out, splits.len() as u32);
                    for split in splits {
                        encode_scalar_list(split, out);
                    }
                }
                RowSend::Parquet {
                    row_group_rows,
                    partition_columns,
                } => {
                    out.push(2);
                    push_u32(out, *row_group_rows);
                    push_u32_list(out, partition_columns);
                }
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

fn decode_output(cur: &mut &[u8]) -> Result<ScanOutput, LogicalWireError> {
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
            let top_k = match read_u8(cur)? {
                0 => None,
                1 => Some(TopK {
                    n: read_u64(cur)?,
                    keys: read_list(cur, decode_sort_key)?,
                }),
                _ => return Err(LogicalWireError::UnknownTag),
            };
            let send = match read_u8(cur)? {
                0 => RowSend::Coordinator,
                1 => RowSend::Ranges {
                    keys: read_list(cur, decode_sort_key)?,
                    splits: read_list(cur, decode_scalar_list)?,
                },
                2 => RowSend::Parquet {
                    row_group_rows: read_u32(cur)?,
                    partition_columns: read_list(cur, read_u32)?,
                },
                3 => RowSend::Resident(KMeansConfig {
                    dimensions: read_u32(cur)? as usize,
                    clusters: read_u32(cur)? as usize,
                    max_iterations: read_u32(cur)?,
                    tolerance: f64::from_bits(read_u64(cur)?),
                }),
                _ => return Err(LogicalWireError::UnknownTag),
            };
            ScanOutput::Rows(Rows {
                columns,
                top_k,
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
