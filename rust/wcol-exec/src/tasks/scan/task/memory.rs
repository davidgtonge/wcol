//! A scan task's floor: everything it holds, which a host reserves before it opens.

use wcol_aggregate::combine::Combiner;
use wcol_data::catalog::CatalogColumn;
use wcol_data::WcolColumn;
use wcol_parquet::footer::Chunk;
use wcol_predicate::Predicate;

use super::fusion::split_fusion;
use super::{computed_after_filter, computed_limits, early_and_late, ScanTaskError};
use crate::kernels::compute::Computing;
use crate::kernels::filter::BatchFilter;
use crate::kernels::topk::TopKOp;
use crate::program::types::ClaimUnit;
use crate::tasks::output::top_k_room;
use crate::tasks::reduce::Unsupported;
use crate::tasks::row_sink::{parquet_sink_bytes, SINK_BYTES};
use crate::tasks::scan::combine::{self, ROW_HASH_BYTES};
#[cfg(feature = "csv")]
use crate::tasks::scan::csv::CsvScan;
use crate::tasks::scan::program::ingest::{IngestGroup, IngestGroupChunk};
use crate::tasks::scan::program::scanner::{scan_bytes, RowGroupAt, Unscannable};
use crate::tasks::scan::program::{
    predicates_bytes, RowGroups, RowSend, Rows, ScanInput, ScanOutput, ScanProgram,
};
use crate::tasks::scan::source::skipping_bytes;
use crate::transport::port_budget::Slots;

/// Everything a scan of `program` holds, the floor a host reserves, with its pool's `outputs`
/// slots: its source ([`source_bytes`]) and its room for a batch's column views
/// ([`views_bytes`]); its predicates', fused and residual
/// ([`filters_bytes`]); each combine's table ([`Combiner::bytes_for`]), keying
/// ([`combine::keying_bytes`]) and least first key parts ([`combine::least_bytes`]); or a rows
/// output's rows ([`row_output_bytes`]); and the decoded program itself, held while the task
/// opens ([`ScanProgram::heap_bytes`]).
pub fn task_bytes(
    program: &ScanProgram,
    slots: Slots,
    outputs: usize,
) -> Result<usize, ScanTaskError> {
    let too_large = || ScanTaskError::open("the scan's floor is larger than memory");
    let batch_rows = program.batch_rows as usize;
    // A batch lends each column the scan reads, and its row ids if it has them; one that
    // computes columns lends it again with them.
    let lent = program.source.input.columns().len() + usize::from(program.row_id().is_some());
    let computed = computed_bytes(program, lent);
    let filters = filters_bytes(program)?;
    let scanner = source_bytes(program)?
        .checked_add(program.heap_bytes())
        .and_then(|bytes| bytes.checked_add(views_bytes(lent)))
        .and_then(|bytes| bytes.checked_add(computed))
        .and_then(|bytes| bytes.checked_add(filters))
        .ok_or_else(too_large)?;
    let output = output_bytes(
        &program.output,
        &program.catalog,
        batch_rows,
        program.source.input.budgets().string_bytes,
        slots,
    )?;
    slots
        .output
        .checked_mul(outputs)
        .and_then(|slots| slots.checked_add(scanner)?.checked_add(output))
        .ok_or_else(too_large)
}

/// What a scan's or a join's output stage holds, `string_bytes` of room for a rows output's
/// text: each combine's table ([`Combiner::bytes_for`]), keying ([`combine::keying_bytes`])
/// and least first key parts ([`combine::least_bytes`]); or a rows output's rows
/// ([`row_output_bytes`]).
pub(crate) fn output_bytes(
    output: &ScanOutput,
    catalog: &[CatalogColumn],
    batch_rows: usize,
    string_bytes: usize,
    slots: Slots,
) -> Result<usize, ScanTaskError> {
    let too_large = || ScanTaskError::open("the output's floor is larger than memory");
    let rows = match output {
        ScanOutput::Rows(rows) => {
            row_output_bytes(rows, batch_rows, string_bytes).ok_or_else(too_large)?
        }
        ScanOutput::Combine(_) => 0,
    };
    output.combines().iter().try_fold(rows, |sum, combine| {
        let config =
            combine::config(combine, catalog, slots.output).map_err(ScanTaskError::Combine)?;
        let table = Combiner::bytes_for(&config)
            .map_err(|err| ScanTaskError::Combine(Unsupported::Config(err)))?;
        let keying = combine::keying_bytes(&config, batch_rows);
        let least = combine.smallest.map_or(0, combine::least_bytes);
        sum.checked_add(table)
            .and_then(|sum| sum.checked_add(keying))
            .and_then(|sum| sum.checked_add(least))
            .ok_or_else(too_large)
    })
}

/// Bytes a copied row takes in each column at most, besides its strings: its value or
/// dictionary id, its null byte and its string offset, eight bytes each.
const ROW_VALUE_BYTES: usize = 24;
/// Bytes a batch of copied rows takes in each column besides its values: the column, its
/// vectors and its dictionary handle.
const BATCH_COLUMN_BYTES: usize = 128;

/// The most `batches` batches holding `rows` copied rows in all take, `columns` columns each,
/// besides their strings (`OwnedWcolBatch`): what a floor counts for rows a task holds.
pub(crate) fn rows_bytes(batches: usize, rows: usize, columns: usize) -> Option<usize> {
    let values = rows.checked_mul(ROW_VALUE_BYTES)?;
    let headers = batches.checked_mul(BATCH_COLUMN_BYTES)?;
    values.checked_add(headers)?.checked_mul(columns)
}

/// What a scan's computed columns besides its row ids hold ([`Computing::bytes_for`]), and
/// its room for a batch's views with them, besides the `lent` it reads.
fn computed_bytes(program: &ScanProgram, lent: usize) -> usize {
    let after = computed_after_filter(program);
    if after.is_empty() {
        return 0;
    }
    let held = Computing::bytes_for(&after, computed_limits(program));
    held.saturating_add(views_bytes(lent + after.len()))
}

/// What a scan's predicates hold ([`split_fusion`]): those its scanner fuses
/// ([`fused_bytes`]), and those it does not on its residual filters, each as a `CASE`'s does
/// ([`BatchFilter::bytes_for`]): its mask, a byte for each entry of the dictionary each
/// predicate last tested, and each IN's compiled list; and the predicates themselves, copied
/// from the program, while they compile. The scanner charges a dictionary of `n` entries at
/// least `4n` bytes of its room.
fn filters_bytes(program: &ScanProgram) -> Result<usize, ScanTaskError> {
    let fusible = program.source.input.scanned_columns();
    let split = split_fusion(program, &fusible, program.row_id()).map_err(ScanTaskError::open)?;
    let fused = fused_bytes(&split.fused.specs);
    if split.remaining.is_empty() {
        return Ok(fused);
    }
    let batch_rows = program.batch_rows as usize;
    let entries = program.source.input.budgets().dictionary_bytes / 4;
    let copied = predicates_bytes(&split.remaining).saturating_add(fused);
    Ok(early_and_late(program, split.remaining)
        .iter()
        .filter(|predicates| !predicates.is_empty())
        .map(|predicates| BatchFilter::bytes_for(predicates, batch_rows, entries))
        .fold(copied, usize::saturating_add))
}

/// What the scanner holds of the predicates it fuses: its copy of them, and each IN's compiled
/// list ([`wcol_predicate::in_bytes`]), as long as an IN (subquery)'s set may be. Twice: a
/// bound recompiles them as a row group begins ([`wcol_parquet::Scanner::bound`]), while the
/// scanner still holds the last compile and copies its predicates to add the bound.
pub(super) fn fused_bytes(fused: &[Predicate]) -> usize {
    let lists = fused.iter().map(|predicate| match predicate {
        Predicate::In { values, .. } => wcol_predicate::in_bytes(values),
        _ => 0,
    });
    lists
        .fold(predicates_bytes(fused), usize::saturating_add)
        .saturating_mul(2)
}

/// What a room for column views holds once it has held `columns` views ([`ScanTask`]'s
/// and [`RowOutput`]'s): kept across batches, so counted in the floor.
fn views_bytes(columns: usize) -> usize {
    columns * size_of::<WcolColumn<'static>>()
}

/// What a scan holds of its source as it runs: a unit's groups or splits, by claim unit, and
/// what its reader holds ([`parquet_bytes`], [`CsvScan::bytes_for`]).
fn source_bytes(program: &ScanProgram) -> Result<usize, ScanTaskError> {
    let units = &program.source.claim_units;
    let grouped: usize = units.iter().map(|unit| unit.row_groups.len()).sum();
    let claims = units.len() * size_of::<ClaimUnit>() + grouped * size_of::<u32>();
    let read = match &program.source.input {
        ScanInput::Parquet(parquet) => parquet_bytes(program, parquet)?,
        #[cfg(feature = "csv")]
        ScanInput::Csv(csv) => CsvScan::bytes_for(csv, program.batch_rows as usize),
    };
    Ok(claims.saturating_add(read))
}

/// What a scan of Parquet holds: the scanner's ([`scan_bytes`]: its reads, pages, dictionaries
/// and strings, and a rows output's dictionary copy and row ids); its row groups' chunks as its
/// program has them, and the footer it reads them by (`groups_footer`), each row group's chunk
/// of each of its columns: 48 KiB for a scan of one column of full hits' 226 row groups, 76 KiB
/// for two; and their footer bounds, if a bound may skip row groups by them
/// ([`skipping_bytes`]).
fn parquet_bytes(program: &ScanProgram, parquet: &RowGroups) -> Result<usize, ScanTaskError> {
    let unscannable = |err: Unscannable| ScanTaskError::open(err.to_string());
    let footer = program.footer().map_err(unscannable)?;
    let RowGroups { groups, scan } = parquet;
    let (batch_rows, dictionaries) = (program.batch_rows as usize, program.output.dictionaries());
    let scanner = scan_bytes(&footer, scan, batch_rows, dictionaries).map_err(unscannable)?;
    let chunks: usize = groups.iter().map(|group| group.chunks.len()).sum();
    let planned = groups.len() * size_of::<IngestGroup>() + chunks * size_of::<IngestGroupChunk>();
    // A footer row group's rows and where it is, and its chunks.
    let read = groups.len() * (size_of::<u64>() + size_of::<RowGroupAt>())
        + groups.len() * footer.columns.len() * size_of::<Chunk>();
    Ok(scanner + planned + read + skipping_bytes(groups, footer.columns.len()))
}

/// What a rows output holds besides the scanner's, its sink's ([`SINK_BYTES`], and
/// [`parquet_sink_bytes`] of a batch for Parquet) and its room for its columns' views included.
/// Without a top-k: a batch of selected rows, copied and staged until its frames are written,
/// and the room its text starts with, `string_bytes`. The text a batch lends is the footer's
/// to bound only by its pages, many times a batch's, so a batch whose text needs more grows
/// that room by grants before it is copied ([`RowOutput::take`]). With a top-k of `n`: its own
/// structures ([`TopKOp::bytes_for`]), the batch it answers with no rows, and the room its rows
/// start with ([`top_k_room`]). Its rows keep no dictionary, so the scanner lends them
/// (`ScanOutput::dictionaries`), and rows longer than its room grow it by grants.
fn row_output_bytes(rows: &Rows, batch_rows: usize, string_bytes: usize) -> Option<usize> {
    let columns = rows.columns.len();
    let batch = rows_bytes(1, batch_rows, columns)?.checked_add(string_bytes)?;
    let held = match rows.top_k() {
        None => batch,
        Some(top) => {
            let n = usize::try_from(top.n).ok()?;
            TopKOp::bytes_for(n, top.keys.len())?
                .checked_add(rows_bytes(1, 0, columns)?)?
                .checked_add(top_k_room(n, columns)?)?
        }
    };
    let send = match &rows.send {
        RowSend::Parquet { format, .. } => parquet_sink_bytes(*format, batch)?,
        RowSend::Hash { keys, .. } => hash_split_bytes(batch_rows, columns, keys.len())?,
        RowSend::Coordinator | RowSend::Ranges { .. } => 0,
        #[cfg(feature = "kmeans")]
        RowSend::Resident(_) => 0,
    };
    held.checked_add(SINK_BYTES)?
        .checked_add(send)?
        .checked_add(views_bytes(columns))
}

/// What splitting a batch of `batch_rows` rows of `columns` columns by the hash of `keys` of
/// them holds besides the batch ([`RowSink::push`]): its parts, each row's key and hash, the
/// key's numeric parts written (`ROW_HASH_BYTES`). A text key's bytes are its column's, counted
/// in the text copies.
fn hash_split_bytes(batch_rows: usize, columns: usize, keys: usize) -> Option<usize> {
    let key = keys
        .checked_mul(size_of::<u64>())?
        .checked_add(ROW_HASH_BYTES)?;
    rows_bytes(1, batch_rows, columns)?.checked_add(batch_rows.checked_mul(key)?)
}
