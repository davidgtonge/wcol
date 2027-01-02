//! A scan task's floor: everything it holds, which a host reserves before it opens.

use wcol_parquet::footer::Chunk;
use wcol_predicate::Predicate;

use super::fusion::split_fusion;
use super::{computed_after_filter, computed_limits, early_and_late, ScanTaskError};
use crate::kernels::compute::Computing;
use crate::program::types::ClaimUnit;
use crate::tasks::output::{output_bytes, views_bytes, TaskFilter};
#[cfg(feature = "csv")]
use crate::tasks::scan::csv::CsvScan;
#[cfg(feature = "native")]
use crate::tasks::scan::held::HeldScan;
use crate::tasks::scan::program::absent::pages_bytes;
use crate::tasks::scan::program::ingest::{IngestGroup, IngestGroupChunk};
use crate::tasks::scan::program::scanner::{scan_bytes, RowGroupAt};
use crate::tasks::scan::program::{predicates_bytes, RowGroups, ScanInput, ScanProgram};
use crate::tasks::scan::source::skipping_bytes;
#[cfg(feature = "vortex")]
use crate::tasks::scan::vortex::VortexScan;
use crate::transport::port_budget::Slots;

/// Everything a scan of `program` holds, the floor a host reserves, with its pool's `outputs`
/// slots: its source ([`source_bytes`]) and its room for a batch's column views
/// ([`views_bytes`]); its predicates', fused and residual
/// ([`filters_bytes`]); its output stage's ([`output_bytes`]); and the decoded program itself,
/// held while the task opens ([`ScanProgram::heap_bytes`]).
pub fn task_bytes(
    program: &ScanProgram,
    slots: Slots,
    outputs: usize,
) -> Result<usize, ScanTaskError> {
    let too_large = || ScanTaskError::past_memory("the scan's floor is larger than memory");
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
    )
    .map_err(ScanTaskError::output)?;
    slots
        .output
        .checked_mul(outputs)
        .and_then(|slots| slots.checked_add(scanner)?.checked_add(output))
        .ok_or_else(too_large)
}

/// What a scan's computed columns besides its row ids hold ([`Computing::bytes_for`]), and
/// its room for a batch's views with them, besides the `lent` it reads.
fn computed_bytes(program: &ScanProgram, lent: usize) -> usize {
    let after = computed_after_filter(program);
    if after.is_empty() {
        return 0;
    }
    let held = Computing::bytes_for(&after, &program.catalog, computed_limits(program));
    held.saturating_add(views_bytes(lent + after.len()))
}

/// What a scan's predicates hold ([`split_fusion`]): those its scanner fuses
/// ([`fused_bytes`]), and those it does not on its residual filters, each as a `CASE`'s does
/// ([`TaskFilter::bytes_for`]): its mask, a byte for each entry of the dictionary each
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
        .map(|predicates| TaskFilter::bytes_for(predicates, batch_rows, entries))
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

/// What a scan holds of its source as it runs: a unit's groups or splits, by claim unit, and
/// what its reader holds ([`parquet_bytes`], `bytes_for` of any other).
fn source_bytes(program: &ScanProgram) -> Result<usize, ScanTaskError> {
    let units = &program.source.claim_units;
    let grouped: usize = units.iter().map(|unit| unit.members.len()).sum();
    let claims = units.len() * size_of::<ClaimUnit>() + grouped * size_of::<u32>();
    let read = match &program.source.input {
        ScanInput::Parquet(parquet) => parquet_bytes(program, parquet)?,
        #[cfg(feature = "csv")]
        ScanInput::Csv(csv) => CsvScan::bytes_for(csv, program.batch_rows as usize),
        #[cfg(feature = "native")]
        ScanInput::Held(held) => HeldScan::bytes_for(held, program.batch_rows as usize),
        #[cfg(feature = "vortex")]
        ScanInput::Vortex(vortex) => VortexScan::bytes_for(vortex, program.batch_rows as usize),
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
    let footer = program.footer().map_err(ScanTaskError::open)?;
    let RowGroups { groups, scan } = parquet;
    let (batch_rows, dictionaries) = (program.batch_rows as usize, program.output.dictionaries());
    let scanner =
        scan_bytes(&footer, scan, batch_rows, dictionaries).map_err(ScanTaskError::open)?;
    let columns = footer.columns.len();
    Ok(scanner + listed_bytes(groups, columns) + skipping_bytes(groups, columns))
}

/// What a scan of `columns` columns holds of its list of row groups, besides its decoded program:
/// each group's chunks as planned and as its footer's, and the pages of those its file lacks.
pub fn listed_bytes(groups: &[IngestGroup], columns: usize) -> usize {
    let chunks: usize = groups.iter().map(|group| group.chunks.len()).sum();
    let planned = size_of_val(groups) + chunks * size_of::<IngestGroupChunk>();
    // A footer row group's rows and where it is, and its chunks.
    let read = groups.len() * (size_of::<u64>() + size_of::<RowGroupAt>())
        + groups.len() * columns * size_of::<Chunk>();
    planned + read + pages_bytes(groups)
}
