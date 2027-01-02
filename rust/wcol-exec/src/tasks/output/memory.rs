//! An output stage's floor: what it holds, which a host reserves before its task opens.

use wcol_aggregate::combine::Combiner;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{ErrorClass, WcolError};
use wcol_data::WcolColumn;

use super::combine::{self, ROW_HASH_BYTES};
use super::seen::Seen;
use super::topk::TopKOp;
use super::{top_k_room, OpenError};
use crate::kernels::sort::SORT_ROW_BYTES;
use crate::kernels::window::window_row_bytes;
use crate::program::types::Window;
use crate::tasks::reduce::Unsupported;
use crate::tasks::row_sink::{parquet_sink_bytes, SINK_BYTES};
use crate::tasks::scan::program::{Keep, RowSend, Rows, ScanOutput};
use crate::transport::port_budget::Slots;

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
) -> Result<usize, OpenError> {
    // Its sizes are a valid plan's and its files', so past what `usize` counts is WCOL's
    // limit, not a bug.
    let too_large = || {
        let what = "the output's floor is larger than memory";
        OpenError::Floor(WcolError::new(ErrorClass::Refused, what))
    };
    let rows = match output {
        ScanOutput::Rows(rows) => {
            row_output_bytes(rows, batch_rows, string_bytes).ok_or_else(too_large)?
        }
        ScanOutput::Combine(_) => 0,
    };
    output.combines().iter().try_fold(rows, |sum, combine| {
        let config = combine::config(combine, catalog, slots.output).map_err(OpenError::Combine)?;
        let table = Combiner::bytes_for(&config)
            .map_err(|err| OpenError::Combine(Unsupported::Config(err)))?;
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

/// What a room for column views holds once it has held `columns` views (a task's and
/// a rows output's): kept across batches, so counted in the floor.
pub(crate) fn views_bytes(columns: usize) -> usize {
    columns * size_of::<WcolColumn<'static>>()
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
        RowSend::Hash { .. } => {
            // Its selected rows, each part's list of its own, and their hashes. The batch is its
            // parts, but rows a top-k kept are copied again as they split.
            let listed = size_of::<u32>() + size_of::<usize>() + ROW_HASH_BYTES;
            match rows.top_k() {
                None => batch_rows.checked_mul(listed)?,
                Some(_) => split_bytes(batch_rows, columns, listed)?,
            }
        }
        // Each part's list doubles as it fills, so it has room for at most twice its rows.
        RowSend::Ranges { .. } => split_bytes(batch_rows, columns, 2 * size_of::<usize>())?,
        RowSend::Coordinator => 0,
        #[cfg(feature = "kmeans")]
        RowSend::Resident(_) => 0,
    };
    // A batch is ranked, and that let go, before the rows it keeps are copied.
    let ranked = match &rows.keep {
        Keep::First(window) => ranked_bytes(window, batch_rows)?.checked_add(string_bytes)?,
        Keep::All | Keep::Any(_) | Keep::Top(_) | Keep::Bits(_) => 0,
    };
    let seen = match &rows.keep {
        Keep::Bits(of) => Seen::bytes_for(of)?,
        _ => 0,
    };
    held.checked_add(send)?
        .checked_add(seen)?
        .max(ranked)
        .checked_add(SINK_BYTES)?
        .checked_add(views_bytes(columns))
}

/// What ranking a batch of `batch_rows` rows by `window` holds, besides its keys' text
/// ([`first_rows`]): its keys, one of them twice as its column is gathered, their order and ranks,
/// and the rows ranked and those kept.
///
/// [`first_rows`]: crate::kernels::window::first_rows
fn ranked_bytes(window: &Window, batch_rows: usize) -> Option<usize> {
    let row = SORT_ROW_BYTES + window_row_bytes(window) + 2 * size_of::<usize>();
    let keys = rows_bytes(1, batch_rows, window.inputs().count() + 1)?;
    keys.checked_add(batch_rows.checked_mul(row)?)
}

/// What splitting a batch of `batch_rows` rows of `columns` columns holds besides the batch
/// ([`RowSink::push`](crate::tasks::row_sink::RowSink::push)): its parts, and the lists of
/// their rows, `listed` bytes for each row.
fn split_bytes(batch_rows: usize, columns: usize, listed: usize) -> Option<usize> {
    rows_bytes(1, batch_rows, columns)?.checked_add(batch_rows.checked_mul(listed)?)
}
