//! What a lent batch is built from besides the scanner's: dictionary copies and row ids.

use wcol_data::error::WcolResult;
use wcol_data::{DictRef, DictionaryValues, IntValues, WcolBatch, WcolColumn};
use wcol_parquet::Batch;

use crate::kernels::compute;
use crate::program::row_id::RowPosition;
use crate::tasks::scan::program::scanner::RowGroupAt;

/// What a lent batch is built from besides the scanner's.
pub(super) struct Lending {
    /// Each footer column's catalog id, and where each footer row group is.
    pub(super) columns: Vec<u32>,
    pub(super) row_groups: Vec<RowGroupAt>,
    /// The copies of `row_group`'s dictionaries, by footer column, when the scan copies them
    /// ([`Dictionaries::Copied`]).
    pub(super) copies: Option<Vec<Option<DictionaryValues>>>,
    /// Bytes this scan has copied out of dictionaries.
    pub(super) dict_copied: u64,
    /// Of those, the bytes of `row_group`'s, and the most any row group's took.
    pub(super) dict_held: u64,
    pub(super) dict_held_peak: u64,
    pub(super) row_group: Option<usize>,
    /// Rows of `row_group` lent so far.
    pub(super) rows_lent: u64,
    pub(super) row_ids: Option<RowIds>,
    /// Planned-column roles. Empty: every column is lent.
    pub(super) roles: Vec<wcol_parquet::ColumnRole>,
}

/// The row-id column, allocated for a whole batch at open.
pub(super) struct RowIds {
    pub(super) column: u32,
    pub(super) ids: Vec<i64>,
    pub(super) present: Vec<u8>,
}

/// What `batch`, newly lent, needs besides the scanner's: copies of its row group's
/// dictionaries, when the scan copies them and the row group is new, and its row ids.
pub(super) fn begin(batch: &Batch<'_>, lending: &mut Lending) -> WcolResult<()> {
    let Lending {
        columns,
        row_groups,
        copies,
        dict_copied,
        dict_held,
        dict_held_peak,
        row_group,
        rows_lent,
        row_ids,
        roles,
    } = lending;
    if *row_group != Some(batch.row_group) {
        // Each row group's column has its own dictionary.
        copies.iter_mut().flatten().for_each(|copy| *copy = None);
        *row_group = Some(batch.row_group);
        *rows_lent = 0;
        *dict_held = 0;
    }
    let scope = batch.row_group as u32;
    for (k, copy) in copies.iter_mut().flatten().enumerate() {
        if copy.is_some() || !lent_slot(roles, k) {
            continue;
        }
        if let WcolColumn::DictId { dictionary, .. } = batch.column(k, columns[k], scope) {
            // The scanner clears its row-group arena between steps; kept rows outlive them.
            let kept = dictionary.keep();
            let copied = kept.entries.byte_len() as u64;
            *dict_copied += copied;
            *dict_held += copied;
            *dict_held_peak = (*dict_held_peak).max(*dict_held);
            *copy = Some(kept);
        }
    }
    if let Some(ids) = row_ids.as_mut() {
        let batch_rows = ids.ids.len();
        let out = ids.ids.get_mut(..batch.rows).ok_or_else(|| {
            format!(
                "a batch of {} rows past the scan's {batch_rows}",
                batch.rows
            )
        })?;
        let at = row_groups[batch.row_group];
        let first = RowPosition {
            source: at.source,
            row_group: at.row_group,
            row: *rows_lent,
        };
        compute::row_ids(out, first)?;
    }
    *rows_lent += batch.rows as u64;
    Ok(())
}

/// `batch`'s columns under their catalog ids, over the dictionary copies and the row ids that
/// [`begin`] made for it.
pub(super) fn lend<'s, 'v>(
    batch: Batch<'s>,
    lending: &'s Lending,
    views: &'v mut Vec<WcolColumn<'s>>,
) -> WcolBatch<'v> {
    let Lending {
        columns,
        copies,
        row_ids,
        roles,
        ..
    } = lending;
    // Its place in the scan's footer: files number their row groups alike, and a scope names one
    // row group's dictionaries.
    let scope = batch.row_group as u32;
    views.reserve_exact(columns.len() + usize::from(row_ids.is_some()));
    for (k, &id) in columns.iter().enumerate() {
        if !lent_slot(roles, k) {
            continue;
        }
        let view = batch.column(k, id, scope);
        let copy = copies.as_ref().and_then(|copies| copies[k].as_ref());
        views.push(match (view, copy) {
            (
                WcolColumn::DictId {
                    column, ids, nulls, ..
                },
                Some(copy),
            ) => WcolColumn::DictId {
                column,
                ids,
                nulls,
                dictionary: DictRef::Shared(copy),
            },
            (view, _) => view,
        });
    }
    if let Some(ids) = row_ids {
        views.push(WcolColumn::I64 {
            column: ids.column,
            values: IntValues::I64(&ids.ids[..batch.rows]),
            nulls: &ids.present[..batch.rows],
        });
    }
    let views: &'v [WcolColumn<'s>] = views;
    WcolBatch {
        row_count: batch.rows,
        dict_scope: scope,
        columns: views,
    }
}

pub(super) fn lent_slot(roles: &[wcol_parquet::ColumnRole], k: usize) -> bool {
    roles
        .get(k)
        .copied()
        .unwrap_or(wcol_parquet::ColumnRole::Materialize)
        .materialize()
}
