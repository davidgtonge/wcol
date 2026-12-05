//! Canonical WCOL execution contract: one [`Operator`] trait and [`OperatorIo`] lifecycle.
//!
//! Host byte ports stay outside this trait. Query operators do not parse WCS frames.

use std::any::Any;

use crate::stream::partials::{
    partial_state_from_batch, partial_state_from_owned_batch, partial_state_to_batch,
    PartialStateWcol,
};
use crate::stream::{OwnedWcolBatch, SelectionMask, WcolBatch, WcolColumn};

/// One message on the logical WCOL stream between operators.
///
/// A source may lend its rows for one route (`'r`) instead of copying them into an
/// [`OwnedWcolBatch`]. Operators read either kind through [`Self::view`] and
/// [`Self::selection`]; one that keeps rows past the route copies them with
/// [`Self::into_owned`]. An operator is `'static`, so the compiler rejects one that keeps a
/// lent item. Partial states are always owned.
#[derive(Clone)]
pub enum WcolStreamItem<'r> {
    /// Rows or a partial state the item owns. Row batches and partial states differ by
    /// [`OwnedWcolBatch::is_partial_batch`].
    Owned(OwnedWcolBatch),
    /// Rows the source lends until the route ends, and the filter's mask.
    Lent {
        rows: WcolBatch<'r>,
        selection: Option<SelectionMask>,
    },
}

impl<'r> WcolStreamItem<'r> {
    pub fn from_row_batch(batch: OwnedWcolBatch) -> Self {
        debug_assert!(batch.is_row_batch());
        Self::Owned(batch)
    }

    pub fn from_partial_state(state: PartialStateWcol) -> Self {
        Self::Owned(partial_state_to_batch(state))
    }

    /// The item's columns, every row: `out` holds an owned batch's column list, and a lent
    /// item's is the source's.
    pub fn view<'s>(&'s self, out: &'s mut Vec<WcolColumn<'s>>) -> WcolBatch<'s> {
        match self {
            Self::Owned(batch) => batch.view_with(out),
            Self::Lent { rows, .. } => *rows,
        }
    }

    /// The rows a filter selected; `None` when every row is.
    pub fn selection(&self) -> Option<&SelectionMask> {
        match self {
            Self::Owned(batch) => batch.selection_mask(),
            Self::Lent { selection, .. } => selection.as_ref(),
        }
    }

    pub fn set_selection(&mut self, mask: SelectionMask) {
        match self {
            Self::Owned(batch) => batch.set_selection_mask(mask),
            Self::Lent { rows, selection } => {
                debug_assert_eq!(mask.rows(), rows.row_count);
                *selection = (!mask.all_selected()).then_some(mask);
            }
        }
    }

    /// The item's rows as an owned batch: an owned item as it is, mask and all, for free; a
    /// lent one copied, its selected rows only.
    pub fn into_owned(self) -> Result<OwnedWcolBatch, String> {
        match self {
            Self::Owned(batch) => Ok(batch),
            Self::Lent { rows, selection } => OwnedWcolBatch::from_view(&rows, selection.as_ref()),
        }
    }

    /// The owned batch, for a reader that only takes one: an error for lent rows.
    pub fn owned(&self) -> Result<&OwnedWcolBatch, String> {
        match self {
            Self::Owned(batch) => Ok(batch),
            Self::Lent { .. } => Err("lent rows where owned rows were expected".to_string()),
        }
    }

    pub fn is_partial_batch(&self) -> bool {
        matches!(self, Self::Owned(batch) if batch.is_partial_batch())
    }

    pub fn try_partial_state(&self) -> Result<PartialStateWcol, String> {
        match self {
            Self::Owned(batch) => partial_state_from_batch(batch),
            Self::Lent { .. } => Err(LENT_NOT_PARTIAL.to_string()),
        }
    }

    /// Take the partial state out of this item without copying its columns.
    pub fn into_partial_state(self) -> Result<PartialStateWcol, String> {
        match self {
            Self::Owned(batch) => partial_state_from_owned_batch(batch),
            Self::Lent { .. } => Err(LENT_NOT_PARTIAL.to_string()),
        }
    }
}

const LENT_NOT_PARTIAL: &str = "lent rows are not a partial state";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamProgress {
    NeedInput,
    HaveOutput,
    Finished,
    Blocked,
    /// Source operator needs host bytes at `offset` (Parquet ReadAt, etc.).
    NeedHostRead {
        ticket: u32,
        source: u16,
        offset: u64,
        length: u32,
    },
}

/// Operator I/O: typed WCOL stream plus optional host byte offer for sources.
pub struct OperatorIo<'a, 'b, 'r> {
    pub input: Option<&'a WcolStreamItem<'r>>,
    /// When set, operators may [`Option::take`] the input item (moves batch without column copy).
    pub input_slot: Option<&'b mut Option<WcolStreamItem<'r>>>,
    pub input_eof: bool,
    pub output: &'b mut Option<WcolStreamItem<'r>>,
    /// When set, source operators may consume a prefix (advanced by the operator).
    pub host_bytes: Option<&'a [u8]>,
    /// Sink operators write encoded bytes into this slice (may be partial per poll).
    pub output_port: Option<&'a mut [u8]>,
    /// Bytes copied into [`Self::output_port`] on the last poll (sinks only).
    pub bytes_written: &'b mut usize,
}

impl<'r> OperatorIo<'_, '_, 'r> {
    pub fn output_slot_free(&self) -> bool {
        self.output.is_none()
    }

    pub fn input_item(&self) -> Option<&WcolStreamItem<'r>> {
        if let Some(item) = self.input {
            return Some(item);
        }
        match &self.input_slot {
            Some(slot) => (*slot).as_ref(),
            None => None,
        }
    }
}

/// Query, source, and sink operators on the logical WCOL stream.
pub trait Operator: Any {
    fn poll(&mut self, io: &mut OperatorIo<'_, '_, '_>) -> Result<StreamProgress, String>;

    fn as_any(&self) -> &dyn Any;

    fn as_any_mut(&mut self) -> &mut dyn Any;
}

#[cfg(test)]
mod tests;
