//! What the join task does with its joined rows: sifts them, computes over them, filters them
//! and lends them to its output stage.

use std::mem;

use wcol_data::error::WcolResult;
use wcol_data::mask::{is_set, words_for};
use wcol_data::{emptied_views, OwnedWcolBatch, WcolColumn};

use crate::kernels::compute::Computing;
use crate::kernels::filter::BatchFilter;
use crate::tasks::join::program::JoinKind;
use crate::tasks::output::{
    compute_and_filter, with_computed, with_computed_again, Output, Written,
};

pub(super) struct Sending {
    /// The batch lent to the output, from its offer until the output has taken it all and sent
    /// what it reads of it, whatever the stage: the output may hold a part's last batch while
    /// the next part's rows are read.
    lent: Option<Joined>,
    computing: Option<Box<Computing>>,
    pub(super) residual: Option<BatchFilter>,
    filter: Option<BatchFilter>,
    pub(super) output: Output,
    /// Room for a joined batch's column views, kept across batches.
    views: Vec<WcolColumn<'static>>,
}

/// A batch of joined rows, and which of them the output takes (mask words; all without).
struct Joined {
    rows: OwnedWcolBatch,
    kept: Option<Vec<u32>>,
}

/// Joined rows that are pairs of equal keys, to sift by the join's `kind` and its residual.
pub(super) struct Sift<'a> {
    pub(super) kind: JoinKind,
    /// Each joined row's probe row and build row.
    pub(super) pairs: [&'a [usize]; 2],
    /// Which rows of the probe batch and of the table a pair has matched.
    pub(super) matched: [&'a mut [bool]; 2],
}

impl Sending {
    pub(super) fn new(
        output: Output,
        computing: Option<Box<Computing>>,
        residual: Option<BatchFilter>,
        filter: Option<BatchFilter>,
    ) -> Self {
        Self {
            lent: None,
            computing,
            residual,
            filter,
            output,
            views: Vec::new(),
        }
    }

    /// Joined `rows` to the output: those `sift` keeps of them, or all of them without, then
    /// those the filter keeps.
    pub(super) fn offer(&mut self, rows: OwnedWcolBatch, sift: Option<Sift<'_>>) -> WcolResult<()> {
        let Self {
            lent,
            computing,
            residual,
            filter,
            output,
            views: room,
        } = self;
        let Joined { rows, kept } = lent.insert(Joined { rows, kept: None });
        let mut views = emptied_views(mem::take(room));
        let view = rows.view_with(&mut views);
        let offer = || {
            // Rows of no match have no pair for the residual to test, though columns it does.
            let residual = residual.as_mut().filter(|_| sift.is_some());
            let passed = compute_and_filter(&view, computing, 0, residual, None)?;
            if let Some(sift) = sift {
                *kept = sift.kept(passed);
            }
            let selected =
                compute_and_filter(&view, computing, 1, filter.as_mut(), kept.as_deref())?;
            with_computed(&view, computing, selected, |view| {
                output.take(view, selected)
            })
        };
        let offered = offer();
        *room = emptied_views(views);
        offered
    }

    /// No port waits for the output's bytes: lend it the batch it stopped in again, by the same
    /// mask, or let go of the batch it is done with. Whether it went on.
    pub(super) fn go_on(&mut self) -> WcolResult<bool> {
        let Self {
            lent,
            computing,
            filter,
            output,
            views: room,
            ..
        } = self;
        if !output.holding() {
            *lent = None;
            return Ok(false);
        }
        let Joined { rows, kept } = lent.as_ref().ok_or("no joined batch to go on in")?;
        let mut views = emptied_views(mem::take(room));
        let view = rows.view_with(&mut views);
        let mask = match filter {
            Some(filter) => Some(filter.mask()),
            None => kept.as_deref(),
        };
        let resumed = with_computed_again(&view, computing, |view| output.resume(view, mask));
        *room = emptied_views(views);
        resumed.map(|()| true)
    }

    /// Write what waits for `port` into `out`: a combine's forwarded rows are read where they
    /// lie in the lent batch.
    pub(super) fn write(&mut self, port: u32, out: &mut [u8]) -> WcolResult<Written> {
        let Self {
            output,
            lent,
            computing,
            views: room,
            ..
        } = self;
        let mut views = emptied_views(mem::take(room));
        let written = match (output.needs_rows(port), lent.as_ref()) {
            (true, Some(joined)) => {
                let view = joined.rows.view_with(&mut views);
                with_computed_again(&view, computing, |view| output.write(port, out, Some(view)))
            }
            _ => output.write(port, out, None),
        };
        *room = emptied_views(views);
        written
    }
}

impl Sift<'_> {
    /// Which of the pairs the join keeps (mask words; all without): of those `passed`, which the
    /// residual did (all without one), every one (INNER, LEFT, FULL), each probe row's first
    /// (SEMI) or none (ANTI). Both rows of a pair it passed are matched.
    fn kept(self, passed: Option<&[u32]>) -> Option<Vec<u32>> {
        let Self {
            kind,
            pairs: [probe, build],
            matched: [matched, build_matched],
        } = self;
        if kind == JoinKind::Inner && passed.is_none() {
            return None;
        }
        let mut kept = vec![0u32; words_for(probe.len())];
        for (pair, (&row, &build)) in probe.iter().zip(build).enumerate() {
            if passed.is_some_and(|passed| !is_set(passed, pair)) {
                continue;
            }
            let keep = match kind {
                JoinKind::Inner | JoinKind::Left | JoinKind::Full => true,
                JoinKind::Semi => !matched[row],
                JoinKind::Anti => false,
            };
            matched[row] = true;
            build_matched[build] = true;
            if keep {
                kept[pair / 32] |= 1 << (pair % 32);
            }
        }
        Some(kept)
    }
}
