//! A chunk's rows listed by group, where few groups' rows come in short runs, as a key of two
//! flags gives them. A fold of a run costs more to start than to add a row to, so a run of two
//! or three rows costs several times what its rows do; listed, a group's rows are one run.

use super::{Kept, Runs};

/// Runs an update takes at once, which every input then folds before applying them: each
/// column's loop then runs over a chunk, and the folds and a listing stay on the stack.
pub(crate) const CHUNK: usize = 256;

/// The most groups a listing takes: a chunk then has four runs or more for each to join.
const FEW: usize = CHUNK / 4;

/// The rows a run has, on average, past which a listing costs what it saves.
const SHORT: usize = 8;

/// Room for a chunk's listing.
pub(crate) struct Listing {
    groups: [u32; FEW],
    /// Where each group's rows start in `rows`, and after the last group's, where they end.
    places: [u32; FEW + 2],
    rows: [u32; CHUNK * SHORT],
}

impl Listing {
    pub(crate) fn new() -> Self {
        Self {
            groups: core::array::from_fn(|g| g as u32),
            places: [0; FEW + 2],
            rows: [0; CHUNK * SHORT],
        }
    }

    /// The kept rows of `runs`, at most [`CHUNK`] of them, as a run a group, each group's rows in
    /// the order they came: `None` where folding them as they are is as quick, their groups not
    /// few or their runs not short.
    pub(crate) fn of(&mut self, runs: Runs) -> Option<Runs<'_>> {
        let groups = runs.groups.iter().fold(0, |most, &g| most.max(g)) as usize + 1;
        let (from, to) = (*runs.heads.first()? as usize - runs.start, runs.len());
        if groups > FEW || to - from > runs.groups.len() * SHORT {
            return None;
        }
        // A counting sort: group `g`'s rows are counted at `g + 2`, and summed to where they start
        // at `g + 1`, which putting them moves to where they end, and `g + 1`'s start.
        self.places.fill(0);
        for (g, rows) in runs.each() {
            self.places[g + 2] += runs.kept_count(rows) as u32;
        }
        for g in 0..groups {
            self.places[g + 2] += self.places[g + 1];
        }
        for (g, rows) in runs.each() {
            for row in runs.kept_rows(rows) {
                let at = &mut self.places[g + 1];
                self.rows[*at as usize] = row as u32;
                *at += 1;
            }
        }
        Some(Runs {
            groups: &self.groups[..groups],
            heads: &self.places[..groups],
            kept: Kept::Listed {
                rows: &self.rows,
                from,
                to,
            },
            start: 0,
            end: self.places[groups] as usize,
        })
    }
}
