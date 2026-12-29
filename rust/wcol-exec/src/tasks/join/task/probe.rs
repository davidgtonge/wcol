//! The probe side of the join task: a probe batch's rows paired with the build rows of an equal
//! key, a batch of pairs at a time, sifted and offered to the output.

use wcol_data::error::WcolResult;
use wcol_data::{OwnedWcolBatch, WcolBatch};

use super::sending::Sift;
use super::{JoinTask, Probing, Stage};
use crate::tasks::join::program::{JoinKind, KeyPair, Side, Sides};
use crate::tasks::join::table::{fitting, BuildTable, Keys};
use crate::tasks::output::combine::RowHashes;

/// A probe batch being joined: each row's key and hash, which rows a pair has matched, and
/// where the join of it stands.
pub(super) struct Probe {
    batch: OwnedWcolBatch,
    keys: Keys,
    /// Each row's hash; `None` for a key that matches nothing.
    hashes: Vec<Option<u64>>,
    matched: Vec<bool>,
    /// The pairs being joined, and how many of them are: a batch of them at a time.
    pairs: Pairs,
    joined: usize,
    /// What comes after them.
    phase: Phase,
}

/// What of a probe batch comes next.
#[derive(Clone, Copy)]
enum Phase {
    /// The pairs of `row`, from chain position `at` on, or from its chain's start.
    Pairs {
        row: usize,
        at: Option<u32>,
    },
    /// Every chain is walked: `row`, if no pair matched it, where the join keeps such rows.
    Unmatched {
        row: usize,
    },
    Done,
}

/// Rows of the probe side, each with one of the table's.
#[derive(Default)]
struct Pairs {
    probe: Vec<usize>,
    build: Vec<usize>,
    /// Whether they are pairs of equal keys, to [`Sift`], not rows of no match.
    equal: bool,
}

impl Probe {
    /// At most `most` pairs of equal keys of `kind`'s join, from `row`'s chain position `at` on,
    /// and what comes after them. Where every pair is a match (`exact`, no residual), one is all
    /// a SEMI or ANTI join needs of a row.
    fn pairs(
        &self,
        table: &BuildTable,
        kind: JoinKind,
        exact: bool,
        (mut row, mut at): (usize, Option<u32>),
        most: usize,
    ) -> (Pairs, Phase) {
        let once = matches!(kind, JoinKind::Semi | JoinKind::Anti);
        let mut pairs = Pairs {
            equal: true,
            ..Pairs::default()
        };
        while row < self.hashes.len() && pairs.probe.len() < most {
            let hash = self.hashes[row].filter(|_| !(once && self.matched[row]));
            let next = hash.and_then(|hash| {
                let from = at.unwrap_or_else(|| table.start(hash));
                table.next_match(from, hash, self.keys.get(row))
            });
            if let Some((build, _)) = next {
                pairs.probe.push(row);
                pairs.build.push(build as usize);
            }
            match next {
                Some((_, after)) if !(once && exact) => at = Some(after),
                _ => (row, at) = (row + 1, None),
            }
        }
        let phase = match kind {
            _ if row < self.hashes.len() => Phase::Pairs { row, at },
            JoinKind::Outer(Side::Probe) | JoinKind::Full | JoinKind::Anti => {
                Phase::Unmatched { row: 0 }
            }
            JoinKind::Outer(Side::Build) | JoinKind::Inner | JoinKind::Semi => Phase::Done,
        };
        (pairs, phase)
    }

    /// At most `most` rows from `row` on that no pair matched, each with `null_row`, and what
    /// comes after them.
    fn unmatched(&self, row: usize, null_row: usize, most: usize) -> (Pairs, Phase) {
        let unmatched = (row..self.matched.len()).filter(|&row| !self.matched[row]);
        let probe: Vec<usize> = unmatched.take(most).collect();
        let phase = match probe.last() {
            Some(last) if probe.len() == most => Phase::Unmatched { row: last + 1 },
            _ => Phase::Done,
        };
        let build = vec![null_row; probe.len()];
        let pairs = Pairs {
            probe,
            build,
            equal: false,
        };
        (pairs, phase)
    }
}

impl Probe {
    /// `batch` to probe by `key`: each row's key and its hash, of `row_hashes`, none for a key
    /// that matches nothing. No probe for no rows.
    pub(super) fn start(
        key: &[KeyPair],
        row_hashes: &mut RowHashes,
        batch: OwnedWcolBatch,
    ) -> WcolResult<Option<Self>> {
        if batch.row_count() == 0 {
            return Ok(None);
        }
        let (keys, hashes) = {
            let mut views = Vec::new();
            let view = batch.view_with(&mut views);
            let parts = key.iter().map(|pair| (pair.probe, pair.null_safe));
            let keys = Keys::new(&view, parts)?;
            let rows: Vec<u32> = (0..view.row_count as u32)
                .filter(|&row| keys.present[row as usize])
                .collect();
            let mut hashes = vec![None; view.row_count];
            for (&row, &hash) in rows.iter().zip(row_hashes.hash(&view, &rows)?) {
                hashes[row as usize] = Some(hash);
            }
            (keys, hashes)
        };
        Ok(Some(Self {
            matched: vec![false; batch.row_count()],
            batch,
            keys,
            hashes,
            pairs: Pairs::default(),
            joined: 0,
            phase: Phase::Pairs { row: 0, at: None },
        }))
    }
}

impl JoinTask {
    /// The probe's next batch of at most `batch_rows` rows, and as many as [`fitting`] says,
    /// offered to the output: pairs of equal keys while chains remain to walk, then, where the
    /// join keeps them, the probe rows of no match, each with the NULL row. The probe is done once
    /// both are.
    pub(super) fn join_next(&mut self) -> WcolResult<()> {
        let Self {
            kind,
            batch_rows,
            stage: Stage::Probing(probing),
            sending,
            ..
        } = self
        else {
            return Err("a probe with no table".into());
        };
        let (kind, batch_rows) = (*kind, *batch_rows);
        let Probing {
            table,
            probe: joining,
            ..
        } = &mut **probing;
        let Some(probe) = joining.as_mut() else {
            return Err("a probe with no table".into());
        };
        if probe.joined == probe.pairs.probe.len() {
            let exact = sending.residual.is_none();
            let (pairs, phase) = match probe.phase {
                Phase::Pairs { row, at } => probe.pairs(table, kind, exact, (row, at), batch_rows),
                Phase::Unmatched { row } => probe.unmatched(row, table.null_row(), batch_rows),
                Phase::Done => {
                    *joining = None;
                    return Ok(());
                }
            };
            (probe.pairs, probe.joined, probe.phase) = (pairs, 0, phase);
            if probe.pairs.equal && kind == JoinKind::Anti && exact {
                // Nothing of a pair is sent: that it exists is all.
                for &row in &probe.pairs.probe {
                    probe.matched[row] = true;
                }
                probe.joined = probe.pairs.probe.len();
                return Ok(());
            }
            if probe.pairs.probe.is_empty() {
                return Ok(());
            }
        }
        let (mut probe_views, mut build_views) = (Vec::new(), Vec::new());
        let probe_rows = probe.batch.view_with(&mut probe_views);
        let build_rows = table.rows().view_with(&mut build_views);
        let from = probe.joined;
        let next = Sides {
            build: &probe.pairs.build[from..],
            probe: &probe.pairs.probe[from..],
        };
        let fits = fitting(&[(&probe_rows, next.probe), (&build_rows, next.build)]);
        let pairs = Sides {
            build: &next.build[..fits],
            probe: &next.probe[..fits],
        };
        let mut rows = OwnedWcolBatch::empty();
        rows.refill_from(&probe_rows, pairs.probe)?;
        let mut build = OwnedWcolBatch::empty();
        build.refill_from(&build_rows, pairs.build)?;
        rows.append_columns(build)?;
        probe.joined += fits;
        let sift = probe.pairs.equal.then_some(Sift {
            kind,
            pairs,
            matched: Sides {
                build: &mut table.matched,
                probe: &mut probe.matched,
            },
        });
        sending.offer(rows, sift)
    }

    /// Every probe row is joined: the next build rows of no match, where the join keeps them, then
    /// the next rows.
    pub(super) fn finish_probe(&mut self) -> WcolResult<()> {
        let Stage::Probing(probing) = &mut self.stage else {
            return Err("a probe with no table".into());
        };
        let unmatched = match self.kind.keeps_build() {
            true => probing.table.take_unmatched(self.batch_rows),
            false => Vec::new(),
        };
        if unmatched.is_empty() {
            return self.next_rows();
        }
        let mut views = Vec::new();
        let build = probing.table.rows().view_with(&mut views);
        self.sending
            .offer(alone(&self.no_rows.probe, &build, &unmatched)?, None)
    }

    /// Offer the next of the build rows known to match nothing as they came: whether one was left.
    pub(super) fn send_unmatched(&mut self) -> WcolResult<bool> {
        let Some((rows, from)) = self.unmatched.front_mut() else {
            return Ok(false);
        };
        let mut views = Vec::new();
        let view = rows.view_with(&mut views);
        let mut next: Vec<usize> = (*from..view.row_count).take(self.batch_rows).collect();
        next.truncate(fitting(&[(&view, &next)]));
        let joined = alone(&self.no_rows.probe, &view, &next)?;
        *from += next.len();
        if *from == view.row_count {
            self.unmatched.pop_front();
        }
        self.sending.offer(joined, None)?;
        Ok(true)
    }
}

/// Build rows `which` of `build`, joined to no row: the columns of `no_probe_rows` are NULL.
fn alone(
    no_probe_rows: &OwnedWcolBatch,
    build: &WcolBatch<'_>,
    which: &[usize],
) -> WcolResult<OwnedWcolBatch> {
    let mut null_row = no_probe_rows.clone();
    null_row.push_null_row();
    let mut views = Vec::new();
    let mut rows = OwnedWcolBatch::empty();
    rows.refill_from(&null_row.view_with(&mut views), &vec![0; which.len()])?;
    let mut kept = OwnedWcolBatch::empty();
    kept.refill_from(build, which)?;
    rows.append_columns(kept)?;
    Ok(rows)
}
