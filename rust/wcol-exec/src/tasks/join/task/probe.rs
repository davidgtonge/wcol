//! The probe side of the join task: a probe batch's rows paired with the build rows of an equal
//! key, a batch of pairs at a time, sifted and offered to the output.

use std::mem;
use std::ops::Range;

use wcol_data::error::WcolResult;
use wcol_data::mask::{is_set, words_for};
use wcol_data::{emptied_views, OwnedWcolBatch, WcolBatch};

use super::{JoinTask, Joined, Probing, Stage};
use crate::kernels::filter::BatchFilter;
use crate::tasks::join::program::{JoinKind, KeyPair};
use crate::tasks::join::table::{fitting, BuildTable, Keys};
use crate::tasks::output::combine::RowHashes;
use crate::tasks::output::with_computed;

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
    /// Every chain is walked: `row`, if no pair matched it, a LEFT, FULL or ANTI join's.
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
    /// Whether they are pairs of equal keys, for `sift`, not rows of no match.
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
            JoinKind::Left | JoinKind::Full | JoinKind::Anti => Phase::Unmatched { row: 0 },
            JoinKind::Inner | JoinKind::Semi => Phase::Done,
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
    /// offered to the output: pairs of equal keys while chains remain to walk, then a LEFT, FULL
    /// or ANTI join's probe rows of no match, each with the NULL row. The probe is done once both
    /// are.
    pub(super) fn join_next(&mut self) -> WcolResult<()> {
        let Stage::Probing(probing) = &mut self.stage else {
            return Err("a probe with no table".into());
        };
        let Probing {
            table,
            probe: joining,
            ..
        } = &mut **probing;
        let Some(probe) = joining.as_mut() else {
            return Err("a probe with no table".into());
        };
        if probe.joined == probe.pairs.probe.len() {
            let exact = self.residual.is_none();
            let (pairs, phase) = match probe.phase {
                Phase::Pairs { row, at } => {
                    probe.pairs(table, self.kind, exact, (row, at), self.batch_rows)
                }
                Phase::Unmatched { row } => probe.unmatched(row, table.null_row(), self.batch_rows),
                Phase::Done => {
                    *joining = None;
                    return Ok(());
                }
            };
            (probe.pairs, probe.joined, probe.phase) = (pairs, 0, phase);
            if probe.pairs.equal && self.kind == JoinKind::Anti && exact {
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
        let next = [&probe.pairs.probe[from..], &probe.pairs.build[from..]];
        let fits = fitting(&[(&probe_rows, next[0]), (&build_rows, next[1])]);
        let mut rows = OwnedWcolBatch::empty();
        rows.refill_from(&probe_rows, &next[0][..fits])?;
        let mut build = OwnedWcolBatch::empty();
        build.refill_from(&build_rows, &next[1][..fits])?;
        rows.append_columns(build)?;
        probe.joined += fits;
        let to_sift = probe.pairs.equal.then_some(from..from + fits);
        self.offer(rows, to_sift)
    }

    /// Every probe row is joined: a FULL join's next build rows of no match, their probe columns
    /// NULL, then, as any other's, the next rows.
    pub(super) fn finish_probe(&mut self) -> WcolResult<()> {
        let unmatched = match (self.kind, &mut self.stage) {
            (JoinKind::Full, Stage::Probing(probing)) => {
                probing.table.take_unmatched(self.batch_rows)
            }
            _ => Vec::new(),
        };
        let (Stage::Probing(probing), false) = (&self.stage, unmatched.is_empty()) else {
            return self.next_rows();
        };
        let mut nulls = self.no_rows[1].clone();
        nulls.push_null_row()?;
        let mut views = Vec::new();
        let mut rows = OwnedWcolBatch::empty();
        rows.refill_from(&nulls.view_with(&mut views), &vec![0; unmatched.len()])?;
        let mut views = Vec::new();
        let mut build = OwnedWcolBatch::empty();
        build.refill_from(&probing.table.rows().view_with(&mut views), &unmatched)?;
        rows.append_columns(build)?;
        self.offer(rows, None)
    }

    /// Joined `rows` to the output: those `sift` keeps of them, the probe's pairs `to_sift`, or
    /// all of them without, then those the filter keeps.
    fn offer(&mut self, rows: OwnedWcolBatch, to_sift: Option<Range<usize>>) -> WcolResult<()> {
        let Self {
            kind,
            joined,
            stage,
            computing,
            residual,
            filter,
            output,
            views: room,
            ..
        } = self;
        let Joined { rows, kept } = joined.insert(Joined { rows, kept: None });
        let mut views = emptied_views(mem::take(room));
        let view = rows.view_with(&mut views);
        let filled = match computing.as_mut() {
            Some(computing) => computing.fill(&view, None),
            None => Ok(()),
        };
        let offered = filled.and_then(|()| {
            with_computed(&view, computing, |view| {
                let probing = match (to_sift, stage) {
                    (Some(pairs), Stage::Probing(probing)) => Some((pairs, &mut **probing)),
                    _ => None,
                };
                if let Some((
                    pairs,
                    Probing {
                        table,
                        probe: Some(probe),
                        ..
                    },
                )) = probing
                {
                    let pairs = [&probe.pairs.probe[pairs.clone()], &probe.pairs.build[pairs]];
                    let matched = [&mut probe.matched[..], &mut table.matched[..]];
                    *kept = sift(*kind, pairs, residual.as_mut(), matched, view)?;
                }
                match filter {
                    None => output.take(view, kept.as_deref()),
                    Some(filter) => {
                        let selected = filter.select(view, kept.as_deref())?;
                        output.take(view, Some(selected))
                    }
                }
            })
        });
        *room = emptied_views(views);
        offered
    }
}

/// Which of `view`'s rows, each the pair of a `probe` and a `build` row, a join of `kind` keeps
/// (mask words; all without): of those the residual passes, every one (INNER, LEFT, FULL), each
/// probe row's first (SEMI) or none (ANTI). Both rows of a pair it passes are `matched`, the
/// probe batch's and the table's.
fn sift(
    kind: JoinKind,
    [probe, build]: [&[usize]; 2],
    residual: Option<&mut BatchFilter>,
    [matched, build_matched]: [&mut [bool]; 2],
    view: &WcolBatch<'_>,
) -> WcolResult<Option<Vec<u32>>> {
    if kind == JoinKind::Inner && residual.is_none() {
        return Ok(None);
    }
    let passed = match residual {
        Some(residual) => Some(residual.select(view, None)?),
        None => None,
    };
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
    Ok(Some(kept))
}
