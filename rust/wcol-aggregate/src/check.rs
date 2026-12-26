//! What must hold whenever a step returns, checked after every one in debug builds, so by every
//! test, and by no release build: what each phase owns, what the reducer counts as held, and
//! which groups the spills hold.

use crate::columns::Widen;
use crate::spill::{self, Fold, Folds, Parts};
use crate::{At, Common, Event, Grown, Growth, Phase, RebuildWait, Reducer, SpillWait, Then};

/// What a step may leave no less than: read before it.
pub(crate) struct Before {
    /// The bytes the reducer counts as its own once the step returns: what it did, and what the
    /// event grants.
    counted: usize,
    /// The run whose blocks the event grants room to keep, and the bytes then granted for blocks.
    kept: Option<(u64, usize)>,
    /// The column the event refuses to widen.
    refused: Option<Widen>,
}

pub(crate) fn before(r: &Reducer, event: Event) -> Before {
    let (growth, done) = (growth(&r.phase), event == Event::Done(r.op));
    let kept = match &r.phase {
        Phase::Spilling {
            spill,
            wait: SpillWait::KeepBlocks { extra },
            ..
        } if done => Some((spill.run.id, *extra)),
        _ => None,
    };
    let table = growth.filter(|_| done).map_or(0, |growth| growth.extra);
    let granted = table + kept.map_or(0, |(_, extra)| extra);
    let refused = match growth.map(|growth| growth.of) {
        Some(Grown::Widen(w)) if event == Event::Refused(r.op) => Some(w),
        _ => None,
    };
    Before {
        counted: counted(&r.common) + granted,
        kept: kept.map(|(run, extra)| (run, r.common.spills.blocks.granted + extra)),
        refused,
    }
}

/// Check `r` once a step from `before` returned. A failed reducer's state is given up.
pub(crate) fn after(r: &Reducer, before: Before) {
    if let Phase::Failed(_) = r.phase {
        return;
    }
    let c = &r.common;
    assert_eq!(counted(c), before.counted, "bytes counted, not granted");
    let table = r.stats().table.total().allocated;
    assert!(table <= c.resident.held as u64, "the table past its bytes");
    if let (Some((run, granted)), Phase::Spilling { spill, .. }) = (before.kept, &r.phase) {
        let same = spill.run.id != run || c.spills.blocks.granted == granted;
        assert!(same, "room for blocks counted as the table's");
    }
    if let Some(w) = before.refused {
        let spilling = match &r.phase {
            Phase::Spilling { spill, .. } => spill.widen.is_some_and(|now| now.column == w.column),
            _ => false,
        };
        let wide = c.resident.table.states().width(w.column) >= w.to;
        assert!(
            spilling || wide,
            "a column refused its width, and forgotten"
        );
    }
    spill::check(&c.spills);
    phase(r);
}

/// The bytes the host granted that the reducer counts: the table's, and the blocks'.
fn counted(c: &Common) -> usize {
    c.resident.held + c.spills.blocks.granted
}

/// The growth of the table that `phase` waits for.
fn growth(phase: &Phase) -> Option<Growth> {
    match phase {
        Phase::Receiving { from, .. } => match from.at {
            At::Growing(_, growth) => Some(growth),
            At::Between | At::Applying(_) => None,
        },
        Phase::Rebuilding { wait, .. } => match wait {
            Some(RebuildWait::Grow(growth)) => Some(*growth),
            Some(RebuildWait::Read(_)) | None => None,
        },
        Phase::Folding { growth, .. } => Some(*growth),
        Phase::Spilling { .. }
        | Phase::Sending { .. }
        | Phase::Closing
        | Phase::Finished
        | Phase::Failed(_) => None,
    }
}

/// What each phase owns.
fn phase(r: &Reducer) {
    let c = &r.common;
    let (groups, unsent) = (c.resident.table.len(), c.input.passed_rows.is_some());
    let pairs = c.setup.config.schema.pairs();
    match &r.phase {
        Phase::Receiving { from, parts } => {
            assert!(unsent, "output before the streams ended");
            spill::check_parts(&c.spills, *parts);
            assert_eq!(matches!(parts, Parts::Written(_)), c.spills.spilled());
            match &from.at {
                At::Between => {}
                At::Growing(frame, _) => {
                    assert!(frame.next < frame.decoded.1, "no row to grow for")
                }
                At::Applying(_) => panic!("stopped between two rows"),
            }
        }
        Phase::Rebuilding { of, parts, wait } => {
            spill::check_parts(&c.spills, *parts);
            check_folds(of.folds, pairs);
            let rows = match wait {
                Some(RebuildWait::Read(read)) => {
                    assert!(
                        read.keep + read.len <= c.ws.read.len(),
                        "a read past its buffer"
                    );
                    false
                }
                Some(RebuildWait::Grow(_)) => true,
                None => panic!("stopped between two rows"),
            };
            assert_eq!(
                of.has_rows(),
                rows,
                "a read with rows, or a growth with none"
            );
        }
        Phase::Spilling { spill, then, wait } => {
            spill::check_parts(&c.spills, Parts::Written(spill.target));
            let run = spill.run;
            match *wait {
                SpillWait::Write { len, groups: some } => {
                    assert!(
                        some > 0 && spill.written + some <= groups,
                        "a write of no groups"
                    );
                    assert!(len <= c.ws.spill.len(), "a write past its buffer");
                }
                SpillWait::KeepBlocks { extra } => {
                    assert!(extra > 0 && spill.written < groups, "room for no block");
                    assert!(
                        !run.refused && run.memory == run.bytes,
                        "a block kept after a write"
                    );
                }
                SpillWait::Seal => {
                    assert_eq!(spill.written, groups, "sealed before it was written");
                    assert!(run.memory < run.bytes, "sealed, with nothing on the host");
                }
            }
            match then {
                Then::Receive { frame, .. } => {
                    assert!(unsent, "output before the streams ended");
                    assert!(frame.next < frame.decoded.1, "no row to spill for");
                }
                Then::Rebuild(of) => {
                    check_folds(of.folds, pairs);
                    assert!(of.has_rows(), "no row to spill for");
                }
                Then::Finish(folds) => {
                    check_folds(*folds, pairs);
                    let folding = pairs && *folds == Folds::WHOLE;
                    assert!(spill.widen.is_none() || folding, "no fold to widen for");
                }
            }
        }
        Phase::Folding { .. } => assert!(pairs && groups > 0, "nothing to fold"),
        Phase::Sending { next, sent } => {
            assert!(
                sent.groups > 0 && next + sent.groups <= groups,
                "a frame of no groups"
            );
        }
        Phase::Closing | Phase::Finished => {
            assert_eq!(groups, 0, "groups left unsent");
            let whole = !spill::unread(&c.spills) || c.owed == 0;
            assert!(whole, "partitions left unread");
            assert!(
                matches!(r.phase, Phase::Closing) || !unsent,
                "passed rows left unsent"
            );
        }
        Phase::Failed(_) => {}
    }
}

/// Only pairs fold, so only theirs go on from one partition to the next.
fn check_folds(folds: Folds, pairs: bool) {
    let parted = folds.ends == Fold::Continues || folds.carried.is_some();
    assert!(pairs || !parted, "groups that fold on");
}
