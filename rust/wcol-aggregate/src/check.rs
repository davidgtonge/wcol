//! What must hold whenever a step returns, checked after every one in debug builds, so by every
//! test, and by no release build.

use crate::spill::{self, Parts};
use crate::state::{Common, Last, Phase, RebuildWait, ReceiveWait, Source, SpillWait, Then};
use crate::table::{Find, Part};
use crate::{Event, Reducer};

/// What the event of a step grants: read before it.
pub(crate) struct Before {
    /// The bytes the reducer counts as its own once the step returns: what it did, and those.
    counted: usize,
    /// The run whose blocks it grants room to keep, and the bytes then granted for blocks.
    kept: Option<(u64, usize)>,
}

pub(crate) fn before(r: &Reducer, event: Event) -> Before {
    let (mut counted, mut kept) = (counted(&r.common), None);
    if event == Event::Done(r.op) {
        match &r.phase {
            Phase::Receiving {
                wait: ReceiveWait::Grow(_, growth),
                ..
            }
            | Phase::Rebuilding {
                wait: RebuildWait::Grow(growth),
                ..
            }
            | Phase::Folding { growth, .. } => counted += growth.extra,
            Phase::Spilling {
                spill,
                wait: SpillWait::KeepBlocks { extra },
                ..
            } => {
                counted += extra;
                kept = Some((spill.run.id, r.common.spills.blocks.granted + extra));
            }
            _ => {}
        }
    }
    Before { counted, kept }
}

/// Check `r` once a step from `before` returned. A failed reducer's state is given up.
pub(crate) fn after(r: &Reducer, before: Before) {
    let c = &r.common;
    let (unsent, over) = (
        c.input.passed_rows.is_some(),
        "output before the streams ended",
    );
    match &r.phase {
        Phase::Failed(_) => return,
        Phase::Receiving { intake, .. } => {
            assert!(unsent, "{over}");
            assert_eq!(c.resident.table.find(), intake.find(), "how rows are taken");
            let streams = spill::of_streams(&c.setup.config.schema, &c.spills);
            spill::check_parts(&c.spills, streams);
        }
        Phase::Spilling { spill, then, .. } => {
            let parts = Parts::Written(spill.target);
            spill::check_parts(&c.spills, parts);
            if let Then::Receive { .. } = then {
                assert!(unsent, "{over}");
                let streams = spill::of_streams(&c.setup.config.schema, &c.spills);
                assert!(parts == streams, "not the streams' partitions");
            }
            if let Some((_, granted)) = before.kept.filter(|&(run, _)| run == spill.run.id) {
                assert_eq!(c.spills.blocks.granted, granted, "room for blocks counted");
            }
        }
        Phase::Folding { source, .. } => {
            assert!(unsent || !matches!(source, Source::Streams), "{over}");
        }
        Phase::Closing(_) | Phase::Finished => {
            assert!(c.resident.table.is_empty(), "groups left unsent");
            let read = c.owed == Some(0) || !spill::unread(&c.spills);
            assert!(read, "partitions left unread");
            let sends = matches!(r.phase, Phase::Closing(Last::PassedRows));
            assert_eq!(sends, unsent, "passed rows sent twice, or not at all");
        }
        Phase::Rebuilding { .. } => {
            assert_eq!(c.resident.table.find(), Find::ByKey, "a rebuild combines");
        }
        Phase::Sending { .. } => {}
    }
    assert!(
        rows_wait(&r.phase) || !c.decoded.waiting(),
        "decoded rows left unapplied"
    );
    let (order, groups) = (&c.resident.order, c.resident.table.capacity(Part::Groups));
    assert!(
        match r.phase {
            Phase::Spilling { .. } => order.is_empty(),
            _ => order.len() >= groups * spill::ORDER_WORDS,
        },
        "whose is the order"
    );
    assert_eq!(counted(c), before.counted, "bytes counted, not granted");
    let table = r.stats().table.total().allocated;
    assert!(table <= c.resident.held as u64, "the table past its bytes");
    spill::blocks::check(&c.spills.blocks);
}

/// Whether rows of a frame or a block may wait for `phase` to end what it does.
fn rows_wait(phase: &Phase) -> bool {
    match phase {
        Phase::Receiving { wait, .. } => matches!(wait, ReceiveWait::Grow(..)),
        Phase::Rebuilding { wait, .. } => matches!(wait, RebuildWait::Grow(_)),
        Phase::Spilling { then, .. } => matches!(then, Then::Receive { .. } | Then::Rebuild { .. }),
        Phase::Folding { .. }
        | Phase::Sending { .. }
        | Phase::Closing(_)
        | Phase::Finished
        | Phase::Failed(_) => false,
    }
}

/// The bytes the host granted that the reducer counts: the table's, and the blocks'.
fn counted(c: &Common) -> usize {
    c.resident.held + c.spills.blocks.granted
}
