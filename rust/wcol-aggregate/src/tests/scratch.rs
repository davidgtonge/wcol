//! What a step leaves in its scratch buffers is nobody's: with every one of them full of garbage
//! before each step, a reducer asks for the same and outputs the same.

use super::events::{answer, cases, end_frame, frame_of, Case, Host};
use super::*;
use crate::schema::{AggKind, KeyKind};
use crate::spill::{Segments, Writing};
use crate::state::Then;

/// Fill with garbage all that no step may read of the ones before it: the scratch buffers, and
/// what the buffers with an owner hold while it has nothing in them. Each struct is taken apart
/// whole, so that a new buffer must say here which it is.
fn scribble(r: &mut Reducer) {
    let Common {
        decoded,
        resident,
        scratch,
        spills,
        ..
    } = &mut r.common;
    let Scratch {
        take: TakeScratch { ids, held },
        fold: FoldScratch { row: pair, sink },
        output: OutputScratch { row: written, top },
        spill:
            SpillScratch {
                row: record,
                state,
                zipped,
            },
    } = scratch;
    let Group {
        key,
        hash,
        row,
        sketches,
        spare,
    } = held;
    ids.fill(u32::MAX);
    for arena in [sink, sketches, spare] {
        // Its capacity in use: a call that does not clear it first finds no room.
        arena.bytes.fill(0xA5);
        arena.used = arena.bytes.len();
    }
    for bytes in [key, state, zipped] {
        bytes.fill(0xA5);
    }
    *hash = u64::MAX;
    for words in [pair, record, row, written, top] {
        words.fill(0xA5A5_A5A5_A5A5_A5A5);
    }
    if !decoded.waiting() {
        // A slice of garbage, every row of it applied.
        decoded.begin(usize::MAX).unwrap();
        let waiting = decoded.next(|_, out| {
            out.key_offsets.fill(u32::MAX);
            out.hashes.fill(0xA5A5_A5A5_A5A5_A5A5);
            out.states.fill(0xA5A5_A5A5_A5A5_A5A5);
        });
        let waiting = waiting.unwrap();
        let rows = waiting.batch(&[], &[]).hashes.len();
        waiting.applied(rows);
        decoded.begin(0).unwrap();
    }
    // Empty while a spill has it.
    resident.order.fill(u32::MAX);
    let (writes, reads) = match &r.phase {
        Phase::Spilling { then, .. } => (true, matches!(then, Then::Rebuild { .. })),
        Phase::Rebuilding { .. } => (false, true),
        _ => (false, false),
    };
    if !writes {
        let Writing {
            bytes,
            widths,
            segments: Segments { ends, starts },
            order,
        } = &mut spills.writing;
        bytes.fill(0xA5);
        widths.fill(0xA5);
        ends.fill(u32::MAX);
        starts.fill(u64::MAX);
        order.fill(u32::MAX);
    }
    if !reads {
        spills.reading.bytes.fill(0xA5);
        spills.reading.unzipped.fill(0xA5);
        spills.reading.widths.fill(0xA5);
    }
}

/// Run `case` to its end, `before` each step: what the host was asked to do and store and was
/// sent, the last action, and what was counted.
fn run(case: &Case, before: fn(&mut Reducer)) -> (Host, String, String) {
    let (mut r, mut host) = (case.open(), Host::default());
    for _ in 0..10_000 {
        before(&mut r);
        let event = answer(case, &mut host, &mut r);
        before(&mut r);
        let action = format!("{:?}", step(&mut r, event));
        if let Phase::Finished | Phase::Failed(_) = r.phase {
            let stats = r.stats();
            let counted = format!("{:?} {:?} {:?}", stats.table, stats.spill, stats.taken);
            return (host, action, counted);
        }
    }
    panic!("asked for the same again and again")
}

/// Cases of what those of the events leave out: the cuts, which rank groups and folded pairs in
/// scratch; output padded to another schema; an aggregate of no groups over no rows; and one
/// whose sketch fills its table's arena, so is packed again.
fn more_cases() -> Vec<Case> {
    let sum = spec(AggKind::Sum, Agg::SumInt);
    let count = spec(AggKind::CountStar, Agg::Count);
    let numeric = Schema::new(&[KeyKind::Int], vec![count, sum]).unwrap();
    let pairs = Schema::new(
        &[KeyKind::Int; 2],
        vec![spec(AggKind::CountDistinct, Agg::Count), sum],
    )
    .unwrap();
    let ranked = |cut| Limit {
        fetch: Some(7),
        cut,
        ties: vec![0],
        ..Limit::default()
    };
    let emit = Emit {
        schema: Schema::new(&[KeyKind::Int], vec![sum, count, sum]).unwrap(),
        at: vec![1, 2],
    };
    let ungrouped = Schema::new(&[], vec![count, sum]).unwrap();
    let sketch = spec(AggKind::ApproxDistinct, Agg::Sketch);
    let sketched = Schema::new(&[], vec![sketch]).unwrap();
    let shapes = [
        (&ungrouped, Limit::default(), None),
        (&sketched, Limit::default(), None),
        (&numeric, ranked(Cut::Rank(0)), None),
        (&numeric, ranked(Cut::Least), None),
        (&numeric, Limit::default(), Some(emit)),
        (&pairs, ranked(Cut::Rank(0)), None),
    ];
    let mut more = Vec::new();
    for (schema, limit, emit) in shapes {
        for groups in [8, 1_000] {
            let io_bytes = Config::min_io_bytes(schema) + 64;
            let config = Config {
                schema: schema.clone(),
                inputs: 2,
                frame_bytes: MAX_FRAME,
                emit: emit.clone(),
                groups,
                start_groups: 1,
                key_bytes: groups * schema.max_key_bytes(),
                sketch_bytes: Config::min_sketch_bytes(schema),
                io_bytes,
                block_memory: 0,
                limit: limit.clone(),
            };
            let frames = if *schema == ungrouped { 0 } else { 8 };
            let frames = (0..frames).map(|from| frame_of(schema, 30, 13 * from, 200));
            more.push(Case::granted(config, frames.chain([end_frame()]).collect()));
        }
    }
    more
}

#[test]
fn garbage_in_every_scratch_buffer_between_steps_changes_nothing() {
    for (i, case) in cases().into_iter().chain(more_cases()).enumerate() {
        let (clean, garbage) = (run(&case, |_| {}), run(&case, scribble));
        assert_eq!(clean.1, "Finished", "case {i}");
        assert_eq!((&clean.1, &clean.2), (&garbage.1, &garbage.2), "case {i}");
        assert!(clean.0 == garbage.0, "case {i}: other bytes");
    }
}
