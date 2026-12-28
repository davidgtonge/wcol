mod events;
mod scratch;

use super::*;
use crate::agg::Agg;
use crate::grow::{give_back, most, next_size, old_buffer, refused};
use crate::schema::{AggKind, KeyKind};
use crate::state::{Grown, Source};
use crate::stream::MAX_FRAME;
use crate::table::TableSize;
use crate::testutil::spec;

/// Walks each part's growth from its opening size to the config's: every step's old
/// buffer, beside the table at full size, fits in `bytes_for`.
#[test]
fn every_growth_fits_in_bytes_for_beside_the_full_table() {
    let sketched = Schema::new(
        &[KeyKind::String],
        vec![spec(AggKind::ApproxDistinct, Agg::Sketch)],
    )
    .unwrap();
    // Keys alone: no row words, so a group's largest buffer is its hash.
    let keys_only = Schema::new(&[KeyKind::String], Vec::new()).unwrap();
    let mut walked = 0;
    for schema in [sketched, keys_only] {
        let (key, sketch) = (schema.max_key_bytes(), schema.max_sketch_bytes());
        for groups in [1usize, 2, 3, 7, 100, 1000, 4097] {
            for start in [
                1,
                2,
                groups / 3,
                groups / 2,
                groups.div_ceil(2),
                groups / 2 + 1,
                groups,
            ] {
                for arena in [1, 3, groups] {
                    let config = Config {
                        schema: schema.clone(),
                        inputs: 1,
                        frame_bytes: MAX_FRAME,
                        emit: None,
                        groups,
                        start_groups: start.clamp(1, groups),
                        key_bytes: key * arena,
                        sketch_bytes: 2 * sketch * arena,
                        io_bytes: Config::min_io_bytes(&schema),
                        block_memory: 0,
                        limit: Limit::default(),
                    };
                    let full = Config {
                        start_groups: groups,
                        ..config.clone()
                    };
                    let (bytes, full) = (
                        Reducer::bytes_for(&config).unwrap(),
                        Reducer::bytes_for(&full).unwrap(),
                    );
                    let rw = dims(&config).unwrap().row_words;
                    let opening = opening(&config, &config.schema);
                    for (part, open) in [Part::Groups, Part::Keys, Part::Sketches]
                        .map(|part| (part, opening.of(part)))
                    {
                        let (mut have, most) = (open, most(&config, part));
                        while have < most {
                            let old = old_buffer(part, have, rw, config.schema.packing()).unwrap();
                            assert!(
                                full + old <= bytes,
                                "{part:?} from {have} of {most}, opened at {open}"
                            );
                            have = next_size(part, have, most);
                            walked += 1;
                        }
                        assert_eq!(have, most);
                    }
                }
            }
        }
    }
    assert!(walked > 200);
}

/// The fewest groups that make a table grow need the index the growth builds, whatever the
/// budget: the index follows the groups, not the size the budget allows.
#[test]
fn groups_grow_through_sizes_that_fill_their_index() {
    for most in [
        5_000_usize,
        786_432,
        855_119,
        1_710_238,
        3_420_476,
        100_000_000,
    ] {
        let mut have = 4096.min(most.div_ceil(2));
        while have < most {
            let to = next_size(Part::Groups, have, most);
            assert!(to > have && to <= most, "{have} to {to} of {most}");
            if to < most {
                assert_eq!(
                    table::slot_count(have + 1),
                    table::slot_count(to),
                    "{have} to {to} of {most}"
                );
            }
            have = to;
        }
    }
}

/// A key arena past half the most a canonical key's offset reaches cannot double: it grows
/// to the largest arena the table can hold, not to a size it cannot represent, which would
/// fail the job rather than spill. Only the arena's capacity is reserved, never touched.
#[cfg(target_pointer_width = "64")]
#[test]
fn a_key_arena_that_cannot_double_grows_to_the_largest_it_can() {
    let schema = Schema::new(&[KeyKind::String], Vec::new()).unwrap();
    let key_bytes = (u32::MAX as usize).div_ceil(2) + 1;
    let config = Config {
        schema: schema.clone(),
        inputs: 1,
        frame_bytes: MAX_FRAME,
        emit: None,
        groups: 2,
        start_groups: 2,
        key_bytes,
        sketch_bytes: 0,
        io_bytes: Config::min_io_bytes(&schema),
        // Room past the config's size, so the arena would double before the first spill.
        block_memory: 8 * key_bytes,
        limit: Limit::default(),
    };
    let r = Reducer::new(config).unwrap().common;
    assert_eq!(r.resident.table.capacity(Part::Keys), key_bytes);
    let grown = grow::growth(&r, Source::Streams, Part::Keys).unwrap();
    let Some(Grown::Table { part, to }) = grown.map(|growth| growth.of) else {
        panic!("not the table's growth");
    };
    assert!(matches!(part, Part::Keys));
    assert_eq!(to, u32::MAX as usize);
}

/// A table that holds more groups than its config plans, as one does past its first spill when
/// its columns are narrow, grows no further: the size it would step to is below its own.
#[test]
fn a_table_past_its_planned_groups_grows_no_further() {
    let schema = Schema::new(&[KeyKind::Int], vec![spec(AggKind::Sum, Agg::SumInt)]).unwrap();
    let config = Config {
        schema: schema.clone(),
        inputs: 1,
        frame_bytes: MAX_FRAME,
        emit: None,
        groups: 2,
        start_groups: 2,
        key_bytes: 2 * schema.max_key_bytes(),
        sketch_bytes: 0,
        io_bytes: Config::min_io_bytes(&schema),
        block_memory: 0,
        limit: Limit::default(),
    };
    let mut r = Reducer::new(config).unwrap().common;
    table::grow(&mut r.resident.table, Part::Groups, 1_000).unwrap();
    let growth = grow::growth(&r, Source::Streams, Part::Groups).unwrap();
    assert!(growth.is_none());
}

/// The receiving reducer's first spill finds its table past the config's size, every column
/// at its widest: the config's arenas at those widths leave too little for even the opening
/// groups, so the table reopens at its opening size, which the floor holds at any widths.
/// What it held past the config's size goes to the blocks either way.
#[test]
fn a_first_spill_at_the_widest_widths_reopens_the_table_at_its_opening_size() {
    let schema = Schema::new(&[KeyKind::String], vec![spec(AggKind::Sum, Agg::SumInt); 4]).unwrap();
    let config = Config {
        schema: schema.clone(),
        inputs: 1,
        frame_bytes: MAX_FRAME,
        emit: None,
        groups: 2,
        start_groups: 1,
        key_bytes: 4 * schema.max_key_bytes(),
        sketch_bytes: 0,
        io_bytes: Config::min_io_bytes(&schema),
        block_memory: 1 << 20,
        limit: Limit::default(),
    };
    let mut r = Reducer::new(config).unwrap().common;
    let TableSize {
        groups,
        key_bytes: keys,
        ..
    } = r.setup.config.table();
    let widest = (schema.columns(), Widths::Widest);
    let double = TableSize {
        groups: 2 * groups,
        key_bytes: keys,
        sketch_bytes: 0,
    };
    r.resident.table = GroupTable::new(double, widest, schema.packing()).unwrap();
    let past = 1_000;
    r.resident.held = r.setup.dims.most_held + past;
    give_back(&r.setup, &mut r.resident, &mut r.spills.blocks).unwrap();
    assert_eq!(
        (r.resident.held, r.spills.blocks.granted),
        (r.setup.dims.most_held, past)
    );
    let opening = opening(&r.setup.config, &schema);
    let sizes = [Part::Groups, Part::Keys, Part::Sketches].map(|p| r.resident.table.capacity(p));
    assert_eq!(
        sizes,
        [opening.groups, opening.key_bytes, opening.sketch_bytes]
    );
    assert!(
        opening.key_bytes < keys,
        "the floor holds the opening arena, not the config's"
    );
}

/// Only the allocator's refusal is memory running out, which another attempt may not: a part
/// of the table whose size no `usize` counts was summed before it grew, so it is a bug.
#[test]
fn a_table_that_cannot_grow_is_out_of_memory_only_when_the_allocator_refused() {
    assert_eq!(refused(ConfigError::OutOfMemory), Error::OutOfMemory);
    for error in [ConfigError::TooLarge, ConfigError::Invalid(Invalid::Groups)] {
        assert!(matches!(refused(error), Error::Internal(_)), "{error:?}");
    }
}
