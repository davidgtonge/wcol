//! The bytes a reducer of a config holds, and the sizes derived once from the config.

use crate::checked::{add, mul, vec_with};
use crate::columns::Widths;
use crate::grow::{half, most, old_buffer, opening, ORDER_BYTES};
use crate::schema::{Keys, Schema};
use crate::state::{group_sizes, Dims, Rank};
use crate::stream::{StreamState, HEADER_BYTES, MAX_FRAME, MAX_PAYLOAD};
use crate::table::{self, Part, TableSize};
use crate::{agg, frame, run, spill, Config, ConfigError, Cut, Emit, Invalid, Reducer};

/// The old buffer a growth or a widening holds beside its new one, at its largest. Buffers
/// grow one at a time, each from at most [`half`] its part's size, so a growth's is the
/// largest buffer of a part that grows, at that size, their order included;
/// the index is freed before its new one is allocated. A widening holds the column it widens,
/// at most the config's groups at the width it widens from.
pub(super) fn growth_bytes(config: &Config) -> Result<usize, ConfigError> {
    let (s, opening) = (&config.schema, opening(config, &config.schema));
    let widest = s.columns().largest(Widths::Widest);
    let widening = mul(config.groups, s.columns().widened_from())?;
    [Part::Groups, Part::Keys, Part::Sketches]
        .into_iter()
        .filter(|&part| opening.of(part) < most(config, part))
        .try_fold(widening, |largest, part| {
            let from = half(most(config, part));
            Ok(largest.max(old_buffer(part, from, widest, s.packing())?))
        })
}

/// The bytes the table and its order hold at `table`, a group's states `state_bytes`. Fails as
/// [`table::bytes_for`] does, and past [`Schema::most_groups`].
pub(super) fn held(
    config: &Config,
    table: TableSize,
    state_bytes: usize,
) -> Result<usize, ConfigError> {
    if table.groups > config.schema.most_groups() {
        return Err(ConfigError::Invalid(Invalid::Groups));
    }
    let bytes = table::bytes_for(table, state_bytes, config.schema.packing())?;
    add(bytes, mul(table.groups, ORDER_BYTES)?)
}

/// The most bytes the table and its order hold: the config's size with every column of its
/// states at its narrowest, or the floor's ([`floor_held`]), whichever is more. A table whose
/// columns widen holds fewer groups: what it holds is bounded in bytes, not in groups.
fn most_held(config: &Config) -> Result<usize, ConfigError> {
    let narrowest = config.schema.columns().group_bytes(Widths::Narrowest);
    Ok(held(config, config.table(), narrowest)?.max(floor_held(config)?))
}

/// The bytes the floor holds for the table and its order: the table at its opening size with
/// every column at its widest, so it holds a row at any widths.
pub(super) fn floor_held(config: &Config) -> Result<usize, ConfigError> {
    let widest = config.schema.columns().group_bytes(Widths::Widest);
    held(config, opening(config, &config.schema), widest)
}

/// The bytes a reducer of `config`, whose derived sizes are `d`, holds with `held` bytes of
/// its table and its order ([`held`]) and `growth` bytes of a growing part's old buffer: the
/// total of every buffer at its largest, each counted where it is allocated.
pub(super) fn bytes(
    config: &Config,
    d: &Dims,
    held: usize,
    growth: usize,
) -> Result<usize, ConfigError> {
    let s = &config.schema;
    let parts = [
        (config.inputs, size_of::<StreamState>()),
        (1, held),
        (1, s.columns().heap_bytes()),
        // A decoded slice's key offsets, hashes, groups and rows, and a fold's held states.
        (add(d.frame_rows, 1)?, size_of::<u32>()),
        (d.frame_rows, size_of::<u64>()),
        (d.frame_rows, size_of::<u32>()),
        (mul(d.frame_rows, d.row_words)?, 8),
        (1, d.sink_sketches),
        // A row to fold, a row to spill, a run header's columns, a row to output and `written_at`.
        (d.fold_words, 8),
        (2, mul(d.row_words, 8)?),
        (config.written().row_words(), size_of::<u64>()),
        (s.output().aggs().len(), size_of::<usize>()),
        (1, group_bytes(Some(held_key(d)), s)?),
        (1, group_bytes(d.folded_key, s)?),
        (1, Reducer::spill_bytes(config)?),
        // The widths of the spill block's columns and the read buffer's.
        (2, s.columns().columns()),
        (d.rank.map_or(0, |rank| rank.keep), size_of::<u64>()),
        (1, growth),
    ];
    let total = parts
        .iter()
        .try_fold(0, |sum, &(n, unit)| add(sum, mul(n, unit)?))?;
    if total > isize::MAX as usize {
        return Err(ConfigError::TooLarge);
    }
    Ok(total)
}

/// The held group's key bytes: a stored key, or a rank's kept folded one.
pub(super) fn held_key(d: &Dims) -> usize {
    d.max_key.max(d.folded_key.unwrap_or(0))
}

/// Bytes [`Group::new`] allocates.
///
/// [`Group::new`]: crate::state::Group::new
fn group_bytes(key: Option<usize>, schema: &Schema) -> Result<usize, ConfigError> {
    let (key, words, sketches) = group_sizes(key, schema);
    add(add(key, mul(words, 8)?)?, mul(sketches, 2)?)
}

/// The sizes derived from the config, once it passes its checks ([`check`]).
pub(super) fn dims(config: &Config) -> Result<Dims, ConfigError> {
    check(config).map_err(ConfigError::Invalid)?;
    let (s, limit) = (&config.schema, &config.limit);
    let payload = config.frame_bytes - HEADER_BYTES;
    // Counts past `u32` saturate: this goes in the frames' headers, and decides nothing.
    let label = frame::Label {
        limit: limit
            .fetch
            .map_or(u32::MAX, |n| u32::try_from(n).unwrap_or(u32::MAX)),
        offset: u32::try_from(limit.skip).unwrap_or(u32::MAX),
        ranked: matches!(limit.cut, Cut::Rank(_)),
    };
    // Only a LIMIT the label can say cuts, to `skip + fetch` groups by the limit's own counts: from
    // the label's, an OFFSET past `u32` would keep too few. A rank does not cut to none.
    let keep = limit
        .fetch
        .filter(|&n| n < u64::from(u32::MAX))
        .map(|n| limit.skip.saturating_add(n));
    let rank = match (limit.cut, keep) {
        (Cut::Rank(_) | Cut::Least, Some(keep)) => {
            let word = match limit.cut {
                Cut::Rank(agg) => Some(agg::row_words(&s.aggs()[..agg])),
                _ => None,
            };
            let keep = usize::try_from(keep).map_err(|_| ConfigError::TooLarge)?;
            (keep > 0).then_some(Rank { word, keep })
        }
        _ => None,
    };
    let any = keep.filter(|_| limit.cut == Cut::Any);
    let (label, folded_key) = match s.keys() {
        Keys::Groups(_) => (label, None),
        // Folded COUNT(DISTINCT)s are stamped with no limit or offset: a group's values
        // may be spread over reducers, each sending its own count for the finalizer to sum.
        Keys::Pairs { output, .. } => {
            let label = frame::Label {
                limit: u32::MAX,
                offset: 0,
                ..label
            };
            (label, Some(output.max_key_bytes()))
        }
    };
    Ok(Dims {
        row_words: s.row_words(),
        most_held: most_held(config)?,
        max_key: s.max_stored_key_bytes(),
        frame_rows: frame::max_rows(s, MAX_PAYLOAD),
        payload,
        label,
        folded_key,
        fold_words: if s.pairs() { s.row_words() } else { 0 },
        sink_sketches: if s.pairs() && s.sketches() > 0 {
            payload
        } else {
            0
        },
        rank,
        any,
    })
}

/// The first thing that makes `config` one no reducer runs, if any does.
fn check(config: &Config) -> Result<(), Invalid> {
    // No `groups` is refused as `Groups`, by the table's own check.
    if config.groups > 0 && !(1..=config.groups).contains(&config.start_groups) {
        return Err(Invalid::StartGroups);
    }
    let (s, out) = (&config.schema, config.schema.output());
    if config.key_bytes < s.max_key_bytes() {
        return Err(Invalid::KeyBytes);
    }
    if config.io_bytes < Config::min_io_bytes(s) {
        return Err(Invalid::IoBytes);
    }
    if config.sketch_bytes < Config::min_sketch_bytes(s) {
        return Err(Invalid::SketchBytes);
    }
    let limit = &config.limit;
    let cuts = match limit.cut {
        Cut::None => true,
        Cut::Any | Cut::Least => out.grouped() && !s.pairs(),
        Cut::Rank(rank) => out.grouped() && out.aggs().get(rank) == Some(&agg::Agg::Count),
    };
    if !cuts {
        return Err(Invalid::Cut);
    }
    if limit.ties.iter().any(|&part| part >= out.key_parts()) {
        return Err(Invalid::Ties);
    }
    if let Some(having) = limit.having {
        let whole = match out.aggs().get(having.aggregate) {
            Some(agg::Agg::Count) => true,
            Some(agg::Agg::SumInt) => !having.holds(0),
            _ => false,
        };
        if !out.grouped() || s.pairs() || !whole {
            return Err(Invalid::Having);
        }
    }
    if config.emit.as_ref().is_some_and(|emit| !pads(out, emit)) {
        return Err(Invalid::Emit);
    }
    if !(config.least_frame_bytes()..=MAX_FRAME).contains(&config.frame_bytes) {
        return Err(Invalid::FrameBytes);
    }
    Ok(())
}

/// Whether `emit` pads `out` ([`Config::emit`]): groups of the same key parts, stored alike so
/// that a table's keys go into its frames as they lie, and each of `out`'s aggregates at its own
/// place, each place once.
fn pads(out: &Schema, emit: &Emit) -> bool {
    let keys = |s: &Schema| (s.key_parts(), s.float_keys(), s.string_keys());
    let (to, at) = (&emit.schema, &emit.at);
    let placed = |(i, &j): (usize, &usize)| to.specs().get(j) == out.specs().get(i);
    let once = at.iter().enumerate().all(|(i, j)| !at[..i].contains(j));
    !to.pairs()
        && keys(to) == keys(out)
        && to.packing() == out.packing()
        && at.len() == out.specs().len()
        && at.iter().enumerate().all(placed)
        && once
}

/// Each of the output's aggregates' first word in a row of [`Config::written`]: its own, or
/// its place's in [`Config::emit`].
pub(super) fn written_at(config: &Config) -> Result<Box<[usize]>, ConfigError> {
    let mut at = vec_with(config.schema.output().aggs().len())?;
    let starts = agg::spans(config.written().aggs()).map(|(_, span)| span.start);
    match &config.emit {
        None => at.extend(starts),
        Some(emit) => at.extend(emit.at.iter().filter_map(|&j| starts.clone().nth(j))),
    }
    Ok(at.into_boxed_slice())
}

impl Reducer {
    /// The most bytes a reducer of `config` holds, however many times it spills: its table grown
    /// to the config's size, what it allocates to spill ([`Reducer::spill_bytes`]), the blocks
    /// it keeps in memory or its table past that size ([`Config::block_memory`]), and the
    /// old buffer a part holds while it
    /// grows. A host whose buffers cut frames adds [`MAX_FRAME`] an input, a stream's carry for a
    /// cut frame, which one that lends whole frames never allocates ([`crate::stream`]). Fails
    /// exactly as [`Reducer::new`] would before it allocates: a host can check a config against
    /// its memory budget without allocating.
    pub fn bytes_for(config: &Config) -> Result<usize, ConfigError> {
        let d = dims(config)?;
        let held = bytes(config, &d, d.most_held, growth_bytes(config)?)?;
        add(held, config.block_memory)
    }

    /// What a reducer of `config` needs to make progress, spilling included: [`bytes_for`]'s
    /// buffers, but its table at the size it opens with, every column of its states at its
    /// widest so that it holds any row. Each growth past it is granted ([`crate::Action::Grow`]), so a
    /// host that grants every one holds at most [`bytes_for`].
    ///
    /// [`bytes_for`]: Reducer::bytes_for
    pub fn floor_bytes(config: &Config) -> Result<usize, ConfigError> {
        let d = dims(config)?;
        bytes(config, &d, floor_held(config)?, 0)
    }

    /// The bytes a reducer of `config` allocates only once it spills, within
    /// [`Reducer::floor_bytes`]: its spill block, its read buffer, its LZ4 buffers and the
    /// encoder's table, and the list of the partitions its spills write, at its most.
    pub fn spill_bytes(config: &Config) -> Result<usize, ConfigError> {
        let partitions = spill::most_partitions(&config.schema);
        let room = spill::room(config);
        let lz4 = add(add(run::zip_bytes(room), room)?, run::LZ4_TABLE)?;
        add(
            add(mul(2, config.io_bytes)?, lz4)?,
            mul(partitions, size_of::<spill::Partition>())?,
        )
    }

    /// The old buffer a growth or a widening of `config`'s table holds beside its new one, at
    /// its largest: within [`Reducer::bytes_for`], held only while the table moves.
    pub fn growth_bytes(config: &Config) -> Result<usize, ConfigError> {
        growth_bytes(config)
    }

    /// The bytes the rank of `config`'s LIMIT holds, within [`Reducer::bytes_for`] and
    /// [`Reducer::floor_bytes`] alike: `keep` counts to cut the table's groups ([`crate::rank`]). 0
    /// without a cut.
    pub fn rank_bytes(config: &Config) -> Result<usize, ConfigError> {
        match dims(config)?.rank {
            Some(cut) => mul(cut.keep, size_of::<u64>()),
            None => Ok(0),
        }
    }
}
