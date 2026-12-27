//! Growing the table: what a part opens at and grows to, asking the host for the bytes, and
//! widening, refitting and reopening it.

use crate::agg::Agg;
use crate::budget::{growth_bytes, held};
use crate::checked::{filled, lengthen, mul};
use crate::columns::Widen;
use crate::machine::Answer;
use crate::schema::Schema;
use crate::spill::{Blocks, Spills};
use crate::state::{Common, Grown, Growth, Resident, Room, Setup, Source, TakeScratch};
use crate::table::{self, GroupTable, Part, Short, TableSize};
use crate::{pack, spill, Config, ConfigError, Error, ReduceStats};

/// What [`Reducer::new`]'s table holds: [`Config::start_groups`], and the same share of the
/// config's key and sketch bytes, still holding a longest key and sketches, so that an empty
/// table takes any row. A part that would open past [`half`] its size opens at its size.
pub(super) fn opening(config: &Config, s: &Schema) -> TableSize {
    let snap = |open: usize, most: usize| match open > half(most) {
        true => most,
        false => open,
    };
    let groups = snap(config.start_groups, config.groups);
    let share = |bytes: usize, least: usize| {
        let scaled = bytes.div_ceil(config.groups).saturating_mul(groups);
        snap(scaled.clamp(least, bytes), bytes)
    };
    TableSize {
        groups,
        key_bytes: share(config.key_bytes, s.max_key_bytes()),
        sketch_bytes: share(config.sketch_bytes, Config::min_sketch_bytes(s)),
    }
}

/// The config's size of `part`: groups, key bytes or sketch bytes.
pub(super) fn most(config: &Config, part: Part) -> usize {
    match part {
        Part::Groups => config.groups,
        Part::Keys => config.key_bytes,
        Part::Sketches => config.sketch_bytes,
    }
}

/// The largest size a part grows to `most`, its config's size, from: half of it, rounded up.
/// A part opens at `most` rather than past it ([`opening`]) and steps to it from no more
/// ([`next_size`]), so the old buffer a growth holds beside its new one is bounded
/// ([`growth_bytes`]).
pub(super) fn half(most: usize) -> usize {
    most.div_ceil(2)
}

/// The size a part of `have` grows to on its way to `most`, about double: the smallest past
/// `have` up to [`half`] of `most`, and then `most`. Groups step through sizes that fill their
/// index ([`table::index_full`]): an index follows its table's groups, so a size that only
/// budgets chose would give the same groups a larger index, as the budget grew. Bytes step
/// through `most / 2`, `most / 4`, and so on, each rounded up.
pub(super) fn next_size(part: Part, have: usize, most: usize) -> usize {
    match part {
        Part::Groups => table::index_full(have + 1)
            .filter(|&to| to <= half(most))
            .unwrap_or(most),
        Part::Keys | Part::Sketches => {
            let mut to = most;
            while half(to) > have {
                to = half(to);
            }
            to
        }
    }
}

/// Get the table, which took `source`'s rows, what it is `short` of.
pub(crate) fn ask(r: &mut Common, source: Source, short: Short) -> Result<Room, Error> {
    match short {
        Short::Of(part) => ask_to_grow(r, source, part),
        Short::Wide(w) => ask_to_widen(r, source, w),
    }
}

/// Ask the host for the bytes to grow the table's `part`, which ran out, to its [`next_size`],
/// or past the config's size, to double: in a rebuild, when the room is likely to hold the
/// partition ([`spill::projected`]), and before the receiving reducer's first spill; or to the
/// largest size short of it that the table and its order hold in [`table_room`]. Spill when it
/// cannot grow, and only a spill makes room.
/// A part past the config's size counts the others at least at theirs: it grows into room past
/// the whole table at the config's size, never into room the others have yet to take, so a
/// table that grew and one opened at full size grow alike.
fn ask_to_grow(r: &mut Common, source: Source, part: Part) -> Result<Room, Error> {
    if let Some(growth) = growth(r, source, part)? {
        return Ok(Room::Grow(growth));
    }
    *r.stats.spill.at_size.of(part) += 1;
    let aggs = r.setup.config.schema.aggs();
    without_growth(aggs, &mut r.resident.table, &mut r.scratch.take, part)
}

/// What to ask the host for to grow the table's `part`; none when it cannot grow
/// ([`ask_to_grow`]).
pub(crate) fn growth(r: &Common, source: Source, part: Part) -> Result<Option<Growth>, Error> {
    const SIZE: Error = Error::Internal("a growth's size");
    let (config, table) = (&r.setup.config, &r.resident.table);
    let (have, most) = (table.capacity(part), most(config, part));
    let past = have >= most
        && match source {
            Source::Partition { .. } => true,
            Source::Streams => receiving_room(&r.setup, &r.spills) > r.setup.dims.most_held,
        };
    let to = match past {
        true => have.saturating_mul(2),
        false => next_size(part, have, most),
    };
    // Past its first spill a table may still hold more groups than the config plans, in no more
    // bytes ([`give_back`]). It grows no further.
    if to <= have {
        return Ok(None);
    }
    let column = table.states().largest();
    let temporary = old_buffer(part, have, column, config.schema.packing()).map_err(|_| SIZE)?;
    let room = table_room(&r.setup, &r.spills, source, temporary)?;
    let size = |to| held_at(config, table, part, to, past).map_err(|_| SIZE);
    // A size the table cannot represent, past the most groups or arena bytes it indexes, does
    // not fit: the table spills there rather than fail.
    let fits = |to| Ok::<_, Error>(size(to).is_ok_and(|held| held <= room));
    let to = match (past, fits(to)?) {
        // Past the config's size, a rebuild grows only when the room holds the partition at the
        // rate its groups have filled the table: a growth that holds less only takes what kept
        // blocks free, which the split then writes to the host instead. A receiving table has
        // no partition to project: this holds its size against its room.
        (true, _) if spill::projected(source, size(have)?) > room => have,
        (_, true) => to,
        // The table at `have` fits.
        (_, false) => largest(have, to, fits)?,
    };
    if to <= have {
        return Ok(None);
    }
    let of = Grown::Table { part, to };
    Ok(Some(funded(r, source, of, size(to)?, temporary)))
}

/// The most bytes the table and its order may hold while a growth holds `temporary` bytes of
/// old buffer beside them: while receiving, [`receiving_room`]. A rebuild may take the table
/// past [`crate::state::Dims::most_held`], rather than split its partition, into what the blocks kept
/// in memory leave ([`spill::block_budget`]): the blocks it reads free theirs. A growth's old
/// buffer past [`growth_bytes`] comes out of that room too, so the table, its move and the
/// blocks stay within [`Reducer::bytes_for`]; a split is left for when they do not fit.
fn table_room(
    setup: &Setup,
    spills: &Spills,
    source: Source,
    temporary: usize,
) -> Result<usize, Error> {
    let config = &setup.config;
    let room = match source {
        Source::Partition { .. } => {
            let blocks = spill::blocks_bytes(&spills.blocks);
            setup.dims.most_held + spill::block_budget(config, blocks)
        }
        Source::Streams => receiving_room(setup, spills),
    };
    let growth = growth_bytes(config).map_err(|_| Error::Internal("a growth's size"))?;
    Ok(room.saturating_sub(temporary.saturating_sub(growth)))
}

/// The most bytes a receiving table and its order may hold: [`crate::state::Dims::most_held`], the
/// config's size, which favours a table near the cache; but before the first spill, half of
/// what the table and the blocks share, when that is more. So a query whose groups fit them
/// never spills, and one whose groups do not still keeps its first spill in memory, as a spill
/// writes fewer bytes than the table holds; that spill gives back what the table held past
/// that size ([`give_back`]).
fn receiving_room(setup: &Setup, spills: &Spills) -> usize {
    let most = setup.dims.most_held;
    match spills.spilled() {
        true => most,
        false => most.max(most.saturating_add(setup.config.block_memory) / 2),
    }
}

/// The growth `of` the table, to hold `need` and meanwhile `temporary` bytes of old buffer, and
/// where its bytes come from: in a rebuild, first those the host granted for blocks and
/// they no longer hold, and the rest from the host. Taking the blocks' unused bytes keeps what
/// the host granted within [`Reducer::bytes_for`], however often a rebuild grows.
fn funded(r: &Common, source: Source, of: Grown, need: usize, temporary: usize) -> Growth {
    let more = need.saturating_sub(r.resident.held);
    let unused = match source {
        Source::Partition { .. } => spill::unused_grant(&r.spills.blocks),
        Source::Streams => 0,
    };
    let from_blocks = more.min(unused);
    Growth {
        of,
        extra: more - from_blocks,
        from_blocks,
        temporary,
    }
}

/// The bytes `table` and its order hold with the table's `part` at `to`, the rest as it is,
/// or when `full`, at least at the config's size.
fn held_at(
    config: &Config,
    table: &GroupTable,
    part: Part,
    to: usize,
    full: bool,
) -> Result<usize, ConfigError> {
    let capacity = |p| match (p == part, full) {
        (true, _) => to,
        (false, true) => table.capacity(p).max(most(config, p)),
        (false, false) => table.capacity(p),
    };
    let size = TableSize {
        groups: capacity(Part::Groups),
        key_bytes: capacity(Part::Keys),
        sketch_bytes: capacity(Part::Sketches),
    };
    held(config, size, table.states().group_bytes())
}

/// Ask the host for the bytes to widen a column of the table's states to hold the row a merge
/// stopped at ([`Short::Wide`]), the old column held beside the new while it is copied;
/// spill when the wider table would hold more than [`table_room`]. An empty table [`refit`]s
/// instead, and so does the table a spill, at the most or refused, empties: the column is wide
/// before the row applies again. Were it left narrow, a group whose parts each fit it but whose
/// sum does not would spill each time they meet, and a rebuild would split their partition
/// until its hash ran out.
fn ask_to_widen(r: &mut Common, source: Source, w: Widen) -> Result<Room, Error> {
    let table = &r.resident.table;
    if table.is_empty() {
        refit(&r.setup, &mut r.resident, &mut r.stats, w)?;
        return Ok(Room::Made);
    }
    let need = widened_held(&r.setup.config, table, w, table.capacity(Part::Groups))?;
    let temporary = table.states().column_bytes(w.column);
    if need > table_room(&r.setup, &r.spills, source, temporary)? {
        r.stats.spill.at_size.widen += 1;
        return Ok(Room::Spill(Some(w)));
    }
    let of = Grown::Widen(w);
    Ok(Room::Grow(funded(r, source, of, need, temporary)))
}

/// The bytes the table `t` and its order hold once `w` widens its column, with room for
/// `groups` and its arenas as they are.
fn widened_held(config: &Config, t: &GroupTable, w: Widen, groups: usize) -> Result<usize, Error> {
    let table = TableSize {
        groups,
        key_bytes: t.capacity(Part::Keys),
        sketch_bytes: t.capacity(Part::Sketches),
    };
    let state_bytes = t.states().widened_bytes(w);
    held(config, table, state_bytes).map_err(|_| Error::Internal("a widening's size"))
}

/// Widen a column of the empty table's states, which needs no temporary bytes. A spill empties
/// the table but keeps the room it holds: when the wider column would take the table past what
/// the reducer holds, the table first gives up the fewest groups that make it fit, its key and
/// sketch arenas kept. Only when those leave too little at its opening groups does it reopen
/// at its opening size, which the floor holds at any widths.
pub(crate) fn refit(
    setup: &Setup,
    resident: &mut Resident,
    stats: &mut ReduceStats,
    w: Widen,
) -> Result<(), Error> {
    let (config, held) = (&setup.config, resident.held);
    let table = &mut resident.table;
    let have = table.capacity(Part::Groups);
    let fits = |groups| Ok::<_, Error>(widened_held(config, table, w, groups)? <= held);
    if fits(have)? {
        return widen(table, stats, w);
    }
    let opening = opening(config, &config.schema);
    let shrunk = match opening.groups < have && fits(opening.groups)? {
        true => Some(largest(opening.groups, have, fits)?),
        false => None,
    };
    stats.refits += 1;
    match shrunk {
        Some(groups) => {
            table::shrink_groups(table, groups).map_err(refused)?;
            resident.order = Box::default();
            resident.order = filled(groups * spill::ORDER_WORDS, 0).map_err(refused)?;
        }
        None => reopen(resident, opening)?,
    }
    widen(&mut resident.table, stats, w)
}

/// The receiving reducer's first spill has emptied its table: what the table held past
/// [`crate::state::Dims::most_held`] ([`receiving_room`]) goes to the blocks, which hold that spill and
/// those after it, and the table reopens at the config's size, as many of its groups as that
/// holds at its columns' widths, or at its opening size when none do. Its later fillings spill
/// as a table that never grew past the config's size does.
pub(crate) fn give_back(
    setup: &Setup,
    resident: &mut Resident,
    blocks: &mut Blocks,
) -> Result<(), Error> {
    let (config, most) = (&setup.config, setup.dims.most_held);
    let past = resident.held.saturating_sub(most);
    if past == 0 {
        return Ok(());
    }
    (resident.held, blocks.granted) = (most, blocks.granted + past);
    let full = config.table();
    let state_bytes = resident.table.states().group_bytes();
    let fits = |groups| {
        let held = held(config, TableSize { groups, ..full }, state_bytes);
        Ok::<_, Error>(held.is_ok_and(|held| held <= most))
    };
    let opening = opening(config, &config.schema);
    let size = match (fits(full.groups)?, fits(opening.groups)?) {
        (true, _) => full,
        (false, true) => TableSize {
            groups: largest(opening.groups, full.groups, fits)?,
            ..full
        },
        (false, false) => opening,
    };
    reopen(resident, size)
}

/// Release the empty table and open it again at `size`, with its order.
///
/// `size` takes no more than the table and its order held, or is the opening size, which no table
/// is under. The table's old bytes go before any new are made, so the two are never held at once
/// (`a_table_that_opens_again_holds_no_more_than_it_gave_up`). When the old order goes matters
/// less. An order takes 8 bytes a group, and a table more than that for its hash and index alone.
/// So an order is under half of what a table and its order hold, and a new one always fits in what
/// the table has just given up.
fn reopen(resident: &mut Resident, size: TableSize) -> Result<(), Error> {
    let Resident { table, order, .. } = resident;
    table::release(table).map_err(refused)?;
    *order = Box::default();
    *order = filled(size.groups * spill::ORDER_WORDS, 0).map_err(refused)?;
    for (part, to) in [
        (Part::Groups, size.groups),
        (Part::Keys, size.key_bytes),
        (Part::Sketches, size.sketch_bytes),
    ] {
        table::grow(table, part, to).map_err(refused)?;
    }
    Ok(())
}

/// Why `step` could not allocate a part of the table: the allocator refused it, which another
/// attempt may not. Its size is summed before it is asked for ([`held`]), so one past `usize`
/// here is a bug, not memory running out: a growth's and a widening's before the host is asked
/// for their bytes ([`ask_to_grow`], [`widened_held`]), and a table
/// reopened or shrunk takes no more than the config's size, which [`Reducer::new`] summed, or
/// than it held.
pub(crate) fn refused(error: ConfigError) -> Error {
    match error {
        ConfigError::OutOfMemory => Error::OutOfMemory,
        ConfigError::TooLarge | ConfigError::Invalid(_) => {
            Error::Internal("a table's size past the one summed for it")
        }
    }
}

/// The largest of `fit..over` that `fits`, given that `fit` does and `over` does not.
fn largest(
    mut fit: usize,
    mut over: usize,
    fits: impl Fn(usize) -> Result<bool, Error>,
) -> Result<usize, Error> {
    while over - fit > 1 {
        let mid = fit + (over - fit) / 2;
        *(if fits(mid)? { &mut fit } else { &mut over }) = mid;
    }
    Ok(fit)
}

/// The host answered `growth`: the room the table got by it, or what is left to get some.
pub(crate) fn answered(r: &mut Common, growth: Growth, answer: Answer) -> Result<Room, Error> {
    let refused = &mut r.stats.spill.refused;
    match (answer, growth.of) {
        (Answer::Done, _) => {
            let blocks = &mut r.spills.blocks;
            grown(&mut r.resident, blocks, &mut r.stats, growth).map(|()| Room::Made)
        }
        (Answer::Refused, Grown::Table { part, .. }) => {
            *refused.of(part) += 1;
            let aggs = r.setup.config.schema.aggs();
            without_growth(aggs, &mut r.resident.table, &mut r.scratch.take, part)
        }
        (Answer::Refused, Grown::Widen(w)) => {
            refused.widen += 1;
            Ok(Room::Spill(Some(w)))
        }
    }
}

/// How the table gets room in `part` without growing.
fn without_growth(
    aggs: &[Agg],
    table: &mut GroupTable,
    scratch: &mut TakeScratch,
    part: Part,
) -> Result<Room, Error> {
    Ok(match spill::repacked(aggs, table, part, scratch)? {
        true => Room::Made,
        false => Room::Spill(None),
    })
}

/// The host granted `growth`: grow the table.
fn grown(
    resident: &mut Resident,
    blocks: &mut Blocks,
    stats: &mut ReduceStats,
    growth: Growth,
) -> Result<(), Error> {
    blocks.granted -= growth.from_blocks;
    resident.held += growth.extra + growth.from_blocks;
    match growth.of {
        Grown::Table { part, to } => grow(resident, part, to),
        Grown::Widen(w) => widen(&mut resident.table, stats, w),
    }
}

/// Widen a column of the table's states, as the host granted or an empty table refits.
fn widen(table: &mut GroupTable, stats: &mut ReduceStats, w: Widen) -> Result<(), Error> {
    table::widen(table, w).map_err(refused)?;
    stats.widenings += 1;
    Ok(())
}

/// The bytes of the resident groups' order a group.
pub(super) const ORDER_BYTES: usize = spill::ORDER_WORDS * size_of::<u32>();

/// The largest buffer growing `part` from `n` holds beside its new one: the table's, its widest
/// state column `column` bytes a group, or for groups their order's ([`ORDER_BYTES`] a group).
pub(super) fn old_buffer(
    part: Part,
    n: usize,
    column: usize,
    packing: &pack::Packing,
) -> Result<usize, ConfigError> {
    let order = match part {
        Part::Groups => mul(n, ORDER_BYTES)?,
        Part::Keys | Part::Sketches => 0,
    };
    Ok(table::largest_buffer(part, n, column, packing)?.max(order))
}

/// Grow the table's `part` to `to`, as the host granted, with its order, which holds
/// [`spill::ORDER_WORDS`] words a group.
fn grow(resident: &mut Resident, part: Part, to: usize) -> Result<(), Error> {
    // `order` first: longer than the table needs is harmless, so a refusal at either leaves
    // the reducer consistent.
    if part == Part::Groups {
        lengthen(&mut resident.order, to * spill::ORDER_WORDS, 0).map_err(refused)?;
    }
    table::grow(&mut resident.table, part, to).map_err(refused)
}
