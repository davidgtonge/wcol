//! Hash reducer programs run by the reducer (`wcol-aggregate`): the program's [`Config`].
//!
//! The planner gives a reducer `OP_HASH_REDUCER` only when [`config`] accepts its program
//! (`wcol-aggregate/docs/hosting.md`), so an error here when a program opens is a planning bug.

use wcol_aggregate::agg::Agg;
use wcol_aggregate::arena::Kind;
use wcol_aggregate::combine::{CombineMode, Combiner, CombinerConfig, Route};
use wcol_aggregate::pack::Packing;
use wcol_aggregate::schema::{AggSpec, Proofs, Schema};
use wcol_aggregate::stream::MAX_FRAME;
use wcol_aggregate::{table, Config, ConfigError, Limit, Reducer, Widths};

use crate::program::aggregates::{distinct_column, hashes_text_distinct, kind_tag};
use crate::program::types::AggExpr;
use crate::program::types::{check_aggregates, AggKind};
use crate::tasks::reduce::program::{HashReducerProgram, SpillTarget};
use crate::transport::port_budget::Slots;
use crate::transport::spill::RunParts;
use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_parquet::physical_type::{is_float, INT32};

/// Bytes per spill write and per segment read.
const IO_BYTES: usize = 256 * 1024;
/// Key bytes planned per group beyond the fixed part when the key has strings. A longer key
/// only fills the arena sooner, which spills sooner.
const STRING_KEY_BYTES: usize = 64;
/// The fewest groups a string-keyed table plans, whatever its target. Its key arena holds a
/// longest key on top of the per-group plan, so one long key cannot leave the arena room for
/// one group alone, a table that would spill at each new group.
const MIN_STRING_GROUPS: usize = 64;
/// Sketch bytes planned per group for each approx distinct: about 80 sparse entries. A group's
/// sketch costs its encoding, up to 16 KiB, and up to about twice that while it grows. Larger
/// sketches only fill the arena before the groups, and the reducer spills near its target; a
/// larger constant would leave the arena unused when sketches are small, holding fewer groups
/// (`wcol-aggregate/docs/sparse-sketches.md`, stage 4).
const SKETCH_BYTES: usize = 256;
/// Arena bytes planned per group for each text MIN or MAX: a value of about 120 bytes, a URL's
/// or a title's, and its head. A longer value only fills the arena sooner, which spills sooner.
const TEXT_BYTES: usize = 128;
/// The least group target, whatever the host plans.
const MIN_TARGET: u64 = 64 * 1024;
/// A reducer's table takes one part in this many of its spill target, and the blocks a spill
/// keeps in memory the others ([`Config::block_memory`]): a table that stays nearer the cache,
/// whose spills stay in memory until the target is used (`wcol-aggregate/docs/partitioned-spill.md`,
/// step 5). The spill lab found a quarter-size table with its partitions in memory 2–3× faster
/// than one table taking the whole target and spilling to files. Before its first spill the
/// table may grow past its part, into half of the target, so groups that fit there never spill.
const TABLE_PART: u64 = 4;
/// The most bytes a reducer's table prefers, however large its target: about a core's
/// second-level cache. A worker serves many reducers a frame at a time, so a larger table is
/// probed out of cache; a reducer whose groups outgrow this partitions them into blocks in
/// memory, the rest of its target, and rebuilds each partition in a table this size, in cache.
/// A rebuild may still grow past it rather than split a partition, and a receiving table whose
/// finds pay grows past it as before (`wcol-aggregate`'s `bypass`).
const PREFERRED_TABLE: u64 = 2 * 1024 * 1024;

/// A task's spill budget when `budget_share` tasks share its isolate's memory. The runtime can
/// place several Durable Objects in one isolate; the planned budget assumes the isolate is the
/// task's own. Only the flush target shrinks: the hard ceiling stays, so a grouping that fits
/// alone is never rejected for sharing.
pub(crate) fn shared_spill_budget(planned: u64, budget_share: u32) -> u64 {
    planned / u64::from(budget_share.max(1))
}
/// The most groups a reducer's table opens with, about 100–300 KiB of table. A query with few
/// groups keeps a table this small, cheap to open and in cache; one with more doubles it up to
/// the target before it spills.
const START_GROUPS: usize = 4096;

/// Why the reducer cannot run a hash reducer program.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unsupported {
    /// A `group_by` or aggregate column the catalog does not have.
    NoSuchColumn(u32),
    /// SUM, AVG, MIN, MAX or approx distinct of a column that is not a number.
    NotANumber(u32),
    /// The reducer only runs with spill on (hosting decision 6).
    SpillOff,
    /// A table whose target its host was to size, opened unsized ([`SpillTarget::HostShare`]).
    Unsized,
    /// An aggregate list the reducer cannot run (`check_aggregates`, `distinct_column`).
    Invalid(String),
    /// A schema, limit or size the reducer rejects, such as more than 32 key parts.
    Config(ConfigError),
    /// A combiner budget below what one group needs: those bytes.
    Budget(usize),
}

/// The frames a slot of `slot_bytes` holds whole: every frame a task writes into its output
/// slots is at most this long, so a consumer reads each where it lies.
pub fn frame_bytes(slot_bytes: usize) -> usize {
    slot_bytes.min(MAX_FRAME)
}

/// The reducer config for `program`, on a host whose group target is shared by `budget_share`
/// tasks, its output frames at most `frame_bytes`. When the program names the aggregates it
/// emits, and they are not its own, its output is padded to them ([`Config::emit`]).
pub fn config(
    program: &HashReducerProgram,
    budget_share: u32,
    frame_bytes: usize,
) -> Result<Config, Unsupported> {
    let (spill_target, _partition) = program.spill.ok_or(Unsupported::SpillOff)?;
    let of = |aggregates| schema(&program.group_by, aggregates, &program.catalog);
    let emit = program.emit_aggregates.as_deref().map(of).transpose()?;
    let schema = of(&program.aggregates)?;
    let emit = emit.filter(|emit| {
        let out = schema.output();
        emit.specs() != out.specs() || emit.key_parts() != out.key_parts()
    });
    let limit = Limit {
        skip: program.skip,
        fetch: program.fetch,
        cut: program.cut,
        ties: program.ties.iter().map(|&part| part as usize).collect(),
        having: program.having,
    };
    let inputs = program.producer_count as usize;
    let output = Output { frame_bytes, emit };
    sized_config(schema, inputs, limit, spill_target, budget_share, output)
}

/// How a reducer writes its output frames: at most `frame_bytes` each, in its schema's output,
/// or padded to `emit` ([`Config::frame_bytes`], [`Config::emit`]).
pub(crate) struct Output {
    pub(crate) frame_bytes: usize,
    pub(crate) emit: Option<Schema>,
}

impl Output {
    /// Whole frames of the reducer's output schema, for a reader that is not a slot: a merging
    /// finaliser's.
    pub(crate) const WHOLE: Output = Output {
        frame_bytes: MAX_FRAME,
        emit: None,
    };
}

/// The reducer config of a reducer of `schema` reading `inputs` streams, its target
/// `spill_target` shared by `budget_share` tasks, writing `output`: a reducer's, or a merging
/// finaliser's. The target buys the group table and the blocks a spill keeps in memory
/// ([`split`]). The spill block and read buffer are fixed, and [`Reducer::bytes_for`] of the
/// result counts them all. A table its host is to size is the largest a target buys, which the
/// host lowers to its share ([`share_target`]) before the task opens.
pub(crate) fn sized_config(
    schema: Schema,
    inputs: usize,
    limit: Limit,
    spill_target: SpillTarget,
    budget_share: u32,
    output: Output,
) -> Result<Config, Unsupported> {
    let planned = match spill_target {
        SpillTarget::Bytes(bytes) => bytes,
        SpillTarget::HostShare => u64::MAX,
    };
    let target = shared_spill_budget(planned, budget_share).max(MIN_TARGET);
    let ((groups, key_bytes, sketch_bytes), block_memory) =
        split(&schema, target).map_err(Unsupported::Config)?;
    let config = Config {
        io_bytes: IO_BYTES.max(Config::min_io_bytes(&schema)),
        block_memory,
        schema,
        inputs,
        frame_bytes: output.frame_bytes,
        emit: output.emit,
        groups,
        start_groups: groups.min(START_GROUPS),
        key_bytes,
        sketch_bytes,
        limit,
    };
    Reducer::bytes_for(&config).map_err(Unsupported::Config)?;
    Ok(config)
}

/// A target's table, its groups and arenas, and the blocks in memory it leaves: the table the
/// largest whose bytes fit a [`TABLE_PART`] of `target`, at most [`PREFERRED_TABLE`], its groups
/// counted at their narrowest states (a table whose columns widen holds fewer in the same
/// bytes), and at least [`MIN_TARGET`]'s; the blocks the rest of `target`, at most what the
/// table leaves of every part's worth of the table a [`TABLE_PART`] buys. So the most a target
/// can be, which a native host lowers to a share ([`share_target`]), gives blocks no larger
/// than that, whose groups `table_size` bounds.
fn split(schema: &Schema, target: u64) -> Result<((usize, usize, usize), usize), ConfigError> {
    let part = (target / TABLE_PART).max(MIN_TARGET);
    let bytes = |g, k, s| target_bytes(schema, g, k, s);
    let (groups, key_bytes, sketch_bytes) = table_size(schema, as_usize(part), bytes);
    // A table and its blocks hold at most every part of the table a part buys: what a table
    // smaller than that leaves goes to the blocks.
    let whole = target_bytes(schema, groups, key_bytes, sketch_bytes)?
        .saturating_mul(TABLE_PART as usize);
    let preferred = PREFERRED_TABLE.max(MIN_TARGET);
    let (groups, key_bytes, sketch_bytes) = match part > preferred {
        true => table_size(schema, as_usize(preferred), bytes),
        false => (groups, key_bytes, sketch_bytes),
    };
    let table = target_bytes(schema, groups, key_bytes, sketch_bytes)?;
    let blocks = as_usize(target).min(whole).saturating_sub(table);
    Ok(((groups, key_bytes, sketch_bytes), blocks))
}

/// A reducer sized to a share of the pool: its spill target, and the old buffer its largest
/// move holds beside its new one ([`Reducer::growth_bytes`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SharedTable {
    pub target: u64,
    pub move_bytes: u64,
}

/// The largest target, no larger than the one `planned` was sized to, a reducer of `planned`'s
/// schema may hold when it may grow `share` bytes past `planned`'s floor (`docs/native-host.md`
/// section 6): its floor, its table's growth past it and its blocks in memory, as
/// [`Reducer::bytes_for`] counts them, within `planned`'s [`Reducer::floor_bytes`] and `share`.
/// The move's old buffer, held only while the table moves, is not in it: the host holds room
/// for the moves its workers may make at once. A share too small for the least target gets the
/// least target, deliberately: growth past the share is granted only from what the pool has
/// free, and refused growth spills.
///
/// [`sized_config`] of the target gives the reducer back: its table and blocks are the
/// target's [`split`].
pub fn share_target(planned: &Config, share: u64) -> Result<SharedTable, ConfigError> {
    let limit = (Reducer::floor_bytes(planned)? as u64).saturating_add(share);
    // One config, resized at each step of the search: a clone a step copies the schema. What a
    // target's reducer holds past its move, `bytes_for` less the move's old buffer, and the move.
    let mut config = planned.clone();
    let mut sized = |target: u64| -> Result<(u64, u64), ConfigError> {
        let ((groups, key_bytes, sketch_bytes), block_memory) = split(&planned.schema, target)?;
        config.groups = groups;
        config.start_groups = groups.min(START_GROUPS);
        config.key_bytes = key_bytes;
        config.sketch_bytes = sketch_bytes;
        config.block_memory = block_memory;
        let moves = Reducer::growth_bytes(&config)?;
        let held = Reducer::bytes_for(&config)?.saturating_sub(moves);
        Ok((held as u64, moves as u64))
    };
    let least = sized(MIN_TARGET)?;
    if least.0 > limit {
        return Ok(SharedTable {
            target: MIN_TARGET,
            move_bytes: least.1,
        });
    }
    let (g, k, s) = (planned.groups, planned.key_bytes, planned.sketch_bytes);
    let schema = &planned.schema;
    let most = target_bytes(schema, g, k, s)? as u64 + planned.block_memory as u64;
    // The least target fits; the result is the most that fits, where targets fit up to some
    // target and fail above it.
    let (mut lo, mut hi) = (MIN_TARGET, most.max(MIN_TARGET));
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        if sized(mid)?.0 <= limit {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    Ok(SharedTable {
        target: lo,
        move_bytes: sized(lo)?.1,
    })
}

/// A table's bytes as a spill target counts them: its groups, key bytes and sketch bytes,
/// every group's states at their narrowest.
fn target_bytes(
    schema: &Schema,
    groups: usize,
    key_bytes: usize,
    sketch_bytes: usize,
) -> Result<usize, ConfigError> {
    let narrowest = schema.state_bytes(Widths::Narrowest);
    table::bytes_for(groups, key_bytes, sketch_bytes, narrowest, schema.packing())
}

fn as_usize(bytes: u64) -> usize {
    usize::try_from(bytes).unwrap_or(usize::MAX)
}

/// The config of a scan's combiner that holds at most `budget` bytes in all
/// ([`Combiner::bytes_for`]): the most groups that fit, planned as the reducer's table is. Its
/// frames are at most `frame_bytes`, the host's output slot. It combines locally until a
/// flush shows that does not shrink the partials.
pub fn combiner_config(
    schema: Schema,
    budget: usize,
    partitions: u32,
    route: Route,
    frame_bytes: usize,
) -> Result<CombinerConfig, Unsupported> {
    let mut config = CombinerConfig {
        schema: schema.clone(),
        groups: 1,
        key_bytes: 0,
        sketch_bytes: 0,
        partitions,
        route,
        frame_bytes,
        mode: CombineMode::Adaptive,
    };
    let (groups, key_bytes, sketch_bytes) = table_size(&schema, budget, |g, k, s| {
        (config.groups, config.key_bytes, config.sketch_bytes) = (g, k, s);
        Combiner::bytes_for(&config)
    });
    (config.groups, config.key_bytes, config.sketch_bytes) = (groups, key_bytes, sketch_bytes);
    match Combiner::bytes_for(&config).map_err(Unsupported::Config)? {
        bytes if bytes > budget => Err(Unsupported::Budget(bytes)),
        _ => Ok(config),
    }
}

/// A reducer task's floor under `config`, what it needs to make progress, spilling included
/// (`docs/native-host.md` section 6): the reducer's own buffers with its table at its opening
/// size ([`Reducer::floor_bytes`]), the part buffer its spill holds on a host that takes runs
/// in equal parts ([`RunParts::buffer_bytes`]), counted whether or not the task spills, and its
/// stream pool's slots, one per input and one output
/// (`wcol-aggregate/docs/task-memory.md`). Each growth of its table past that is granted
/// (`SPILL_OP_GROW`), up to [`Reducer::bytes_for`]. Slots of whole frames, the native host's,
/// add nothing; a transport that cuts frames, Workers', adds a carry of `MAX_FRAME` an input
/// that cuts one.
pub fn task_bytes(config: &Config, slots: Slots, parts: RunParts) -> Result<usize, ConfigError> {
    let inputs = config.inputs.checked_mul(slots.input);
    Reducer::floor_bytes(config)?
        .checked_add(parts.buffer_bytes())
        .zip(inputs)
        .and_then(|(bytes, inputs)| bytes.checked_add(inputs)?.checked_add(slots.output))
        .ok_or(ConfigError::TooLarge)
}

/// The aggregates of a reducer's output, for what reads it (the finaliser): a
/// COUNT(DISTINCT) folds into the COUNT of its group's values, so its value is no longer a key
/// part. With [`schema`], they give the schema of the output (`Schema::output`).
pub fn folded(aggregates: &[AggExpr]) -> Vec<AggExpr> {
    use crate::program::types::AggKind as Kind;
    aggregates
        .iter()
        .map(|agg| match agg.kind {
            Kind::CountDistinct => AggExpr {
                kind: Kind::Count,
                ..*agg
            },
            _ => *agg,
        })
        .collect()
}

/// The partials' schema: a text key part
/// is a string, a FLOAT or DOUBLE one a float; a FLOAT or DOUBLE column's SUM, MIN and MAX are
/// floats, and a text column's MIN and MAX text. A COUNT(DISTINCT)'s column is the last key
/// part, an integer when the scans hash it. An approx distinct is a sketch of a number column,
/// as the scans only sketch numbers.
///
/// The one schema function: a job's scans, reducers and finaliser all derive their frames'
/// schema from the same plan data through it.
pub fn schema(
    group_by: &[u32],
    aggregates: &[AggExpr],
    catalog: &[CatalogColumn],
) -> Result<Schema, Unsupported> {
    let column = |id: u32| -> Result<&CatalogColumn, Unsupported> {
        catalog
            .get(id as usize)
            .ok_or(Unsupported::NoSuchColumn(id))
    };
    check_aggregates(aggregates).map_err(Unsupported::Invalid)?;
    let distinct = distinct_column(aggregates).map_err(Unsupported::Invalid)?;
    let hashed = hashes_text_distinct(group_by, aggregates, distinct, catalog);
    let keys = group_by
        .iter()
        .chain(&distinct)
        .map(|&id| column(id))
        .collect::<Result<Vec<_>, _>>()?;
    // Bits past 32 parts are dropped; `Schema::new` rejects that many parts.
    let mask = |is: &dyn Fn(&CatalogColumn) -> bool| {
        keys.iter()
            .enumerate()
            .filter(|(_, c)| is(c))
            .fold(0u32, |m, (i, _)| {
                m | 1u32.checked_shl(i as u32).unwrap_or(0)
            })
    };
    // A hashed value, the only key part, is an integer, as the scans key it.
    let string_keys = mask(&|c| c.kind == ColumnKind::Text && !hashed);
    let float_keys = mask(&|c| c.kind == ColumnKind::Number && is_float(c.physical));
    let specs = aggregates
        .iter()
        .map(|agg| {
            // Checked: every aggregate but COUNT(*) names a column.
            let id = || agg.column.ok_or(Unsupported::Invalid("no column".into()));
            let numeric = |int: Agg, float: Agg| match column(id()?)? {
                c if c.kind != ColumnKind::Number => Err(Unsupported::NotANumber(id()?)),
                c if is_float(c.physical) => Ok(float),
                _ => Ok(int),
            };
            let extreme = |int: Agg, float: Agg, text: Agg| match column(id()?)?.kind {
                ColumnKind::Text => Ok(text),
                ColumnKind::Number => numeric(int, float),
            };
            let kind = match agg.kind {
                AggKind::CountStar | AggKind::Count | AggKind::CountDistinct => Ok(Agg::Count),
                AggKind::Sum | AggKind::Avg => numeric(Agg::SumInt, Agg::SumFloat),
                AggKind::Min => extreme(Agg::MinInt, Agg::MinFloat, Agg::MinText),
                AggKind::Max => extreme(Agg::MaxInt, Agg::MaxFloat, Agg::MaxText),
                AggKind::ApproxDistinct => numeric(Agg::Sketch, Agg::Sketch),
            }?;
            Ok(AggSpec {
                kind: kind_tag(agg.kind),
                column: agg.column.unwrap_or(u32::MAX),
                agg: kind,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Schema::new(keys.len(), float_keys, string_keys, specs)
        .and_then(|schema| schema.with_proofs(proofs(&keys, aggregates, catalog)))
        .map_err(Unsupported::Config)
}

/// What the catalog proves of a job's values ([`Proofs`]): an INT32 key part fits 4 bytes, a
/// column whose definition level is 0 (REQUIRED) is never NULL, and a SUM, MIN, MAX or sketch
/// of such a column, plus its constant, counts every row, as COUNT(*) does. Any other key part
/// takes 8 bytes: a hashed text value is an 8-byte integer. No COUNT of a column counts rows:
/// folded, a COUNT(DISTINCT) is one ([`folded`]).
fn proofs(keys: &[&CatalogColumn], aggregates: &[AggExpr], catalog: &[CatalogColumn]) -> Proofs {
    let key_widths = keys
        .iter()
        .map(|c| match c.physical {
            INT32 => 4,
            _ => 8,
        })
        .collect();
    let required = |id: Option<u32>| {
        id.and_then(|id| catalog.get(id as usize))
            .is_some_and(|c| c.max_def == 0)
    };
    let counts_rows = aggregates
        .iter()
        .map(|agg| match agg.kind {
            AggKind::CountStar => true,
            AggKind::Count | AggKind::CountDistinct => false,
            _ => required(agg.column),
        })
        .collect();
    let nullable = keys.iter().enumerate().filter(|(_, c)| c.may_be_null());
    Proofs {
        key_widths,
        nullable_keys: nullable.fold(0, |mask, (part, _)| mask | 1 << part),
        counts_rows,
    }
}

/// The most groups, and their key and sketch arenas, for which `bytes` (of groups, key bytes
/// and sketch bytes) fits `target`; at least one group, or [`MIN_STRING_GROUPS`] with string
/// keys, past the target if need be. One group with a longest key and sketches is the bound
/// below which a spill could not progress, and [`MIN_TARGET`] holds it for fixed keys.
fn table_size(
    schema: &Schema,
    target: usize,
    mut bytes: impl FnMut(usize, usize, usize) -> Result<usize, ConfigError>,
) -> (usize, usize, usize) {
    let mut fits = |groups: usize| {
        bytes(
            groups,
            key_bytes(schema, groups),
            sketch_bytes(schema, groups),
        )
        .is_ok_and(|bytes| bytes <= target)
    };
    // `fits` holds up to some count and fails above it; the answer is in `lo..=hi`, or the
    // floor `lo` when nothing fits.
    let least = match schema.string_parts() {
        0 => 1,
        _ => MIN_STRING_GROUPS,
    };
    let (mut lo, mut hi) = (least, u32::MAX as usize - 1);
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        if fits(mid) {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    (lo, key_bytes(schema, lo), sketch_bytes(schema, lo))
}

/// The arena of held states planned for `groups` groups: [`SKETCH_BYTES`] a group for each
/// approx distinct and [`TEXT_BYTES`] for each text MIN or MAX, and never less than a reducer
/// takes ([`Config::min_sketch_bytes`]).
fn sketch_bytes(schema: &Schema, groups: usize) -> usize {
    let per_group = schema.aggs().iter().filter_map(|agg| agg.held());
    let per_group: usize = per_group
        .map(|kind| match kind {
            Kind::Sketch => SKETCH_BYTES,
            Kind::Text => TEXT_BYTES,
        })
        .sum();
    groups
        .saturating_mul(per_group)
        .max(Config::min_sketch_bytes(schema))
}

/// The key arena planned for `groups` groups ([`Config::key_bytes`]): for keys with a string
/// part, their fixed part and [`STRING_KEY_BYTES`] a group, and one longest key on top. Packed
/// keys take their length a group in no arena, so they plan only the least a config takes.
fn key_bytes(schema: &Schema, groups: usize) -> usize {
    match schema.packing() {
        Packing::Fixed(_) => schema.max_key_bytes(),
        Packing::Canonical => groups
            .saturating_mul(schema.key_fixed() + STRING_KEY_BYTES)
            .saturating_add(schema.max_key_bytes()),
    }
}

#[cfg(test)]
mod tests;
