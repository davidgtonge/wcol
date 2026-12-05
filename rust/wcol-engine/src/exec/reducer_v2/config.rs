//! Hash reducer programs run by reducer v2 (`wcol-reducer-v2`): the program's v2 [`Config`].
//!
//! The planner gives a reducer `OP_HASH_REDUCER_V2` only when [`config`] accepts its program
//! (`wcol-reducer-v2/docs/hosting.md`), so an error here when a program opens is a planning bug.

use wcol_reducer_v2::agg::Agg;
use wcol_reducer_v2::pwcl::{AggSpec, Schema};
use wcol_reducer_v2::stream::MAX_FRAME;
use wcol_reducer_v2::{table, Config, ConfigError, Limit, Reducer};

use crate::exec::graph_host::shared_spill_budget;
use crate::ir::{AggKind, CatalogColumn, ColumnKind};
use crate::ops::query::physical_type::is_float;
use crate::ops::query::{distinct_column, hashes_text_distinct, kind_tag};
use crate::program::{to_ir, HashReducerProgram};

/// Bytes per spill write and per merge read: the engine's smallest run read.
const IO_BYTES: usize = 256 * 1024;
const FAN_IN: usize = 16;
const MAX_RUNS: usize = 64;
/// Key bytes planned per group beyond the fixed part when the key has strings. A longer key
/// only fills the arena sooner, which spills sooner.
const STRING_KEY_BYTES: usize = 64;
/// Sketch bytes planned per group for each approx distinct: about 80 sparse entries. A group's
/// sketch costs its encoding, up to 16 KiB, and up to about twice that while it grows. Larger
/// sketches only fill the arena before the groups, near the target as the engine's reducer
/// spills; a larger constant would leave the arena unused when sketches are small, holding
/// fewer groups than the engine's reducer (`wcol-reducer-v2/docs/sparse-sketches.md`, stage 4).
const SKETCH_BYTES: usize = 256;
/// The least group target, as the engine's reducer's.
const MIN_TARGET: u64 = 64 * 1024;

/// Why v2 cannot run a hash reducer program.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unsupported {
    /// A `group_by` or aggregate column the catalog does not have.
    NoSuchColumn(u32),
    /// SUM, AVG, MIN, MAX or approx distinct of a column that is not a number.
    NotANumber(u32),
    /// v2 only runs with spill on (hosting decision 6).
    SpillOff,
    /// An aggregate the engine's reducer rejects too.
    Invalid(String),
    /// A schema, limit or size v2 rejects, such as more than 32 key parts.
    Config(ConfigError),
}

/// The v2 config for `program`, on a host whose group target is shared by `budget_share`
/// tasks. The target buys the group table; streams, merge blocks and run records are fixed,
/// and [`Reducer::bytes_for`] of the result counts them all.
pub fn config(program: &HashReducerProgram, budget_share: u32) -> Result<Config, Unsupported> {
    let (spill_target, _partition) = program.spill.ok_or(Unsupported::SpillOff)?;
    let schema = schema(program)?;
    let target = shared_spill_budget(spill_target, budget_share).max(MIN_TARGET);
    let target = usize::try_from(target).unwrap_or(usize::MAX);
    let (groups, key_bytes, sketch_bytes) = table_size(&schema, target);
    let config = Config {
        io_bytes: IO_BYTES.max(Config::min_io_bytes(&schema)),
        schema,
        inputs: program.producer_count as usize,
        stream_bytes: MAX_FRAME,
        groups,
        key_bytes,
        sketch_bytes,
        fan_in: FAN_IN,
        max_runs: MAX_RUNS,
        limit: Limit {
            skip: program.skip,
            fetch: program.fetch,
            rank: program.rank.map(|aggregate| aggregate as usize),
        },
    };
    Reducer::bytes_for(&config).map_err(Unsupported::Config)?;
    Ok(config)
}

/// The partials' schema, typed as the engine's partial aggregate types them: a text key part
/// is a string, a FLOAT or DOUBLE one a float; a FLOAT or DOUBLE column's SUM, MIN and MAX are
/// floats. A COUNT(DISTINCT)'s column is the last key part, an integer when the scans hash it.
/// An approx distinct is a sketch of a number column, as the scans only sketch numbers.
fn schema(program: &HashReducerProgram) -> Result<Schema, Unsupported> {
    let column = |id: u32| -> Result<&CatalogColumn, Unsupported> {
        program
            .catalog
            .get(id as usize)
            .ok_or(Unsupported::NoSuchColumn(id))
    };
    let ir = to_ir::aggregates(&program.aggregates).map_err(Unsupported::Invalid)?;
    let distinct = distinct_column(&ir).map_err(Unsupported::Invalid)?;
    let hashed = hashes_text_distinct(&program.group_by, &ir, distinct, &program.catalog);
    let keys = program
        .group_by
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
    let specs = ir
        .iter()
        .map(|ir| {
            let numeric = |int: Agg, float: Agg| {
                // `to_ir` gives every aggregate but COUNT(*) a column.
                let id = ir.column.ok_or(Unsupported::Invalid("no column".into()))?;
                match column(id)? {
                    c if c.kind != ColumnKind::Number => Err(Unsupported::NotANumber(id)),
                    c if is_float(c.physical) => Ok(float),
                    _ => Ok(int),
                }
            };
            let agg = match ir.kind {
                AggKind::CountStar | AggKind::Count | AggKind::CountDistinct => Ok(Agg::Count),
                AggKind::Sum | AggKind::Avg => numeric(Agg::SumInt, Agg::SumFloat),
                AggKind::Min => numeric(Agg::MinInt, Agg::MinFloat),
                AggKind::Max => numeric(Agg::MaxInt, Agg::MaxFloat),
                AggKind::ApproxDistinct => numeric(Agg::Sketch, Agg::Sketch),
            }?;
            Ok(AggSpec {
                kind: kind_tag(ir.kind),
                column: ir.column.unwrap_or(u32::MAX),
                agg,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Schema::new(keys.len(), float_keys, string_keys, specs).map_err(Unsupported::Config)
}

/// The most groups, and their key and sketch arenas, whose table fits `target` bytes.
/// [`MIN_TARGET`] holds several of the longest keys; one group with a longest key and
/// sketches is the bound below which a spill could not progress.
fn table_size(schema: &Schema, target: usize) -> (usize, usize, usize) {
    let strings = if schema.string_parts() > 0 {
        STRING_KEY_BYTES
    } else {
        0
    };
    let per_group = schema.key_fixed() + strings;
    let key_bytes = |groups: usize| groups.saturating_mul(per_group).max(schema.max_key_bytes());
    let sketch_bytes = |groups: usize| {
        let planned = groups.saturating_mul(schema.sketches() * SKETCH_BYTES);
        planned.max(schema.max_sketch_bytes())
    };
    let fits = |groups: usize| {
        let (keys, sketches) = (key_bytes(groups), sketch_bytes(groups));
        table::bytes_for(groups, keys, sketches, schema.row_words())
            .is_ok_and(|bytes| bytes <= target)
    };
    // `fits` holds up to some count and fails above it; the answer is in `lo..=hi`.
    let (mut lo, mut hi) = (1, u32::MAX as usize - 1);
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        if fits(mid) {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    (lo, key_bytes(lo), sketch_bytes(lo))
}

#[cfg(test)]
mod tests;
