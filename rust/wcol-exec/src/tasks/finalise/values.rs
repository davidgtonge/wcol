//! Final values: the merged groups of a finaliser's reducer, partial frames of its output schema,
//! as the rows the row tail reads, one per group. Each frame's groups are written into plain
//! columns as the frame lands, borrowed where it lies, so a group is held once, in the form the
//! rows take, and no frame is kept. The rules (the goldens, recorded from the old engine's
//! finaliser, hold them):
//!
//! - keys at columns `0..k`, then each aggregate's SQL value at `k + i`, then each computed
//!   value ([`GroupValue`]) after them: a sum's of its base's type, a key's an integer key's,
//!   an expression's ([`Apply`]) a float where it divides or reads one, else an exact integer;
//! - rows of the groups the plan's keep keeps, as HAVING does, in its [order](GroupOrder): its
//!   sort, then group-key order (NULL first, then by value), so the result does not depend on
//!   how groups were split across frames. An order
//!   with no sort streams instead: each take is a frame's rows, in group-key order within it,
//!   and under a limit, the groups within it as they land: a LIMIT without ORDER BY may return
//!   any rows (see [`FinalValues::streams`] for how its columns are typed);
//! - a count (COUNT(*), COUNT, COUNT(DISTINCT), approx distinct's rounded estimate) is `i64`
//!   and never NULL;
//! - an integer SUM, MIN or MAX is `i64`, or exact decimal text when a SUM outgrows it; AVG and
//!   float aggregates are `f64`; any of these over no rows is NULL. A float SUM, MIN or MAX
//!   column whose every group is empty is typed as an integer, as the recorded answers have it;
//! - a key column is typed by its first non-NULL value, `i64` when all are NULL, or by the
//!   schema when there are no rows (which no step or sink sees: the tail drops empty batches).
//!
//! A sort with a limit keeps its rows as the groups land: past twice the rows it keeps (or
//! twice [`HELD_ROWS`]) it drops all but the best, so it holds that many groups and a frame,
//! not every group. From then on, a group that lands behind the worst row kept is dropped as it
//! lands: it can never be among the best. Each column is still typed by every group, as above:
//! what the dropped groups said of their columns is noted before they go.
//!
//! A query without GROUP BY always has one row, its counts 0 and the rest NULL: the reducer
//! outputs it.

use wcol_aggregate::agg;
use wcol_aggregate::agg::{Agg, Moments, State};
use wcol_aggregate::arena::Kind;
use wcol_aggregate::frame;
use wcol_aggregate::frame::{DecodeError, Origin, Rows};
use wcol_aggregate::pack::MAX_FIXED;
use wcol_aggregate::schema::{read_key, Part, Schema};
use wcol_aggregate::stream::MAX_PAYLOAD;
use wcol_aggregate::{sketch, text};

use crate::kernels::sort::{
    cmp_rows, plain_col, push_bytes, push_decimal_text, push_ordered, push_resolved_null, ColData,
    PlainCol, Resolved, RowSortKey,
};
use crate::tasks::finalise::coordinator::CoordinatorStep;
use wcol_data::OwnedWcolBatch;

use crate::program::aggregates::{KIND_STDDEV_POP, KIND_STDDEV_SAMP, KIND_VAR_SAMP};
use crate::program::types::{AddMultiple, Apply, GroupValue, Num, Operand, ValueOp};
use crate::tasks::reduce::frames;

const SUM: u8 = 2;
const MIN: u8 = 4;
const MAX: u8 = 5;
const AVG: u8 = 3;

/// A limit of `n` rows drops groups once it holds `2 * max(n, HELD_ROWS)`: each pass over the
/// groups held then drops at least as many as it keeps. A pass sorts the groups held; after
/// it, only groups ahead of the worst kept are held, so in most orders passes are rare and
/// small.
const HELD_ROWS: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValuesError {
    /// A frame of the reducer's output that does not decode: a reducer bug.
    Frame(DecodeError),
    /// Rows the batch cannot hold, such as text past 4 GiB.
    Batch(String),
    /// A computed value that does not fit an `i128`, as an integer sum's state must.
    Aggregate(wcol_aggregate::agg::AggError),
}

/// The rows a merge's groups become: those whose truth in column `keep` is true, as HAVING
/// keeps them; in the plan's sort, its ties in group-key order, as the stable sort over rows in
/// that order broke them; then those past `skip`, at most `fetch`.
pub(crate) struct GroupOrder {
    keep: Option<u32>,
    sort: Vec<RowSortKey>,
    skip: u64,
    fetch: Option<u64>,
}

impl GroupOrder {
    /// Every group, in group-key order.
    pub(crate) const KEYS: Self = Self {
        keep: None,
        sort: Vec::new(),
        skip: 0,
        fetch: None,
    };

    /// The order a merge's final values take from `steps`, and the steps left to its tail: the
    /// first keep, the first sort and the first limit, with only projections before them. A
    /// projection keeps its columns' ids and the rows' order, so it may run after them.
    pub(crate) fn split(
        steps: &[CoordinatorStep],
    ) -> Result<(Self, Vec<&CoordinatorStep>), String> {
        let mut order = Self::KEYS;
        let mut rest = Vec::with_capacity(steps.len());
        for (at, step) in steps.iter().enumerate() {
            match step {
                CoordinatorStep::Project(_) => rest.push(step),
                CoordinatorStep::Keep(column) if order.keep.is_none() => order.keep = Some(*column),
                CoordinatorStep::Sort(keys) if order.sort.is_empty() => {
                    if keys.is_empty() {
                        return Err("sort needs a key".to_string());
                    }
                    order.sort = keys.iter().map(RowSortKey::of).collect::<Result<_, _>>()?;
                }
                CoordinatorStep::Limit { skip, fetch } => {
                    (order.skip, order.fetch) = (*skip, *fetch);
                    rest.extend(&steps[at + 1..]);
                    break;
                }
                _ => {
                    rest.extend(&steps[at..]);
                    break;
                }
            }
        }
        Ok((order, rest))
    }

    /// The order a stream's final values take from `steps`, their leading keep, and the steps
    /// left to its tail. A sort or limit stays with the tail, which refuses it: one stream is a
    /// partition of the groups.
    pub(crate) fn of_stream(steps: &[CoordinatorStep]) -> (Self, Vec<&CoordinatorStep>) {
        let (keep, rest) = match steps {
            [CoordinatorStep::Keep(column), rest @ ..] => (Some(*column), rest),
            _ => (None, steps),
        };
        let order = Self { keep, ..Self::KEYS };
        (order, rest.iter().collect())
    }
}

/// What the groups since the last take, kept or dropped, said of a column's type.
#[derive(Clone, Copy, Default)]
struct Seen {
    /// Some group's value is not NULL: noted where a NULL in every group retypes the column.
    present: bool,
    /// Some group's value is an integer past `i64`: noted for a wide integer column.
    past_i64: bool,
}

/// The groups of the frames pushed so far that the order keeps, as final values: a plain
/// column per key part, then one per aggregate and one per computed value, in the sort
/// kernel's form, which orders and writes them.
pub(crate) struct FinalValues {
    schema: Schema,
    computed: Vec<GroupValue>,
    /// Each column's type, and whether it is an integer one when its every row is NULL: typed
    /// by its first non-NULL value (a key part), or as the recorded answers have it (a float
    /// SUM, MIN or MAX).
    kinds: Vec<(Resolved, bool)>,
    columns: Vec<PlainCol>,
    rows: usize,
    /// The rows' order, on column slots: the plan's sort, then the group key's parts.
    order: Vec<(usize, RowSortKey)>,
    skip: usize,
    /// At most how many rows past `skip` the rows are; `None`: every one.
    fetch: Option<usize>,
    /// The groups a streaming order has seen: it keeps those at `skip..skip + fetch`.
    landed: usize,
    /// The column of the truth that keeps a group, if any: a group it does not keep is dropped
    /// as it lands, before any order or limit sees it.
    keep: Option<usize>,
    /// The worst row the last pass kept: a group that lands behind it is dropped as it lands.
    /// `None` before a pass, and after a take.
    worst: Option<usize>,
    seen: Vec<Seen>,
}

impl FinalValues {
    /// No groups yet, of frames of `schema`, the reducer's output schema, with the values
    /// `computed` for each group, to become rows in `order`, whose keep and sort must be on its
    /// columns, its keep a truth's.
    pub(crate) fn new(
        schema: Schema,
        computed: Vec<GroupValue>,
        order: GroupOrder,
    ) -> Result<Self, String> {
        let mut kinds = kinds(&schema);
        let (parts, aggregates) = (schema.key_parts(), schema.aggs().len());
        for &value in &computed {
            let kind = value_kind(value, &kinds, parts, aggregates)
                .ok_or_else(|| format!("{value:?} reads no number of its group"))?;
            kinds.push(kind);
        }
        let keep = order.keep.map(|column| column as usize);
        if keep.is_some_and(|column| kinds.get(column).map(|kind| kind.0) != Some(Resolved::I64)) {
            return Err(format!("keep column {keep:?} is not a truth"));
        }
        if let Some(key) = order
            .sort
            .iter()
            .find(|key| key.column as usize >= kinds.len())
        {
            return Err(format!("sort column {} was not decoded", key.column));
        }
        let group_key = (0..schema.key_parts()).map(|part| {
            let key = RowSortKey {
                column: part as u32,
                descending: false,
                nulls_first: true,
            };
            (part, key)
        });
        let sort = order.sort.iter().map(|key| (key.column as usize, *key));
        let at_most = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
        Ok(Self {
            columns: empty(&kinds),
            seen: vec![Seen::default(); kinds.len()],
            kinds,
            rows: 0,
            order: sort.chain(group_key).collect(),
            skip: at_most(order.skip),
            fetch: order.fetch.map(at_most),
            landed: 0,
            keep,
            worst: None,
            schema,
            computed,
        })
    }

    /// Write the groups of `payload`, a partial frame from `origin`, onto the columns. Nothing
    /// of it is kept: a sketch is read to its estimate here.
    pub(crate) fn push(&mut self, payload: &[u8], origin: Origin) -> Result<(), ValuesError> {
        let frame = frames::decode(&self.schema, payload, origin).map_err(ValuesError::Frame)?;
        self.push_groups(frame.groups())
    }

    /// `groups`, of the schema, read where they lie: a decoded frame's, or those of a reducer's
    /// output frame. Their keys are as the schema's tables store them.
    pub(crate) fn push_groups(&mut self, mut groups: impl Rows) -> Result<(), ValuesError> {
        let (rw, mut canonical) = (self.schema.row_words(), [0; MAX_FIXED]);
        let streams = self.streams();
        // Under a keep, which groups land within a streaming limit is known as each is kept.
        let window = streams && self.keep.is_none();
        let rows = if window {
            let window = |at: usize| at.saturating_sub(self.landed).min(groups.count());
            let rows = window(self.skip)..window(self.kept().unwrap_or(usize::MAX));
            self.landed = self.landed.saturating_add(groups.count());
            rows
        } else {
            0..groups.count()
        };
        for row in rows {
            let schema = &self.schema;
            let (keys, aggregates) = self.columns.split_at_mut(schema.key_parts());
            let key = schema.packing().unpack(groups.key(row), &mut canonical);
            for (part, column) in read_key(schema, key).zip(keys.iter_mut()) {
                push_part(column, part)?;
            }
            let (words, sketches) = groups.row(row, rw);
            let (states, computed) = aggregates.split_at_mut(schema.aggs().len());
            let cells = agg::spans(schema.aggs()).zip(schema.specs());
            for (((g, span), spec), column) in cells.zip(states.iter_mut()) {
                push_state(column, g, spec.kind, &words[span], sketches)?;
            }
            for (at, &value) in self.computed.iter().enumerate() {
                let (earlier, rest) = computed.split_at_mut(at);
                let column = &mut rest[0];
                match value {
                    GroupValue::AddMultiple(m) => push_computed(column, m, states)?,
                    GroupValue::KeyPlus { key, delta } => {
                        push_key_plus(column, &keys[key as usize], delta)?
                    }
                    GroupValue::Constant(value) => push_constant(column, value)?,
                    GroupValue::Apply(apply) => {
                        let read = |operand| match operand {
                            Operand::Key(at) => keys.get(at as usize).and_then(last_number),
                            Operand::Aggregate(at) => states.get(at as usize).and_then(last_number),
                            Operand::Computed(at) => earlier.get(at as usize).and_then(last_number),
                            Operand::Int(_) | Operand::Float(_) => None,
                        };
                        let value = apply.eval(read).map_err(ValuesError::Aggregate)?;
                        push_number(column, value)?;
                    }
                }
            }
            self.rows += 1;
            let last = self.rows - 1;
            let kept = self.keep.is_none_or(|column| {
                last_number(&self.columns[column]).is_some_and(|truth| truth != Num::Int(0))
            });
            let dropped = if !kept {
                true
            } else if streams && !window {
                self.landed += 1;
                self.landed <= self.skip || self.kept().is_some_and(|n| self.landed > n)
            } else if self
                .worst
                .is_some_and(|worst| cmp_rows(&self.columns, &self.order, last, worst).is_ge())
            {
                self.note(last..self.rows);
                true
            } else {
                false
            };
            if dropped {
                self.rows = last;
                for column in &mut self.columns {
                    truncate(column, last);
                }
            }
        }
        if let Some(n) = self.kept().filter(|_| !self.streams()) {
            if self.rows >= n.max(HELD_ROWS).saturating_mul(2) {
                self.keep_best(n);
            }
        }
        Ok(())
    }

    /// The rows the order keeps of the groups pushed since the last take, in order; the columns
    /// start again empty.
    pub(crate) fn take(&mut self) -> Result<OwnedWcolBatch, ValuesError> {
        self.note(0..self.rows);
        let seen = std::mem::replace(&mut self.seen, vec![Seen::default(); self.kinds.len()]);
        let mut columns = std::mem::replace(&mut self.columns, empty(&self.kinds));
        let rows = std::mem::take(&mut self.rows);
        self.worst = None;
        // A streaming order's groups are already those its limit keeps.
        let (from, end) = if self.streams() {
            (0, rows)
        } else {
            let end = self.kept().map_or(rows, |n| n.min(rows));
            (self.skip.min(end), end)
        };
        let mut order: Vec<usize> = (0..rows).collect();
        order.sort_unstable_by(by(&columns, &self.order));
        let order = &order[from..end];
        // A take that streams sees one frame's groups: a column of NULLs there may not be one
        // in every group, so it keeps the schema's type, which a Parquet sink's column takes.
        let retype = rows > 0 && !self.streams();
        for ((column, &(_, null_integer)), seen) in columns.iter_mut().zip(&self.kinds).zip(&seen) {
            if retype && null_integer && !seen.present {
                column.data = ColData::I64(vec![0; rows]);
            }
        }
        let mut batch = OwnedWcolBatch::empty();
        for (column, seen) in columns.iter().zip(&seen) {
            match &column.data {
                ColData::Wide(values) if seen.past_i64 => {
                    push_decimal_text(&mut batch, column, values, order)
                }
                _ => push_ordered(&mut batch, column, order),
            }
            .map_err(ValuesError::Batch)?;
        }
        batch
            .set_row_count(order.len())
            .map_err(|e| ValuesError::Batch(e.to_string()))?;
        Ok(batch)
    }

    /// Whether each frame's rows may go on as it lands: an order of groups (a query without
    /// GROUP BY has one row) with no sort, whose rows across frames come in the frames' order;
    /// under a limit, the groups that land within it. Such a take sees one frame's groups, so a
    /// column of NULLs keeps the schema's type rather than becoming an integer one, and a SUM is
    /// text in a frame where some group's outgrows `i64`.
    pub(crate) fn streams(&self) -> bool {
        let groups = self.schema.key_parts();
        let sorts = self.order.len() > groups;
        groups > 0 && !sorts
    }

    /// What the rows held may take until they leave, besides what [`frame_bytes`] counts for
    /// the frame that lands next: their columns' vectors, which that frame may double, an
    /// entry a row in the order a pass or the take sorts, and each row again, its text
    /// included, in the batch the take writes. Only a sort of groups holds rows past a frame:
    /// an order that streams takes each frame's rows as it lands, and a query without GROUP BY
    /// has one group, both within what `frame_bytes` counts.
    pub(crate) fn held_bytes(&self) -> usize {
        if self.schema.key_parts() == 0 || self.streams() {
            return 0;
        }
        let vectors: usize = self.columns.iter().map(vector_bytes).sum();
        let text: usize = self
            .columns
            .iter()
            .map(|column| match &column.data {
                ColData::Bytes { bytes, .. } => bytes.len(),
                ColData::I64(_) | ColData::F64(_) | ColData::Wide(_) => 0,
            })
            .sum();
        let row = size_of::<usize>() + row_width(&self.kinds, true);
        vectors + self.rows * row + text
    }

    /// At most how many rows the order keeps: past `skip`, at most `fetch`.
    fn kept(&self) -> Option<usize> {
        self.fetch.map(|fetch| self.skip.saturating_add(fetch))
    }

    /// Keep the best `n` of the rows held, fewer than there are, note what the rest said of
    /// their columns, and remember the worst kept.
    fn keep_best(&mut self, n: usize) {
        self.note(0..self.rows);
        let mut kept: Vec<usize> = (0..self.rows).collect();
        kept.sort_unstable_by(by(&self.columns, &self.order));
        let worst = n.checked_sub(1).map(|last| kept[last]);
        // The best, ascending, for `retain`: marked rather than sorted again.
        let mut keep = vec![false; self.rows];
        for &row in &kept[..n] {
            keep[row] = true;
        }
        kept.clear();
        kept.extend((0..self.rows).filter(|&row| keep[row]));
        for column in &mut self.columns {
            retain(column, &kept);
        }
        self.rows = n;
        self.worst = worst.map(|worst| kept.partition_point(|&row| row < worst));
    }

    /// Note what `rows` of those held say of the types of the columns that a NULL in every
    /// group, or an integer past `i64`, retypes.
    fn note(&mut self, rows: std::ops::Range<usize>) {
        let columns = self.columns.iter().zip(&self.kinds);
        for ((column, &(_, null_integer)), seen) in columns.zip(&mut self.seen) {
            if null_integer && !seen.present {
                seen.present = column.nulls[rows.clone()].iter().any(|&v| v != 0);
            }
            if let ColData::Wide(values) = &column.data {
                let past = values[rows.clone()]
                    .iter()
                    .any(|&v| i64::try_from(v).is_err());
                seen.past_i64 = seen.past_i64 || past;
            }
        }
    }
}

/// Rows compared in `order`, on `columns`: the one comparator every select and sort here takes,
/// so each is one instance in the Wasm.
fn by<'a>(
    columns: &'a [PlainCol],
    order: &'a [(usize, RowSortKey)],
) -> impl Fn(&usize, &usize) -> std::cmp::Ordering + Copy + 'a {
    move |a, b| cmp_rows(columns, order, *a, *b)
}

/// Drop the rows of `column` past its first `rows`.
fn truncate(column: &mut PlainCol, rows: usize) {
    column.nulls.truncate(rows);
    match &mut column.data {
        ColData::I64(values) => values.truncate(rows),
        ColData::F64(values) => values.truncate(rows),
        ColData::Wide(values) => values.truncate(rows),
        ColData::Bytes { offsets, bytes } => {
            offsets.truncate(rows + 1);
            bytes.truncate(offsets[rows] as usize);
        }
    }
}

/// Keep the rows `kept` names, ascending, in place: each moves down to its place among them.
fn retain(column: &mut PlainCol, kept: &[usize]) {
    fn retain_values<T: Copy>(values: &mut Vec<T>, kept: &[usize]) {
        for (to, &from) in kept.iter().enumerate() {
            values[to] = values[from];
        }
        values.truncate(kept.len());
    }
    retain_values(&mut column.nulls, kept);
    match &mut column.data {
        ColData::I64(values) => retain_values(values, kept),
        ColData::F64(values) => retain_values(values, kept),
        ColData::Wide(values) => retain_values(values, kept),
        ColData::Bytes { offsets, bytes } => {
            // Row `to`'s end is written over the start of a row at or past `to + 1`, which is
            // read before it unless every row before it stayed where it was.
            let mut end = 0;
            for (to, &from) in kept.iter().enumerate() {
                let span = offsets[from] as usize..offsets[from + 1] as usize;
                let len = span.len();
                bytes.copy_within(span, end);
                end += len;
                offsets[to + 1] = end as u32;
            }
            offsets.truncate(kept.len() + 1);
            bytes.truncate(end);
        }
    }
}

/// Each column's kind, keys then aggregates, and whether it is typed as an integer when every
/// group's value is NULL.
fn kinds(schema: &Schema) -> Vec<(Resolved, bool)> {
    let keys = (0..schema.key_parts()).map(|part| {
        let bit = 1 << part;
        let kind = if schema.string_keys() & bit != 0 {
            Resolved::Bytes
        } else if schema.float_keys() & bit != 0 {
            Resolved::F64
        } else {
            Resolved::I64
        };
        (kind, true)
    });
    let aggregates = schema.aggs().iter().zip(schema.specs()).map(|(&g, spec)| {
        let extreme = matches!(spec.kind, SUM | MIN | MAX);
        match g {
            Agg::Count | Agg::Sketch => (Resolved::I64, false),
            Agg::MinText | Agg::MaxText => (Resolved::Bytes, false),
            Agg::SumInt | Agg::MinInt | Agg::MaxInt if extreme => (Resolved::Wide, false),
            Agg::SumInt | Agg::MinInt | Agg::MaxInt => (Resolved::F64, false),
            Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat | Agg::Moments => {
                (Resolved::F64, extreme)
            }
        }
    });
    keys.chain(aggregates).collect()
}

/// The longest decimal text of an `i128`, its sign included.
const DECIMAL_TEXT: usize = 40;

/// The most final values of `schema` and `computed` values hold at once for one frame of a
/// reducer's output, at most [`MAX_FRAME`](wcol_aggregate::stream::MAX_FRAME): what an order
/// with no sort holds, and what any order holds while a frame lands. A frame's rows go onto
/// the columns, whose vectors grow by doubling, so to at most twice what they hold; then, as a
/// take writes them out, their order and the output batch, sized to the rows, while the columns
/// are still held. A row costs `row` bytes in all, and each byte of its text 3: twice on the
/// columns, once in the batch. A wide SUM's output is an `i128` a row as it is read, then at
/// most [`DECIMAL_TEXT`] bytes a row, written through a vector that grows by doubling.
///
/// The frame's payload bounds both: each group takes `per_group` bytes of it with the
/// shortest key ([`frame::bytes`]), and one more for each byte of text past that. A cost linear
/// in rows and text bytes is then largest when every group's key is the shortest, or when one
/// group's text fills the frame.
pub(crate) fn frame_bytes(schema: &Schema, computed: usize) -> usize {
    let row = row_bytes(schema, computed);
    let empty = frame::bytes(schema, 0, 0, 0);
    let per_group = frame::bytes(schema, 1, schema.min_stored_key_bytes(), 0) - empty;
    let room = MAX_PAYLOAD - empty;
    let shortest_keys = (row * room).div_ceil(per_group);
    let longest_text = row + 3 * (room - per_group);
    shortest_keys.max(longest_text)
}

/// The room a merge whose values sort under a limit starts with, in its floor
/// ([`Merge::offer`](super::Merge::offer)): what [`FinalValues::held_bytes`] counts of the
/// rows held between frames, but for their text. Fewer than twice the limit, or [`HELD_ROWS`],
/// are held then, as a frame that lands past that keeps the best, and their vectors may have
/// grown, by doubling, to hold a frame's rows more, which [`frame_bytes`] bounds. Their text,
/// and the groups a sort without a limit holds, grow the room by grants. `None` past what an
/// address holds.
pub(crate) fn sort_room(schema: &Schema, computed: usize, order: &GroupOrder) -> Option<usize> {
    let fetch = match order.fetch {
        Some(fetch) if schema.key_parts() > 0 && !order.sort.is_empty() => fetch,
        _ => return Some(0),
    };
    let kept = usize::try_from(order.skip.checked_add(fetch)?).ok()?;
    let held = kept.max(HELD_ROWS).checked_mul(2)?;
    held.checked_mul(row_bytes(schema, computed))?
        .checked_add(frame_bytes(schema, computed))
}

/// What a row of final values of `schema` and `computed` values takes but for its text: on
/// the columns, twice, as their vectors grow by doubling; its entry in the order a take or a
/// pass sorts; and in the batch a take writes.
fn row_bytes(schema: &Schema, computed: usize) -> usize {
    let mut kinds = kinds(schema);
    kinds.extend(std::iter::repeat_n((Resolved::Wide, false), computed));
    2 * row_width(&kinds, false) + size_of::<usize>() + row_width(&kinds, true)
}

/// The most a row of columns of `kinds` takes but for its text, a byte for its NULL and its
/// value: on the columns, or (`out`) in the batch a take writes, where a wide SUM may be
/// decimal text written through a vector that grows by doubling.
fn row_width(kinds: &[(Resolved, bool)], out: bool) -> usize {
    let cell = |kind: Resolved| match (kind, out) {
        (Resolved::I64 | Resolved::F64, _) => 8,
        (Resolved::Bytes, _) => size_of::<u32>(),
        (Resolved::Wide, false) => size_of::<i128>(),
        (Resolved::Wide, true) => size_of::<i128>() + size_of::<u32>() + 2 * DECIMAL_TEXT,
    };
    kinds.iter().map(|&(kind, _)| 1 + cell(kind)).sum()
}

/// What `column`'s vectors may take once more rows land on them: as much as they hold room
/// for, or, should they grow, by doubling, twice what they hold.
fn vector_bytes(column: &PlainCol) -> usize {
    fn most<T>(values: &Vec<T>) -> usize {
        values.capacity().max(2 * values.len()) * size_of::<T>()
    }
    most(&column.nulls)
        + match &column.data {
            ColData::I64(values) => most(values),
            ColData::F64(values) => most(values),
            ColData::Wide(values) => most(values),
            ColData::Bytes { offsets, bytes } => most(offsets) + most(bytes),
        }
}

/// The value `computed` of the row just pushed onto `states`, the aggregates' columns, onto
/// `column`: NULL where its base is.
fn push_computed(
    column: &mut PlainCol,
    computed: AddMultiple,
    states: &[PlainCol],
) -> Result<(), ValuesError> {
    use wcol_aggregate::agg::AggError;
    let (base, times) = (
        &states[computed.base as usize],
        &states[computed.times as usize],
    );
    let (ColData::Wide(values), ColData::Wide(sums), ColData::I64(counts)) =
        (&mut column.data, &base.data, &times.data)
    else {
        return Err(ValuesError::Batch("a computed value's types".into()));
    };
    let (Some(&sum), Some(&count), Some(&present)) =
        (sums.last(), counts.last(), base.nulls.last())
    else {
        return Err(ValuesError::Batch("a computed value of no row".into()));
    };
    let value = match present {
        0 => 0,
        _ => i128::from(computed.factor)
            .checked_mul(i128::from(count))
            .and_then(|multiple| sum.checked_add(multiple))
            .ok_or(ValuesError::Aggregate(AggError::Overflow))?,
    };
    values.push(value);
    column.nulls.push(present);
    Ok(())
}

/// The key `key`'s value of the row just pushed plus `delta` onto `column`: NULL where the
/// key is.
fn push_key_plus(column: &mut PlainCol, key: &PlainCol, delta: i64) -> Result<(), ValuesError> {
    let (ColData::I64(values), ColData::I64(keys)) = (&mut column.data, &key.data) else {
        return Err(ValuesError::Batch("a computed key's types".into()));
    };
    let (Some(&value), Some(&present)) = (keys.last(), key.nulls.last()) else {
        return Err(ValuesError::Batch("a computed key of no row".into()));
    };
    let sum = match present {
        0 => 0,
        _ => value.checked_add(delta).ok_or(ValuesError::Aggregate(
            wcol_aggregate::agg::AggError::Overflow,
        ))?,
    };
    values.push(sum);
    column.nulls.push(present);
    Ok(())
}

/// The column a computed `value` is, after columns of `kinds`: keys at `..parts`, then
/// `aggregates` aggregates, then the values computed before it. `None` where it reads a column
/// it cannot: past them, of text, or not the integers a sum or key adds to.
fn value_kind(
    value: GroupValue,
    kinds: &[(Resolved, bool)],
    parts: usize,
    aggregates: usize,
) -> Option<(Resolved, bool)> {
    let (keys, rest) = kinds.split_at(parts);
    let (aggregates, values) = rest.split_at(aggregates.min(rest.len()));
    let kind = |kinds: &[(Resolved, bool)], at: u32| kinds.get(at as usize).map(|kind| kind.0);
    let number = |operand| {
        match operand {
            Operand::Key(at) => kind(keys, at),
            Operand::Aggregate(at) => kind(aggregates, at),
            Operand::Computed(at) => kind(values, at),
            Operand::Int(_) => Some(Resolved::I64),
            Operand::Float(_) => Some(Resolved::F64),
        }
        .filter(|kind| *kind != Resolved::Bytes)
    };
    let (wide, int) = (Some(Resolved::Wide), Some(Resolved::I64));
    match value {
        GroupValue::AddMultiple(m) => (kind(aggregates, m.base) == wide
            && kind(aggregates, m.times) == int)
            .then_some((Resolved::Wide, false)),
        GroupValue::KeyPlus { key, .. } => {
            (kind(keys, key) == int).then_some((Resolved::I64, true))
        }
        GroupValue::Constant(_) => Some((Resolved::I64, true)),
        GroupValue::Apply(Apply { op, left, right }) => {
            // An integer's ROUND is itself, which to places before its point it is not.
            let before_point = op == ValueOp::Round && matches!(right, Operand::Int(..0));
            let (left, right) = (number(left)?, number(right)?);
            if before_point && left != Resolved::F64 {
                return None;
            }
            let kind = match op {
                ValueOp::Compare(_) | ValueOp::And | ValueOp::Or => Resolved::I64,
                _ if op.floats(left == Resolved::F64, right == Resolved::F64) => Resolved::F64,
                _ => Resolved::Wide,
            };
            Some((kind, false))
        }
    }
}

/// The value of the row just pushed onto `column`, `None` where it is NULL or text.
fn last_number(column: &PlainCol) -> Option<Num> {
    if *column.nulls.last()? == 0 {
        return None;
    }
    match &column.data {
        ColData::I64(values) => values.last().map(|&value| Num::Int(value.into())),
        ColData::Wide(values) => values.last().map(|&value| Num::Int(value)),
        ColData::F64(values) => values.last().map(|&value| Num::Float(value)),
        ColData::Bytes { .. } => None,
    }
}

/// A computed `value` onto `column`, of the type [`value_kind`] gave it.
fn push_number(column: &mut PlainCol, value: Option<Num>) -> Result<(), ValuesError> {
    let Some(value) = value else {
        return push_resolved_null(column).map_err(ValuesError::Batch);
    };
    match (&mut column.data, value) {
        (ColData::Wide(values), Num::Int(value)) => values.push(value),
        (ColData::I64(values), Num::Int(value @ (0 | 1))) => values.push(value as i64),
        (ColData::F64(values), Num::Float(value)) => values.push(value),
        // A COALESCE of an integer before a float.
        (ColData::F64(values), Num::Int(value)) => values.push(value as f64),
        _ => return Err(ValuesError::Batch("a computed value's types".into())),
    }
    column.nulls.push(1);
    Ok(())
}

fn push_constant(column: &mut PlainCol, value: i64) -> Result<(), ValuesError> {
    let ColData::I64(values) = &mut column.data else {
        return Err(ValuesError::Batch("a constant key's type".into()));
    };
    values.push(value);
    column.nulls.push(1);
    Ok(())
}

fn empty(kinds: &[(Resolved, bool)]) -> Vec<PlainCol> {
    kinds
        .iter()
        .enumerate()
        .map(|(id, &(kind, _))| plain_col(id as u32, kind))
        .collect()
}

/// A key part onto its column, of the part's type (the schema's).
fn push_part(column: &mut PlainCol, part: Part<'_>) -> Result<(), ValuesError> {
    let pushed = match (part, &mut column.data) {
        (Part::Null, _) => push_resolved_null(column),
        (Part::Bytes(bytes), ColData::Bytes { .. }) => push_bytes(column, bytes, 1),
        (Part::Int(value), ColData::I64(values)) => {
            values.push(value);
            column.nulls.push(1);
            Ok(())
        }
        (Part::Float(value), ColData::F64(values)) => {
            values.push(value);
            column.nulls.push(1);
            Ok(())
        }
        _ => Err("a key part is not its schema's type".to_string()),
    };
    pushed.map_err(ValuesError::Batch)
}

/// A variance or standard deviation, `kind`: NULL of no value, and of a sample of one.
fn spread(kind: u8, Moments { count, squares, .. }: Moments) -> Option<f64> {
    let sample = matches!(kind, KIND_VAR_SAMP | KIND_STDDEV_SAMP);
    let over = count.checked_sub(u64::from(sample)).filter(|&n| n > 0)?;
    let variance = squares / over as f64;
    Some(match kind {
        KIND_STDDEV_POP | KIND_STDDEV_SAMP => variance.sqrt(),
        _ => variance,
    })
}

/// An aggregate's SQL value onto its column: its state in `words`, a held state's bytes (a
/// sketch, a text value) in `sketches`.
fn push_state(
    column: &mut PlainCol,
    g: Agg,
    kind: u8,
    words: &[u64],
    sketches: &[u8],
) -> Result<(), ValuesError> {
    let state = agg::read(g, words);
    let count = state.count();
    let present = u8::from(count > 0);
    match &mut column.data {
        ColData::I64(values) => {
            values.push(match (g, count) {
                (_, 0) => 0,
                (Agg::Sketch, _) => sketch::estimate(agg::held_in(
                    wcol_aggregate::arena::Kind::Sketch,
                    words,
                    sketches,
                ))
                .round() as i64,
                (_, count) => count as i64,
            });
            column.nulls.push(1);
        }
        ColData::Wide(values) => {
            values.push(match state {
                State::Int { count: 1.., value } => value,
                _ => 0,
            });
            column.nulls.push(present);
        }
        ColData::F64(values) => {
            if let State::Moments(moments) = state {
                let value = spread(kind, moments);
                values.push(value.unwrap_or(0.0));
                column.nulls.push(u8::from(value.is_some()));
                return Ok(());
            }
            values.push(match (state, kind) {
                (State::Int { count: 0, .. } | State::Float { count: 0, .. }, _) => 0.0,
                (State::Int { count, value }, AVG) => value as f64 / count as f64,
                (State::Float { count, value }, AVG) => value / count as f64,
                (State::Float { value, .. }, _) => value,
                (State::Int { value, .. }, _) => value as f64,
                (State::Count(_) | State::Moments(_), _) => 0.0,
            });
            column.nulls.push(present);
        }
        ColData::Bytes { .. } => {
            let value = match g {
                Agg::MinText | Agg::MaxText => {
                    text::value(agg::held_in(Kind::Text, words, sketches))
                }
                _ => return Err(ValuesError::Batch("an aggregate's column is text".into())),
            };
            push_bytes(column, value, present).map_err(ValuesError::Batch)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
