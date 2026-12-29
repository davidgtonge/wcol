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
//!   with no sort streams instead: each take is a frame's rows, in group-key order within it, or
//!   as the reducer wrote them where the order is [free](GroupOrder::free), and under a limit,
//!   the groups within it as they land: a LIMIT without ORDER BY may return
//!   any rows (see [`FinalValues::streams`] for how its columns are typed);
//! - a count (COUNT(*), COUNT, COUNT(DISTINCT), approx distinct's rounded estimate) is `i64`
//!   and never NULL;
//! - an integer SUM, MIN or MAX is `i64`, or exact decimal text when a SUM outgrows it; AVG and
//!   float aggregates are `f64`; any of these over no rows is NULL, as a sample's variance of
//!   one row is. A float SUM, MIN or MAX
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
use wcol_aggregate::agg::Agg;
use wcol_aggregate::frame;
use wcol_aggregate::frame::{DecodeError, Origin, Rows};
use wcol_aggregate::pack::MAX_FIXED;
use wcol_aggregate::schema::{read_key, AggKind, KeyKind, Schema};
use wcol_aggregate::stream::MAX_PAYLOAD;

use crate::kernels::sort::{
    cmp_rows, ordered, ordered_decimals, ColData, PlainCol, Resolved, RowSortKey,
};
use crate::tasks::finalise::coordinator::CoordinatorStep;
use wcol_data::error::{WcolError, WcolResult};
use wcol_data::OwnedWcolBatch;

use crate::program::types::{GroupValue, KeyOrder, Num, Operand};
use crate::tasks::reduce::frames;

/// A limit of `n` rows drops groups once it holds `2 * max(n, HELD_ROWS)`: each pass over the
/// groups held then drops at least as many as it keeps. A pass sorts the groups held; after
/// it, only groups ahead of the worst kept are held, so in most orders passes are rare and
/// small.
const HELD_ROWS: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValuesError {
    /// A frame of the reducer's output that does not decode: a reducer bug.
    Frame(DecodeError),
    /// Rows the batch cannot hold, of the failure's class: text past 4 GiB is refused, a
    /// column of another type than its schema's a bug.
    Batch(WcolError),
    /// A computed value that does not fit an `i128`, as an integer sum's state must.
    Aggregate(wcol_aggregate::agg::AggError),
}

/// The rows a merge's groups become: those whose computed value `keep` is true, as HAVING
/// keeps them; in the plan's sort, its ties in group-key order, as the stable sort over rows in
/// that order broke them; then those past `skip`, at most `fetch`.
pub(crate) struct GroupOrder {
    keep: Option<u32>,
    sort: Vec<RowSortKey>,
    skip: u64,
    fetch: Option<u64>,
    /// Without a sort, a frame's rows need not be in group-key order.
    free: bool,
}

impl GroupOrder {
    /// Every group, in group-key order.
    pub(crate) const KEYS: Self = Self {
        keep: None,
        sort: Vec::new(),
        skip: 0,
        fetch: None,
        free: false,
    };

    /// The order a merge's final values take from `steps`, and the steps left to its tail: the
    /// first sort and the first limit, with only projections before them. A projection keeps its
    /// columns' ids and the rows' order, so it may run after them. No sort is left to the tail:
    /// a second, or one after the limit, is the planner's bug.
    pub(crate) fn split(steps: &[CoordinatorStep]) -> WcolResult<(Self, Vec<&CoordinatorStep>)> {
        let mut order = Self::KEYS;
        let mut rest = Vec::with_capacity(steps.len());
        for (at, step) in steps.iter().enumerate() {
            match step {
                CoordinatorStep::Project(_) => rest.push(step),
                CoordinatorStep::Sort(keys) if order.sort.is_empty() => {
                    if keys.is_empty() {
                        return Err("sort needs a key".into());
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
        // The tail reads a sum past i64 as the text it is written in: only this order knows
        // its sums' values, so a sort left to the tail could order one by its bytes.
        if rest
            .iter()
            .any(|step| matches!(step, CoordinatorStep::Sort(_)))
        {
            return Err("a merge sorts once, before any limit".into());
        }
        Ok((order, rest))
    }

    /// This order, of the groups that computed value `keep` is true of ([`Groups::keep`]).
    ///
    /// [`Groups::keep`]: crate::tasks::finalise::Groups::keep
    pub(crate) fn keeping(self, keep: Option<u32>) -> Self {
        Self { keep, ..self }
    }

    /// This order, of rows whose reader is promised only the order the plan's sort gives them:
    /// a Parquet file's. An answer's come in group-key order within a frame all the same.
    pub(crate) fn free(self) -> Self {
        Self { free: true, ..self }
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
    /// The rows' order, on column slots: the plan's sort, then the group key's parts. None where
    /// a frame's rows stay as they landed.
    order: Vec<(usize, RowSortKey)>,
    skip: usize,
    /// At most how many rows past `skip` the rows are; `None`: every one.
    fetch: Option<usize>,
    taking: Taking,
    /// The column of the truth that keeps a group, if any: a group it does not keep is dropped
    /// as it lands, before any order or limit sees it.
    keep: Option<usize>,
    seen: Vec<Seen>,
}

/// How the groups that land become rows, and where it is with them.
#[derive(Clone, Copy)]
enum Taking {
    /// An order of groups with no sort: each take is a frame's rows, those of the groups at
    /// `skip..skip + fetch` of the `landed` it has seen.
    Streams { landed: usize },
    /// Every other order: the groups are held, and `worst` is the worst row the last pass kept,
    /// behind which a group is dropped as it lands. `None` before a pass, and after a take.
    Sorts { worst: Option<usize> },
}

impl FinalValues {
    /// No groups yet, of frames of `schema`, the reducer's output schema, with the values
    /// `computed` for each group, to become rows in `order`, whose sort must be on its columns
    /// and its keep on a truth of `computed`.
    pub(crate) fn new(
        schema: Schema,
        computed: Vec<GroupValue>,
        order: GroupOrder,
    ) -> WcolResult<Self> {
        let mut kinds = kinds(&schema);
        let (parts, aggregates) = (schema.key_parts(), schema.aggs().len());
        for &value in &computed {
            let kind = value_kind(value, &kinds, parts, aggregates)
                .ok_or_else(|| format!("{value:?} reads no number of its group"))?;
            kinds.push(kind);
        }
        let keep = order.keep.map(|at| parts + aggregates + at as usize);
        if keep.is_some_and(|column| kinds.get(column).map(|kind| kind.0) != Some(Resolved::I64)) {
            return Err(format!("keep column {keep:?} is not a truth").into());
        }
        if let Some(key) = order
            .sort
            .iter()
            .find(|key| key.column as usize >= kinds.len())
        {
            return Err(format!("sort column {} was not decoded", key.column).into());
        }
        let unsorted = order.free && order.sort.is_empty();
        let ties = if unsorted { 0 } else { parts };
        let group_key = (0..ties).map(|part| {
            let key = RowSortKey {
                column: part as u32,
                order: KeyOrder {
                    descending: false,
                    nulls_first: true,
                },
            };
            (part, key)
        });
        // A query without GROUP BY has one row, which leaves once.
        let taking = match parts > 0 && order.sort.is_empty() {
            true => Taking::Streams { landed: 0 },
            false => Taking::Sorts { worst: None },
        };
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
            taking,
            keep,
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
        let (row_words, mut canonical) = (self.schema.row_words(), [0; MAX_FIXED]);
        for row in self.landing(groups.count()) {
            self.push_key(groups.key(row), &mut canonical)?;
            let (words, sketches) = groups.row(row, row_words);
            self.push_states(words, sketches)?;
        }
        if let Some(n) = self.kept().filter(|_| !self.streams()) {
            if self.rows >= n.max(HELD_ROWS).saturating_mul(2) {
                self.keep_best(n);
            }
        }
        Ok(())
    }

    /// A group's `key`, as the schema's tables store it, onto its columns, by way of `canonical`.
    fn push_key(&mut self, key: &[u8], canonical: &mut [u8; MAX_FIXED]) -> Result<(), ValuesError> {
        let schema = &self.schema;
        let key = schema.packing().unpack(key, canonical);
        for (part, column) in read_key(schema, key).zip(&mut self.columns) {
            push_part(column, part)?;
        }
        Ok(())
    }

    /// The states of the group whose key was just pushed onto their columns, and its computed
    /// values onto theirs; then the group stays or goes ([`Self::keeps_last`]).
    fn push_states(&mut self, words: &[u64], sketches: &[u8]) -> Result<(), ValuesError> {
        let schema = &self.schema;
        let (keys, aggregates) = self.columns.split_at_mut(schema.key_parts());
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
        if !self.keeps_last() {
            self.rows -= 1;
            for column in &mut self.columns {
                truncate(column, self.rows);
            }
        }
        Ok(())
    }

    /// Which of the next `count` groups to read: under a streaming limit, those within it.
    /// Under a keep too, that is known only as each is kept ([`Self::keeps_last`]).
    fn landing(&mut self, count: usize) -> std::ops::Range<usize> {
        let kept = self.kept().unwrap_or(usize::MAX);
        match &mut self.taking {
            Taking::Streams { landed } if self.keep.is_none() => {
                let within = |at: usize| at.saturating_sub(*landed).min(count);
                let rows = within(self.skip)..within(kept);
                *landed = landed.saturating_add(count);
                rows
            }
            Taking::Streams { .. } | Taking::Sorts { .. } => 0..count,
        }
    }

    /// Whether the group just pushed stays: one the keep keeps, within a streaming limit, or not
    /// behind the worst a sort's limit kept, which says what it said of the columns first.
    #[inline]
    fn keeps_last(&mut self) -> bool {
        let kept = self.keep.is_none_or(|column| {
            last_number(&self.columns[column]).is_some_and(|truth| truth != Num::Int(0))
        });
        if !kept {
            return false;
        }
        let most = self.kept();
        match &mut self.taking {
            // [`Self::landing`] read only those within it.
            Taking::Streams { .. } if self.keep.is_none() => true,
            Taking::Streams { landed } => {
                *landed += 1;
                *landed > self.skip && most.is_none_or(|n| *landed <= n)
            }
            Taking::Sorts { worst: None } => true,
            Taking::Sorts { worst: Some(worst) } => {
                let last = self.rows - 1;
                let ahead = cmp_rows(&self.columns, &self.order, last, *worst).is_lt();
                if !ahead {
                    self.note(last..self.rows);
                }
                ahead
            }
        }
    }

    /// The rows the order keeps of the groups pushed since the last take, in order; the columns
    /// start again empty.
    pub(crate) fn take(&mut self) -> Result<OwnedWcolBatch, ValuesError> {
        self.note(0..self.rows);
        let seen = std::mem::replace(&mut self.seen, vec![Seen::default(); self.kinds.len()]);
        let mut columns = std::mem::replace(&mut self.columns, empty(&self.kinds));
        let rows = std::mem::take(&mut self.rows);
        let kept = self.kept();
        let (from, end) = match &mut self.taking {
            // Its groups are already those its limit keeps.
            Taking::Streams { .. } => (0, rows),
            Taking::Sorts { worst } => {
                *worst = None;
                let end = kept.map_or(rows, |n| n.min(rows));
                (self.skip.min(end), end)
            }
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
        let made = (columns.iter().zip(&seen)).map(|(column, seen)| match &column.data {
            ColData::Wide(values) if seen.past_i64 => ordered_decimals(column, values, order),
            _ => ordered(&columns, column, order),
        });
        (made.collect::<Result<_, _>>())
            .and_then(|made| OwnedWcolBatch::of_rows(order.len(), made))
            .map_err(ValuesError::Batch)
    }

    /// Whether each frame's rows may go on as it lands: an order of groups (a query without
    /// GROUP BY has one row) with no sort, whose rows across frames come in the frames' order;
    /// under a limit, the groups that land within it. Such a take sees one frame's groups, so a
    /// column of NULLs keeps the schema's type rather than becoming an integer one, and a SUM is
    /// text in a frame where some group's outgrows `i64`.
    pub(crate) fn streams(&self) -> bool {
        matches!(self.taking, Taking::Streams { .. })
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
                ColData::I64(_) | ColData::F64(_) | ColData::Wide(_) | ColData::Picked { .. } => 0,
            })
            .sum();
        let row = size_of::<usize>() + row_width(&self.kinds, Lies::InBatch);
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
        let worst = worst.map(|worst| kept.partition_point(|&row| row < worst));
        self.taking = Taking::Sorts { worst };
    }

    /// Note what `rows` of those held say of the types of the columns that a NULL in every
    /// group, or an integer past `i64`, retypes.
    fn note(&mut self, rows: std::ops::Range<usize>) {
        let columns = self.columns.iter().zip(&self.kinds);
        for ((column, &(_, null_integer)), seen) in columns.zip(&mut self.seen) {
            if null_integer && !seen.present {
                seen.present = column.present[rows.clone()].iter().any(|&v| v != 0);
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
    column.present.truncate(rows);
    match &mut column.data {
        ColData::I64(values) => values.truncate(rows),
        ColData::F64(values) => values.truncate(rows),
        ColData::Wide(values) => values.truncate(rows),
        ColData::Bytes { offsets, bytes } => {
            offsets.truncate(rows + 1);
            bytes.truncate(offsets[rows] as usize);
        }
        ColData::Picked { rows: picked, .. } => picked.truncate(rows),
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
    retain_values(&mut column.present, kept);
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
        ColData::Picked { rows, .. } => retain_values(rows, kept),
    }
}

/// Each column's kind, keys then aggregates, and whether it is typed as an integer when every
/// group's value is NULL.
fn kinds(schema: &Schema) -> Vec<(Resolved, bool)> {
    let keys = (0..schema.key_parts()).map(|part| {
        let kind = match schema.key_kind(part) {
            KeyKind::Int => Resolved::I64,
            KeyKind::Float => Resolved::F64,
            KeyKind::String => Resolved::Bytes,
        };
        (kind, true)
    });
    let aggregates = schema.aggs().iter().zip(schema.specs()).map(|(&g, spec)| {
        // Whether its value is of its column's type, not worked out from it.
        let of_column = match spec.kind {
            AggKind::Sum | AggKind::Min | AggKind::Max => true,
            AggKind::CountStar
            | AggKind::Count
            | AggKind::CountDistinct
            | AggKind::ApproxDistinct
            | AggKind::Avg
            | AggKind::VarPop
            | AggKind::VarSamp => false,
        };
        match g {
            Agg::Count | Agg::Sketch => (Resolved::I64, false),
            Agg::MinText | Agg::MaxText => (Resolved::Bytes, false),
            Agg::SumInt | Agg::MinInt | Agg::MaxInt if of_column => (Resolved::Wide, false),
            Agg::SumInt | Agg::MinInt | Agg::MaxInt => (Resolved::F64, false),
            Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat | Agg::Codeviation => {
                (Resolved::F64, of_column)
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
    2 * row_width(&kinds, Lies::OnColumns) + size_of::<usize>() + row_width(&kinds, Lies::InBatch)
}

/// Where a row of final values lies.
#[derive(Clone, Copy)]
enum Lies {
    /// On the columns the values are held in.
    OnColumns,
    /// In the batch a take writes, where a wide SUM may be decimal text written through a
    /// vector that grows by doubling.
    InBatch,
}

/// The most a row of columns of `kinds` takes but for its text, a byte for its NULL and its
/// value, where it `lies`.
fn row_width(kinds: &[(Resolved, bool)], lies: Lies) -> usize {
    let cell = |kind: Resolved| match (kind, lies) {
        (Resolved::I64 | Resolved::F64, _) => 8,
        (Resolved::Bytes, _) => size_of::<u32>(),
        (Resolved::Wide, Lies::OnColumns) => size_of::<i128>(),
        (Resolved::Wide, Lies::InBatch) => size_of::<i128>() + size_of::<u32>() + 2 * DECIMAL_TEXT,
    };
    kinds.iter().map(|&(kind, _)| 1 + cell(kind)).sum()
}

/// What `column`'s vectors may take once more rows land on them: as much as they hold room
/// for, or, should they grow, by doubling, twice what they hold.
fn vector_bytes(column: &PlainCol) -> usize {
    fn most<T>(values: &Vec<T>) -> usize {
        values.capacity().max(2 * values.len()) * size_of::<T>()
    }
    most(&column.present)
        + match &column.data {
            ColData::I64(values) => most(values),
            ColData::F64(values) => most(values),
            ColData::Wide(values) => most(values),
            ColData::Bytes { offsets, bytes } => most(offsets) + most(bytes),
            ColData::Picked { rows, .. } => most(rows),
        }
}

mod push;
use push::{
    empty, last_number, push_computed, push_constant, push_key_plus, push_number, push_part,
    push_state, value_kind,
};
#[cfg(test)]
mod tests;
