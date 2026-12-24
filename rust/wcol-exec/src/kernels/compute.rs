//! Computed columns ([`ColumnExpr`]), a batch at a time. Each column writes its rows into
//! buffers opened once for a whole batch, in loops over typed slices with the expression and
//! the input's width chosen outside them. A dictionary column's expression is applied once an
//! entry, its rows keeping their ids: entries that become equal stay apart in the dictionary,
//! and a group is found by its value, never by its id. Text expressions are in [`text`],
//! arithmetic, casts and comparisons of numbers in [`number`], and of texts in [`compare`].

use std::mem;
use std::sync::Arc;

use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::emptied_views;
use wcol_data::error::WcolResult;
use wcol_data::mask::{for_each_set, words_for};

use wcol_data::{
    DictEntries, DictRef, DictionaryId, DictionaryValues, Entries, EntryKind, FloatValues,
    IntValues, WcolBatch, WcolColumn,
};

use crate::kernels::filter::BatchFilter;
use crate::program::compute::{Branch, ColumnExpr, Computed, TextMap, Type, Value};
use crate::program::row_id::{row_id, RowPosition};

mod case;
mod compare;
mod concat;
mod number;
mod text;
use case::Case;
use compare::TextCompare;
use concat::{Concat, DIGITS};
use number::Number;
pub use text::{parses, Growth, Regex, Replace, REGEX_BYTES};
use text::{seen_bytes, Text, TextView};

/// What a scan gives its computed columns: batches of up to `batch_rows` rows, dictionaries
/// of at most `dictionary_bytes`, and at most `text_bytes` of a text column's values a batch.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub batch_rows: usize,
    pub dictionary_bytes: usize,
    pub text_bytes: usize,
}

/// An `Arc<Vec<u8>>`'s block: its counts and the vector.
const ARC_BYTES: usize = 2 * size_of::<usize>() + size_of::<Vec<u8>>();

/// A scan's computed columns, in the order each may read the ones before it.
pub struct Computing {
    columns: Vec<Column>,
    /// Room for a batch's views with the computed ones, kept across batches.
    room: Vec<WcolColumn<'static>>,
}

/// The most text a batch of a column holds: its plain rows', and its dictionary's, the entries'
/// bytes and 4 bytes an entry.
#[derive(Clone, Copy, Debug, Default)]
struct Bound {
    rows: usize,
    dictionary: usize,
}

/// Each of `computed`'s [`Bound`]s, in order; a column the scan reads has `limits`'.
fn bounds(computed: &[Computed], limits: Limits) -> Vec<Bound> {
    let entries = limits.dictionary_bytes / 4;
    let most =
        |growth: Growth, len: usize, rows: usize| growth.most(len, rows).unwrap_or(usize::MAX);
    let mut bounds: Vec<Bound> = Vec::with_capacity(computed.len());
    for column in computed {
        let of = |id: u32| {
            let at = computed.iter().position(|column| column.id == id);
            at.and_then(|at| bounds.get(at).copied()).unwrap_or(Bound {
                rows: limits.text_bytes,
                dictionary: limits.dictionary_bytes,
            })
        };
        let bound = match &column.expr {
            ColumnExpr::Constant(Value::Text(text)) => Bound {
                rows: limits.batch_rows.saturating_mul(text.len()),
                dictionary: text.len() + size_of::<u32>(),
            },
            ColumnExpr::MapText { text, map } => {
                let (growth, input) = (Growth::of(map), of(*text));
                Bound {
                    rows: most(growth, input.rows, limits.batch_rows),
                    dictionary: most(growth, input.dictionary, entries),
                }
            }
            ColumnExpr::Case {
                branches,
                otherwise,
                of: Type::Text,
            } => (branches.iter().map(|branch| branch.then).chain(*otherwise))
                .map(of)
                .fold(Bound::default(), |sum, value| Bound {
                    rows: sum.rows.saturating_add(value.rows),
                    dictionary: sum.dictionary.saturating_add(value.dictionary),
                }),
            // An integer part writes at most its digits; the bound does not know which parts
            // the scan reads are integers, so it takes the larger.
            ColumnExpr::Concat { parts } => Bound {
                rows: (parts.iter())
                    .map(|&part| of(part).rows.max(limits.batch_rows * DIGITS))
                    .fold(0, usize::saturating_add),
                dictionary: 0,
            },
            _ => Bound::default(),
        };
        bounds.push(bound);
    }
    bounds
}

struct Column {
    id: u32,
    input: Input,
    /// The last batch's nulls.
    nulls: Vec<u8>,
    kind: Kind,
}

/// What a column computes, and where it holds the last batch's rows.
enum Kind {
    Int(Ints),
    /// The same float on every row, written once.
    Float(Vec<f64>),
    Text(Box<Text>),
    Case(Box<Case>),
    Number(Box<Number>),
    Fingerprint(Box<Fingerprints>),
    /// The high halves the fingerprint column it reads holds: no rows of its own.
    FingerprintHigh,
    TextCompare(Box<TextCompare>),
    Concat(Box<Concat>),
    /// The same text on every row: each row's id 0, of a dictionary of it alone, which takes
    /// each batch's scope.
    Word {
        ids: Vec<u32>,
        dictionary: DictionaryValues,
    },
}

/// A text column's fingerprints, a batch's rows: each row's low half, its own column, and
/// its high half, which the column after it lends ([`Kind::FingerprintHigh`]). So a row's text
/// is hashed once for both.
struct Fingerprints {
    low: Vec<i64>,
    high: Vec<i64>,
    /// Each entry's halves of the last dictionary, `from`: an entry is hashed once.
    entries: Vec<(i64, i64)>,
    from: Option<DictionaryId>,
}

struct Ints {
    expr: ColumnExpr,
    /// The last batch's rows, when they are plain ([`Held::Plain`]).
    values: Vec<i64>,
    held: Held,
}

/// Where a computed column's input is.
#[derive(Clone, Copy, Debug)]
enum Input {
    Nothing,
    Read(u32),
    /// The computed column at this place.
    Computed(usize),
}

/// How an integer column holds the last batch's rows.
enum Held {
    /// In its values and nulls.
    Plain,
    /// As its input's ids and nulls, over `dictionary`, computed entry by entry from the input
    /// dictionary `from`, and kept while the input's batches have it.
    Derived {
        from: DictionaryId,
        dictionary: DictionaryValues,
    },
}

impl Computing {
    /// Open `computed` over a scan of `catalog` that reads the columns `read` says, in
    /// `limits`: each column it reads must be a read column or a computed column before it,
    /// and each id new.
    pub fn open(
        computed: &[Computed],
        catalog: &[CatalogColumn],
        read: impl Fn(u32) -> bool,
        limits: Limits,
    ) -> WcolResult<Self> {
        let batch_rows = limits.batch_rows;
        let bounds = bounds(computed, limits);
        let of_text =
            |id: u32| (catalog.get(id as usize)).is_some_and(|c| c.kind == ColumnKind::Text);
        let mut columns: Vec<Column> = Vec::with_capacity(computed.len());
        for (Computed { id, expr }, bound) in computed.iter().zip(bounds) {
            if *expr == ColumnExpr::RowId {
                return Err(format!("row id {id} is the source's to fill").into());
            }
            if read(*id) || columns.iter().any(|column| column.id == *id) {
                return Err(format!("computed column {id} is already a column").into());
            }
            let before = |from: u32| columns.iter().position(|column| column.id == from);
            if let Some(from) = expr
                .inputs()
                .find(|&from| !read(from) && before(from).is_none())
            {
                return Err(format!("computed column {id} reads {from}, not before it").into());
            }
            let input = match expr.input() {
                Some(from) if !read(from) => before(from).map_or(Input::Nothing, Input::Computed),
                Some(from) => Input::Read(from),
                None => Input::Nothing,
            };
            let kind = match expr {
                ColumnExpr::MapText { map, .. } => {
                    Kind::Text(Box::new(Text::new(map, batch_rows)?))
                }
                ColumnExpr::Case {
                    branches,
                    otherwise,
                    of,
                } => Kind::Case(Box::new(Case::new(
                    branches, *otherwise, *of, catalog, batch_rows, bound.rows,
                )?)),
                ColumnExpr::Compare { op, left, right } if of_text(*left) => {
                    Kind::TextCompare(Box::new(TextCompare::new(*op, *left, *right, batch_rows)))
                }
                ColumnExpr::Arith { .. }
                | ColumnExpr::Cast { .. }
                | ColumnExpr::Floor { .. }
                | ColumnExpr::Round { .. }
                | ColumnExpr::Compare { .. }
                | ColumnExpr::TruncMinute { .. }
                | ColumnExpr::DatePart { .. }
                | ColumnExpr::DateTrunc { .. } => {
                    let constant = |id: u32| match computed.iter().find(|c| c.id == id)?.expr {
                        ColumnExpr::Constant(Value::Int(value)) => Some(value),
                        _ => None,
                    };
                    Kind::Number(Box::new(Number::new(expr, catalog, constant, batch_rows)?))
                }
                ColumnExpr::Concat { parts } => {
                    Kind::Concat(Box::new(Concat::new(parts, batch_rows, bound.rows)))
                }
                ColumnExpr::Fingerprint { .. } => {
                    Kind::Fingerprint(Box::new(Fingerprints::new(batch_rows)))
                }
                ColumnExpr::FingerprintHigh { low } => {
                    let fingerprint = |at: usize| matches!(columns[at].kind, Kind::Fingerprint(_));
                    if !before(*low).is_some_and(fingerprint) {
                        return Err(format!("computed column {id} reads no fingerprint").into());
                    }
                    Kind::FingerprintHigh
                }
                // A constant's rows are written once, here.
                ColumnExpr::Constant(Value::Int(value)) => {
                    Kind::Int(Ints::new(expr, *value, batch_rows))
                }
                ColumnExpr::Constant(Value::Float(bits)) => {
                    Kind::Float(vec![f64::from_bits(*bits); batch_rows])
                }
                ColumnExpr::Constant(Value::Text(text)) => Kind::Word {
                    ids: vec![0; batch_rows],
                    dictionary: DictionaryValues {
                        scope: 0,
                        column: *id,
                        entries: DictEntries::byte_arrays(&[text.as_bytes()]),
                    },
                },
                _ => Kind::Int(Ints::new(expr, 0, batch_rows)),
            };
            columns.push(Column {
                id: *id,
                input,
                nulls: vec![1; batch_rows],
                kind,
            });
        }
        Ok(Self {
            columns,
            room: Vec::new(),
        })
    }

    /// What `computed` holds at most in `limits`: each column's rows, and the dictionary it
    /// derives from its input's. The scanner charges a dictionary of `n` entries at least
    /// `4n` bytes, and a text one its entries' bytes and 4 bytes an entry besides: a derived
    /// integer entry takes 8, a replaced text entry the most its replacement writes and 4.
    /// A text `CASE` holds its values' rows or their dictionaries back to back ([`Bound`]),
    /// its predicates a byte for each entry of their columns' dictionaries, and a mask of the
    /// rows left. A mapped text column holds the most its map writes of its input's rows or
    /// dictionary; a replacement's pattern takes at most [`REGEX_BYTES`] and its table of a
    /// batch's values [`seen_bytes`]. A `||` holds its parts' rows back to back, and a mask.
    pub fn bytes_for(computed: &[Computed], limits: Limits) -> usize {
        let Limits {
            batch_rows,
            dictionary_bytes,
            ..
        } = limits;
        let dictionary = size_of::<DictionaryValues>() + 2 * ARC_BYTES;
        let entries = dictionary_bytes / 4;
        let ints = batch_rows * (size_of::<i64>() + 1);
        let texts = (batch_rows + 1) * size_of::<u32>() + batch_rows;
        let ids = batch_rows * (size_of::<u32>() + 1);
        let tests = |branches: &[_]| {
            (branches.iter())
                .map(|branch: &Branch| BatchFilter::bytes_for(&branch.when, batch_rows, entries))
                .fold(
                    words_for(batch_rows) * size_of::<u32>(),
                    usize::saturating_add,
                )
        };
        (computed.iter().zip(bounds(computed, limits)))
            .map(|(column, bound)| match &column.expr {
                ColumnExpr::MinuteOfHour { .. }
                | ColumnExpr::ByteLength { .. }
                | ColumnExpr::CharLength { .. } => ints + 2 * dictionary_bytes + dictionary,
                // Both halves of each row, and of each dictionary entry.
                ColumnExpr::Fingerprint { .. } => 2 * ints + 4 * dictionary_bytes,
                ColumnExpr::FingerprintHigh { .. } => 0,
                ColumnExpr::RowId | ColumnExpr::Constant(Value::Int(_) | Value::Float(_)) => ints,
                // Its rows, and each operand's widened, which is more than two texts' mask.
                ColumnExpr::Arith { .. }
                | ColumnExpr::Cast { .. }
                | ColumnExpr::Floor { .. }
                | ColumnExpr::Round { .. }
                | ColumnExpr::Compare { .. }
                | ColumnExpr::TruncMinute { .. }
                | ColumnExpr::DatePart { .. }
                | ColumnExpr::DateTrunc { .. } => {
                    ints + column.expr.inputs().count() * batch_rows * size_of::<i64>()
                }
                ColumnExpr::Constant(Value::Text(_)) => ids + bound.dictionary + dictionary,
                ColumnExpr::MapText { map, .. } => {
                    let regex = match map {
                        TextMap::RegexpReplace { .. } => REGEX_BYTES + seen_bytes(batch_rows),
                        _ => 0,
                    };
                    texts
                        .saturating_add(bound.rows.max(bound.dictionary.saturating_add(dictionary)))
                        .saturating_add(regex)
                }
                ColumnExpr::Case {
                    branches,
                    of: Type::Int | Type::Float,
                    ..
                } => ints.saturating_add(tests(branches)),
                ColumnExpr::Concat { .. } => (texts + words_for(batch_rows) * size_of::<u32>())
                    .saturating_add(bound.rows.max(1)),
                ColumnExpr::Case {
                    branches,
                    of: Type::Text,
                    ..
                } => {
                    let joined = bound.dictionary.saturating_add(dictionary);
                    (texts + ids)
                        .saturating_add(bound.rows.max(joined))
                        .saturating_add(tests(branches))
                }
            })
            .fold(0, usize::saturating_add)
    }

    /// Compute every column for `batch`'s rows that `selected` keeps (mask words; all
    /// without). An expression that can fail is checked on those rows alone: others may hold
    /// whatever the scanner left in them.
    pub fn fill(&mut self, batch: &WcolBatch<'_>, selected: Option<&[u32]>) -> WcolResult<()> {
        let rows = batch.row_count;
        for at in 0..self.columns.len() {
            let (done, rest) = self.columns.split_at_mut(at);
            let column = &mut rest[0];
            let input = match column.input {
                Input::Nothing => None,
                Input::Read(id) => Some(read_column(batch, id)?),
                Input::Computed(from) => Some(view(done, from, batch)?),
            };
            if rows > column.nulls.len() {
                return Err(format!("a batch of {rows} rows past the computed column's").into());
            }
            let (id, nulls) = (column.id, &mut column.nulls[..]);
            match (&mut column.kind, input) {
                (Kind::Int(ints), input) => ints.compute(id, input, rows, nulls)?,
                (Kind::Fingerprint(prints), Some(input)) => {
                    prints.compute(id, input, rows, selected, nulls)?
                }
                (Kind::Fingerprint(_), None) => {
                    return Err(format!("fingerprint column {id} has no input").into())
                }
                (Kind::FingerprintHigh, _) => {}
                (Kind::Text(text), Some(input)) => {
                    text.compute(id, input, batch, selected, nulls)?
                }
                (Kind::Text(_), None) => {
                    return Err(format!("text column {id} has no input").into())
                }
                // These may read any columns before them.
                (Kind::Case(case), _) => with_lent(&mut self.room, done, batch, |lent| {
                    case.compute(id, lent, selected, nulls)
                })?,
                (Kind::Number(number), _) => with_lent(&mut self.room, done, batch, |lent| {
                    number.compute(id, lent, selected, nulls)
                })?,
                (Kind::TextCompare(compare), _) => {
                    with_lent(&mut self.room, done, batch, |lent| {
                        compare.compute(id, lent, selected, nulls)
                    })?
                }
                (Kind::Concat(concat), _) => with_lent(&mut self.room, done, batch, |lent| {
                    concat.compute(id, lent, selected, nulls)
                })?,
                (Kind::Word { dictionary, .. }, _) => dictionary.scope = batch.dict_scope,
                (Kind::Float(_), _) => {}
            }
        }
        Ok(())
    }

    /// `f` of `batch` with the computed columns [`Self::fill`] last wrote for it after its own.
    pub fn with<T>(
        &mut self,
        batch: &WcolBatch<'_>,
        f: impl FnOnce(&WcolBatch<'_>) -> WcolResult<T>,
    ) -> WcolResult<T> {
        with_lent(&mut self.room, &self.columns, batch, f)
    }
}

/// `f` of `batch` with `columns` lent after its own, in `room`, which is kept for the next.
fn with_lent<T>(
    room: &mut Vec<WcolColumn<'static>>,
    columns: &[Column],
    batch: &WcolBatch<'_>,
    f: impl FnOnce(&WcolBatch<'_>) -> WcolResult<T>,
) -> WcolResult<T> {
    let mut lent = emptied_views(mem::take(room));
    let result = lend(columns, batch, &mut lent).and_then(|batch| f(&batch));
    *room = emptied_views(lent);
    result
}

/// `batch`'s columns and then `columns`', in `room`.
fn lend<'v, 'a>(
    columns: &'a [Column],
    batch: &WcolBatch<'a>,
    room: &'v mut Vec<WcolColumn<'a>>,
) -> WcolResult<WcolBatch<'v>> {
    room.reserve_exact(batch.columns.len() + columns.len());
    room.extend_from_slice(batch.columns);
    for at in 0..columns.len() {
        room.push(view(columns, at, batch)?);
    }
    Ok(WcolBatch {
        row_count: batch.row_count,
        dict_scope: batch.dict_scope,
        columns: room,
    })
}

fn read_column<'a>(batch: &WcolBatch<'a>, id: u32) -> WcolResult<WcolColumn<'a>> {
    batch
        .columns
        .iter()
        .find(|column| column.column() == id)
        .copied()
        .ok_or_else(|| format!("column {id} was not decoded").into())
}

/// Whether `column`'s rows are text: plain, or ids of a dictionary of it.
fn is_text(column: WcolColumn<'_>) -> bool {
    match column {
        WcolColumn::Utf8 { .. } => true,
        WcolColumn::DictId { dictionary, .. } => dictionary.as_entries().kind() == EntryKind::Bytes,
        WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => false,
    }
}

/// Whether `column`'s rows are floats: plain, or ids of a dictionary of them.
fn is_float(column: WcolColumn<'_>) -> bool {
    match column {
        WcolColumn::F64 { .. } => true,
        WcolColumn::DictId { dictionary, .. } => dictionary.as_entries().kind() == EntryKind::Float,
        WcolColumn::I64 { .. } | WcolColumn::Utf8 { .. } => false,
    }
}

/// The computed column at `at` as a view of `batch`'s rows.
fn view<'a>(columns: &'a [Column], at: usize, batch: &WcolBatch<'a>) -> WcolResult<WcolColumn<'a>> {
    let column = &columns[at];
    let (id, rows) = (column.id, batch.row_count);
    let nulls = &column.nulls[..rows];
    // A dictionary derived entry by entry has its input's ids and nulls.
    let input = || -> WcolResult<(&'a [u32], &'a [u8])> {
        let input = match column.input {
            Input::Read(id) => read_column(batch, id)?,
            Input::Computed(from) => view(columns, from, batch)?,
            Input::Nothing => return Err("a derived dictionary with no input".into()),
        };
        match input {
            WcolColumn::DictId { ids, nulls, .. } => Ok((ids, nulls)),
            _ => Err(format!("computed column {id}'s input lost its dictionary").into()),
        }
    };
    let dict = |(ids, nulls), dictionary| WcolColumn::DictId {
        column: id,
        ids,
        nulls,
        dictionary: DictRef::Shared(dictionary),
    };
    Ok(match &column.kind {
        Kind::Int(ints) => match &ints.held {
            Held::Plain => WcolColumn::I64 {
                column: id,
                values: IntValues::I64(&ints.values[..rows]),
                nulls,
            },
            Held::Derived { dictionary, .. } => dict(input()?, dictionary),
        },
        Kind::Text(text) => match text.view(rows) {
            TextView::Plain { offsets, bytes } => WcolColumn::Utf8 {
                column: id,
                offsets,
                lengths: None,
                bytes,
                nulls,
            },
            TextView::Mapped { dictionary } => dict(input()?, dictionary),
        },
        Kind::Case(case) => case.view(id, rows, nulls),
        Kind::Number(number) => number.view(id, rows, nulls),
        Kind::Fingerprint(prints) => WcolColumn::I64 {
            column: id,
            values: IntValues::I64(&prints.low[..rows]),
            nulls,
        },
        Kind::FingerprintHigh => match column.input {
            Input::Computed(from) => match &columns[from] {
                Column {
                    kind: Kind::Fingerprint(prints),
                    nulls,
                    ..
                } => WcolColumn::I64 {
                    column: id,
                    values: IntValues::I64(&prints.high[..rows]),
                    nulls: &nulls[..rows],
                },
                _ => return Err(format!("computed column {id} reads no fingerprint").into()),
            },
            _ => return Err(format!("computed column {id} reads no fingerprint").into()),
        },
        Kind::TextCompare(compare) => compare.view(id, rows, nulls),
        Kind::Concat(concat) => concat.view(id, rows, nulls),
        Kind::Word { ids, dictionary } => dict((&ids[..rows], nulls), dictionary),
        Kind::Float(values) => WcolColumn::F64 {
            column: id,
            values: FloatValues::F64(&values[..rows]),
            nulls,
        },
    })
}

/// The halves of `text`'s fingerprint, low then high.
#[inline]
fn halves(text: &[u8]) -> (i64, i64) {
    let print = wcol_aggregate::fingerprint(text);
    (print as u64 as i64, (print >> 64) as u64 as i64)
}

impl Fingerprints {
    fn new(batch_rows: usize) -> Self {
        Self {
            low: vec![0; batch_rows],
            high: vec![0; batch_rows],
            entries: Vec::new(),
            from: None,
        }
    }

    /// The halves of each row that `selected` keeps (all without): a row it drops is not
    /// hashed, and holds whatever the last batch left. A row whose span lies outside its
    /// bytes, as one the scanner left unset may, takes those of no bytes.
    fn compute(
        &mut self,
        id: u32,
        input: WcolColumn<'_>,
        rows: usize,
        selected: Option<&[u32]>,
        nulls: &mut [u8],
    ) -> WcolResult<()> {
        match input {
            WcolColumn::Utf8 {
                offsets,
                lengths,
                bytes,
                nulls: present,
                ..
            } => {
                let span = |row: usize| match lengths {
                    Some(lengths) => {
                        let rest = bytes.get(*offsets.get(row)? as usize..)?;
                        rest.get(..*lengths.get(row)? as usize)
                    }
                    None => bytes.get(*offsets.get(row)? as usize..*offsets.get(row + 1)? as usize),
                };
                let (low, high) = (&mut self.low[..rows], &mut self.high[..rows]);
                let mut hash =
                    |row: usize| (low[row], high[row]) = halves(span(row).unwrap_or(&[]));
                match selected {
                    Some(kept) => for_each_set(kept, |row| {
                        if row < rows {
                            hash(row)
                        }
                    }),
                    None => (0..rows).for_each(hash),
                }
                nulls[..rows].copy_from_slice(&present[..rows]);
                Ok(())
            }
            WcolColumn::DictId {
                ids,
                nulls: present,
                dictionary,
                ..
            } => {
                if self.from != Some(dictionary.id()) {
                    let entries = dictionary.as_entries();
                    self.entries.clear();
                    for at in 0..entries.len() {
                        let text = entries.bytes(at).ok_or("a text dictionary entry")?;
                        self.entries.push(halves(text));
                    }
                    self.from = Some(dictionary.id());
                }
                // A NULL row's id may be any. Each row is a lookup, so dropped rows take one too.
                let out = self.low[..rows].iter_mut().zip(&mut self.high[..rows]);
                out.zip(ids).for_each(|((low, high), &entry)| {
                    (*low, *high) = (self.entries.get(entry as usize).copied()).unwrap_or((0, 0));
                });
                nulls[..rows].copy_from_slice(&present[..rows]);
                Ok(())
            }
            WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => {
                Err(format!("computed column {id} needs text").into())
            }
        }
    }
}

impl Ints {
    fn new(expr: &ColumnExpr, value: i64, batch_rows: usize) -> Self {
        Self {
            expr: expr.clone(),
            values: vec![value; batch_rows],
            held: Held::Plain,
        }
    }

    fn compute(
        &mut self,
        id: u32,
        input: Option<WcolColumn<'_>>,
        rows: usize,
        nulls: &mut [u8],
    ) -> WcolResult<()> {
        let column = Out { id, nulls };
        match (&self.expr, input) {
            (ColumnExpr::Constant(_), _) => Ok(()),
            (ColumnExpr::RowId, _) => Err(format!("row id {id} is the source's to fill").into()),
            (ColumnExpr::MinuteOfHour { .. }, Some(input)) => {
                self.map_int(column, input, rows, |seconds| seconds.rem_euclid(3600) / 60)
            }
            (ColumnExpr::ByteLength { .. }, Some(input)) => self.byte_length(column, input, rows),
            (ColumnExpr::CharLength { .. }, Some(input)) => self.char_length(column, input, rows),
            (
                ColumnExpr::MapText { .. }
                | ColumnExpr::Case { .. }
                | ColumnExpr::Arith { .. }
                | ColumnExpr::Cast { .. }
                | ColumnExpr::Floor { .. }
                | ColumnExpr::Round { .. }
                | ColumnExpr::Compare { .. }
                | ColumnExpr::TruncMinute { .. }
                | ColumnExpr::DatePart { .. }
                | ColumnExpr::DateTrunc { .. }
                | ColumnExpr::Fingerprint { .. }
                | ColumnExpr::FingerprintHigh { .. }
                | ColumnExpr::Concat { .. },
                _,
            ) => Err(format!("computed column {id} is not an integer expression").into()),
            (_, None) => Err(format!("computed column {id} has no input").into()),
        }
    }

    /// `f` of each integer row, which cannot fail, so it runs over every row; a dictionary's
    /// once an entry. Only the minute of an hour is such an `f`.
    fn map_int(
        &mut self,
        Out { id, nulls }: Out<'_>,
        input: WcolColumn<'_>,
        rows: usize,
        f: impl Fn(i64) -> i64,
    ) -> WcolResult<()> {
        match input {
            WcolColumn::I64 {
                values,
                nulls: present,
                ..
            } => {
                let out = &mut self.values[..rows];
                match values {
                    IntValues::I64(v) => out.iter_mut().zip(v).for_each(|(o, &x)| *o = f(x)),
                    IntValues::I32(v) => {
                        out.iter_mut()
                            .zip(v)
                            .for_each(|(o, &x)| *o = f(i64::from(x)));
                    }
                    IntValues::Bools(v) => {
                        out.iter_mut()
                            .zip(v)
                            .for_each(|(o, &x)| *o = f(i64::from(x)));
                    }
                }
                nulls[..rows].copy_from_slice(&present[..rows]);
                self.held = Held::Plain;
                Ok(())
            }
            WcolColumn::DictId { dictionary, .. } => self.derive(id, dictionary, |entries, at| {
                entries.int(at).map(&f).ok_or("an integer dictionary entry")
            }),
            WcolColumn::F64 { .. } | WcolColumn::Utf8 { .. } => {
                Err(format!("computed column {id} needs integers").into())
            }
        }
    }

    fn byte_length(
        &mut self,
        Out { id, nulls }: Out<'_>,
        input: WcolColumn<'_>,
        rows: usize,
    ) -> WcolResult<()> {
        match input {
            WcolColumn::Utf8 {
                offsets,
                lengths,
                nulls: present,
                ..
            } => {
                let out = &mut self.values[..rows];
                match lengths {
                    Some(lengths) => out
                        .iter_mut()
                        .zip(lengths)
                        .for_each(|(o, &len)| *o = i64::from(len)),
                    // Rows the scanner left unset may hold any offsets: wrapping, not failing.
                    None => out
                        .iter_mut()
                        .zip(offsets.windows(2))
                        .for_each(|(o, ends)| *o = i64::from(ends[1].wrapping_sub(ends[0]))),
                }
                nulls[..rows].copy_from_slice(&present[..rows]);
                self.held = Held::Plain;
                Ok(())
            }
            WcolColumn::DictId { dictionary, .. } => self.derive(id, dictionary, |entries, at| {
                let bytes = entries.bytes(at).ok_or("a text dictionary entry")?;
                Ok(bytes.len() as i64)
            }),
            WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => {
                Err(format!("computed column {id} needs text").into())
            }
        }
    }

    /// Each row's characters ([`char_count`]). A row whose span lies outside its bytes, as one
    /// the scanner left unset may, counts none.
    fn char_length(
        &mut self,
        Out { id, nulls }: Out<'_>,
        input: WcolColumn<'_>,
        rows: usize,
    ) -> WcolResult<()> {
        match input {
            WcolColumn::Utf8 {
                offsets,
                lengths,
                bytes,
                nulls: present,
                ..
            } => {
                let out = &mut self.values[..rows];
                let count = |span: Option<&[u8]>| span.map_or(0, char_count);
                match lengths {
                    Some(lengths) => out.iter_mut().zip(offsets.iter().zip(lengths)).for_each(
                        |(o, (&start, &len))| {
                            let span = bytes.get(start as usize..);
                            *o = count(span.and_then(|rest| rest.get(..len as usize)));
                        },
                    ),
                    None => out
                        .iter_mut()
                        .zip(offsets.windows(2))
                        .for_each(|(o, ends)| {
                            *o = count(bytes.get(ends[0] as usize..ends[1] as usize));
                        }),
                }
                nulls[..rows].copy_from_slice(&present[..rows]);
                self.held = Held::Plain;
                Ok(())
            }
            WcolColumn::DictId { dictionary, .. } => self.derive(id, dictionary, |entries, at| {
                entries
                    .bytes(at)
                    .map(char_count)
                    .ok_or("a text dictionary entry")
            }),
            WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => {
                Err(format!("computed column {id} needs text").into())
            }
        }
    }

    /// Hold the rows as `dictionary`'s ids over its entries mapped by `entry`, computed once
    /// for each dictionary. The last one's goes first, so at most one is held.
    fn derive(
        &mut self,
        column: u32,
        dictionary: DictRef<'_>,
        entry: impl Fn(Entries<'_>, usize) -> Result<i64, &'static str>,
    ) -> WcolResult<()> {
        let id = dictionary.id();
        if !matches!(self.held, Held::Derived { from, .. } if from == id) {
            self.held = Held::Plain;
            let entries = dictionary.as_entries();
            let mut bytes = Vec::with_capacity(entries.len() * size_of::<i64>());
            for at in 0..entries.len() {
                let value = entry(entries, at)
                    .map_err(|what| format!("computed column {column} needs {what}"))?;
                bytes.extend_from_slice(&value.to_le_bytes());
            }
            let dictionary = DictionaryValues {
                scope: id.0,
                column,
                entries: DictEntries::Int64(Arc::new(bytes)),
            };
            self.held = Held::Derived {
                from: id,
                dictionary,
            };
        }
        Ok(())
    }
}

/// The characters of UTF-8 `bytes`, as DuckDB's `length` counts them: Unicode code points,
/// the bytes that do not continue one (`0b10xx_xxxx`), counted in one loop without decoding.
fn char_count(bytes: &[u8]) -> i64 {
    bytes.iter().filter(|&&byte| (byte as i8) >= -0x40).count() as i64
}

/// A column's id and the nulls its rows write.
struct Out<'a> {
    id: u32,
    nulls: &'a mut [u8],
}

/// The ids of `out.len()` rows from `first` on: what [`ColumnExpr::RowId`] holds.
pub fn row_ids(out: &mut [i64], first: RowPosition) -> WcolResult<()> {
    for (row, slot) in (first.row..).zip(out) {
        *slot = row_id(RowPosition { row, ..first })
            .ok_or_else(|| format!("row {row} of row group {} has no id", first.row_group))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
