//! Computed columns ([`ColumnExpr`]), a batch at a time. Each column writes its rows into
//! buffers opened once for a whole batch, in loops over typed slices with the expression and
//! the input's width chosen outside them. A dictionary column's expression is applied once an
//! entry, its rows keeping their ids: entries that become equal stay apart in the dictionary,
//! and a group is found by its value, never by its id. Text expressions are in [`text`].

use std::mem;
use std::sync::Arc;

use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::emptied_views;
use wcol_data::error::{WcolError, WcolResult};
use wcol_data::mask::{for_each_set, words_for};

use wcol_data::{
    DictEntries, DictRef, DictionaryId, DictionaryValues, Entries, IntValues, WcolBatch, WcolColumn,
};

use crate::kernels::filter::BatchFilter;
use crate::program::compute::{Branch, ColumnExpr, Computed, Type, Value};
use crate::program::row_id::{row_id, RowPosition};

mod case;
mod text;
use case::Case;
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
            ColumnExpr::RegexpReplace { replacement, .. } => {
                let growth = Growth::of(replacement);
                Bound {
                    rows: most(growth, limits.text_bytes, limits.batch_rows),
                    dictionary: most(growth, limits.dictionary_bytes, entries),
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
    Text(Box<Text>),
    Case(Box<Case>),
    /// The same text on every row: each row's id 0, of a dictionary of it alone, which takes
    /// each batch's scope.
    Word {
        ids: Vec<u32>,
        dictionary: DictionaryValues,
    },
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
    /// `limits`: each column it reads must be a read column or a computed column before it, a
    /// replacement's must be read, and each id new.
    pub fn open(
        computed: &[Computed],
        catalog: &[CatalogColumn],
        read: impl Fn(u32) -> bool,
        limits: Limits,
    ) -> Result<Self, String> {
        let batch_rows = limits.batch_rows;
        let bounds = bounds(computed, limits);
        let mut columns: Vec<Column> = Vec::with_capacity(computed.len());
        for (Computed { id, expr }, bound) in computed.iter().zip(bounds) {
            if *expr == ColumnExpr::RowId {
                return Err(format!("row id {id} is the source's to fill"));
            }
            if read(*id) || columns.iter().any(|column| column.id == *id) {
                return Err(format!("computed column {id} is already a column"));
            }
            let before = |from: u32| columns.iter().position(|column| column.id == from);
            if let Some(from) = expr
                .inputs()
                .find(|&from| !read(from) && before(from).is_none())
            {
                return Err(format!("computed column {id} reads {from}, not before it"));
            }
            let input = match expr.input() {
                Some(from) if !read(from) => before(from).map_or(Input::Nothing, Input::Computed),
                Some(from) => Input::Read(from),
                None => Input::Nothing,
            };
            if expr.kind() == ColumnKind::Text && matches!(input, Input::Computed(_)) {
                return Err(format!("text column {id} reads a column the scan does not"));
            }
            let kind = match expr {
                ColumnExpr::RegexpReplace {
                    pattern,
                    replacement,
                    ..
                } => Kind::Text(Box::new(Text::replace(pattern, replacement, batch_rows)?)),
                ColumnExpr::Case {
                    branches,
                    otherwise,
                    of,
                } => Kind::Case(Box::new(Case::new(
                    branches, *otherwise, *of, catalog, batch_rows, bound.rows,
                )?)),
                // A constant's rows are written once, here.
                ColumnExpr::Constant(Value::Int(value)) => {
                    Kind::Int(Ints::new(expr, *value, batch_rows))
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

    pub fn computes(&self, id: u32) -> bool {
        self.columns.iter().any(|column| column.id == id)
    }

    /// What `computed` holds at most in `limits`: each column's rows, and the dictionary it
    /// derives from its input's. The scanner charges a dictionary of `n` entries at least
    /// `4n` bytes, and a text one its entries' bytes and 4 bytes an entry besides: a derived
    /// integer entry takes 8, a replaced text entry the most its replacement writes and 4.
    /// A text `CASE` holds its values' rows or their dictionaries back to back ([`Bound`]),
    /// its predicates a byte for each entry of their columns' dictionaries, and a mask of the
    /// rows left; a replacement's pattern takes at most [`REGEX_BYTES`] and its table of a
    /// batch's values [`seen_bytes`].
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
                ColumnExpr::RowId
                | ColumnExpr::Constant(Value::Int(_))
                | ColumnExpr::AddInt { .. }
                | ColumnExpr::TruncMinute { .. } => ints,
                ColumnExpr::Constant(Value::Text(_)) => ids + bound.dictionary + dictionary,
                ColumnExpr::RegexpReplace { .. } => texts
                    .saturating_add(bound.rows.max(bound.dictionary.saturating_add(dictionary)))
                    .saturating_add(REGEX_BYTES)
                    .saturating_add(seen_bytes(batch_rows)),
                ColumnExpr::Case {
                    branches,
                    of: Type::Int,
                    ..
                } => ints.saturating_add(tests(branches)),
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
    pub fn fill(&mut self, batch: &WcolBatch<'_>, selected: Option<&[u32]>) -> Result<(), String> {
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
                return Err(format!("a batch of {rows} rows past the computed column's"));
            }
            let (id, nulls) = (column.id, &mut column.nulls[..]);
            match (&mut column.kind, input) {
                (Kind::Int(ints), input) => ints.compute(id, input, rows, selected, nulls)?,
                (Kind::Text(text), Some(input)) => {
                    text.compute(id, input, batch, selected, nulls)?
                }
                (Kind::Text(_), None) => return Err(format!("text column {id} has no input")),
                (Kind::Case(case), _) => {
                    // Its predicates and values may read the columns before it.
                    let mut room = emptied_views(mem::take(&mut self.room));
                    let computed = lend(done, batch, &mut room)
                        .and_then(|lent| case.compute(id, &lent, selected, nulls));
                    self.room = emptied_views(room);
                    computed?
                }
                (Kind::Word { dictionary, .. }, _) => dictionary.scope = batch.dict_scope,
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
        let mut room = emptied_views(mem::take(&mut self.room));
        let result = lend(&self.columns, batch, &mut room)
            .map_err(WcolError::from)
            .and_then(|batch| f(&batch));
        self.room = emptied_views(room);
        result
    }
}

/// `batch`'s columns and then `columns`', in `room`.
fn lend<'v, 'a>(
    columns: &'a [Column],
    batch: &WcolBatch<'a>,
    room: &'v mut Vec<WcolColumn<'a>>,
) -> Result<WcolBatch<'v>, String> {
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

fn read_column<'a>(batch: &WcolBatch<'a>, id: u32) -> Result<WcolColumn<'a>, String> {
    batch
        .columns
        .iter()
        .find(|column| column.column() == id)
        .copied()
        .ok_or_else(|| format!("column {id} was not decoded"))
}

/// The computed column at `at` as a view of `batch`'s rows.
fn view<'a>(
    columns: &'a [Column],
    at: usize,
    batch: &WcolBatch<'a>,
) -> Result<WcolColumn<'a>, String> {
    let column = &columns[at];
    let (id, rows) = (column.id, batch.row_count);
    let nulls = &column.nulls[..rows];
    // A dictionary derived entry by entry has its input's ids and nulls.
    let input = || -> Result<(&'a [u32], &'a [u8]), String> {
        let input = match column.input {
            Input::Read(id) => read_column(batch, id)?,
            Input::Computed(from) => view(columns, from, batch)?,
            Input::Nothing => return Err("a derived dictionary with no input".into()),
        };
        match input {
            WcolColumn::DictId { ids, nulls, .. } => Ok((ids, nulls)),
            _ => Err(format!("computed column {id}'s input lost its dictionary")),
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
            TextView::Replaced { dictionary } => dict(input()?, dictionary),
        },
        Kind::Case(case) => case.view(id, rows, nulls),
        Kind::Word { ids, dictionary } => dict((&ids[..rows], nulls), dictionary),
    })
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
        selected: Option<&[u32]>,
        nulls: &mut [u8],
    ) -> Result<(), String> {
        let column = Out { id, nulls };
        match (&self.expr, input) {
            (ColumnExpr::Constant(_), _) => Ok(()),
            (ColumnExpr::RowId, _) => Err(format!("row id {id} is the source's to fill")),
            (&ColumnExpr::AddInt { delta, .. }, Some(input)) => {
                // DuckDB adds in the column's type when the integer fits it, else in BIGINT.
                let wide = i32::try_from(delta).is_err();
                let add = |x: i64, width: &Width| {
                    x.checked_add(delta)
                        .filter(|sum| wide || width.contains(sum))
                };
                self.checked_ints(column, input, rows, selected, add, "its column's width")
            }
            (ColumnExpr::TruncMinute { .. }, Some(input)) => {
                let floor = |seconds: i64, _: &Width| seconds.div_euclid(60).checked_mul(60);
                self.checked_ints(column, input, rows, selected, floor, "INT64")
            }
            (ColumnExpr::MinuteOfHour { .. }, Some(input)) => {
                self.map_int(column, input, rows, |seconds| seconds.rem_euclid(3600) / 60)
            }
            (ColumnExpr::ByteLength { .. }, Some(input)) => self.byte_length(column, input, rows),
            (ColumnExpr::CharLength { .. }, Some(input)) => self.char_length(column, input, rows),
            (ColumnExpr::RegexpReplace { .. } | ColumnExpr::Case { .. }, _) => {
                Err(format!("computed column {id} is not an integer expression"))
            }
            (_, None) => Err(format!("computed column {id} has no input")),
        }
    }

    /// [`checked_ints`] into this column's rows, its error naming the column and what `f`
    /// overflows.
    fn checked_ints(
        &mut self,
        Out { id, nulls }: Out<'_>,
        input: WcolColumn<'_>,
        rows: usize,
        selected: Option<&[u32]>,
        f: impl Fn(i64, &Width) -> Option<i64>,
        overflows: &str,
    ) -> Result<(), String> {
        self.held = Held::Plain;
        checked_ints(input, rows, selected, (&mut self.values, nulls), f).map_err(|error| {
            match error {
                IntError::NotInteger => format!("computed column {id} needs integers"),
                IntError::Overflow(row) => {
                    format!("computed column {id} overflows {overflows} at row {row}")
                }
            }
        })
    }

    /// `f` of each integer row, which cannot fail, so it runs over every row; a dictionary's
    /// once an entry. Only the minute of an hour is such an `f`.
    fn map_int(
        &mut self,
        Out { id, nulls }: Out<'_>,
        input: WcolColumn<'_>,
        rows: usize,
        f: impl Fn(i64) -> i64,
    ) -> Result<(), String> {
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
                Err(format!("computed column {id} needs integers"))
            }
        }
    }

    fn byte_length(
        &mut self,
        Out { id, nulls }: Out<'_>,
        input: WcolColumn<'_>,
        rows: usize,
    ) -> Result<(), String> {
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
                Err(format!("computed column {id} needs text"))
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
    ) -> Result<(), String> {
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
                Err(format!("computed column {id} needs text"))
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
    ) -> Result<(), String> {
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

/// The integers an integer column holds, at its physical width.
type Width = std::ops::RangeInclusive<i64>;

const INT32: Width = i32::MIN as i64..=i32::MAX as i64;
const INT64: Width = i64::MIN..=i64::MAX;

/// Each integer row of `input` through `f`, which also takes the column's width, into
/// `values`, zero where `f` has none, and its nulls into `nulls`; then the rows `selected`
/// keeps that are not NULL checked. The first `f` has no value for is the error: rows the
/// scanner left unset may hold any value, so they are not.
fn checked_ints(
    input: WcolColumn<'_>,
    rows: usize,
    selected: Option<&[u32]>,
    out: (&mut [i64], &mut [u8]),
    f: impl Fn(i64, &Width) -> Option<i64>,
) -> Result<(), IntError> {
    match input {
        WcolColumn::I64 {
            values: IntValues::I64(v),
            nulls: present,
            ..
        } => checked_rows(
            |row| Some(v[row]),
            present,
            |x| f(x, &INT64),
            rows,
            selected,
            out,
        ),
        WcolColumn::I64 {
            values: IntValues::I32(v),
            nulls: present,
            ..
        } => checked_rows(
            |row| Some(i64::from(v[row])),
            present,
            |x| f(x, &INT32),
            rows,
            selected,
            out,
        ),
        WcolColumn::DictId {
            ids,
            nulls: present,
            dictionary,
            ..
        } => {
            let entries = dictionary.as_entries();
            let width = match entries {
                Entries::Int32(_) => INT32,
                Entries::Int64(_) => INT64,
                _ => return Err(IntError::NotInteger),
            };
            let entry = |row: usize| entries.int(ids[row] as usize);
            checked_rows(entry, present, |x| f(x, &width), rows, selected, out)
        }
        WcolColumn::I64 {
            values: IntValues::Bools(_),
            ..
        }
        | WcolColumn::F64 { .. }
        | WcolColumn::Utf8 { .. } => Err(IntError::NotInteger),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum IntError {
    NotInteger,
    Overflow(usize),
}

fn checked_rows(
    value: impl Fn(usize) -> Option<i64>,
    present: &[u8],
    f: impl Fn(i64) -> Option<i64>,
    rows: usize,
    selected: Option<&[u32]>,
    (values, nulls): (&mut [i64], &mut [u8]),
) -> Result<(), IntError> {
    for (row, out) in values[..rows].iter_mut().enumerate() {
        *out = value(row).and_then(&f).unwrap_or(0);
    }
    nulls[..rows].copy_from_slice(&present[..rows]);
    let fails = |row: usize| present[row] != 0 && value(row).and_then(&f).is_none();
    let failed = match selected {
        None => (0..rows).find(|&row| fails(row)),
        Some(words) => {
            let mut failed = None;
            for_each_set(words, |row| {
                if failed.is_none() && fails(row) {
                    failed = Some(row);
                }
            });
            failed
        }
    };
    failed.map_or(Ok(()), |row| Err(IntError::Overflow(row)))
}

/// The ids of `out.len()` rows from `first` on: what [`ColumnExpr::RowId`] holds.
pub fn row_ids(out: &mut [i64], first: RowPosition) -> Result<(), String> {
    for (row, slot) in (first.row..).zip(out) {
        *slot = row_id(RowPosition { row, ..first })
            .ok_or_else(|| format!("row {row} of row group {} has no id", first.row_group))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
