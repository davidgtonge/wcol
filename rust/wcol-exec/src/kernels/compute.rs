//! Computed columns ([`ColumnExpr`]), a batch at a time. Each column writes its rows into
//! buffers opened once for a whole batch, in loops over typed slices with the expression and
//! the input's width chosen outside them. A dictionary column's expression is applied once an
//! entry, its rows keeping their ids: entries that become equal stay apart in the dictionary,
//! and a group is found by its value, never by its id. Text expressions are in [`text`],
//! arithmetic, casts and comparisons of numbers in [`number`], and of texts in [`compare`].

use std::mem;

use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::emptied_views;
use wcol_data::error::WcolResult;

use wcol_data::{DictEntries, DictRef, EntryKind, FloatValues, IntValues, WcolBatch, WcolColumn};

use crate::kernels::filter::mask_bytes;
use crate::program::compute::{Branch, ColumnExpr, Computed, TextMap, Type, Value};
use crate::program::lookup::FoundValues;
use crate::program::row_id::{row_id, RowPosition};
use wcol_predicate::Predicate;

mod case;
mod compare;
mod concat;
mod fingerprint;
mod ints;
mod lookup;
mod number;
mod read_number;
mod strftime;
mod text;
use case::Case;
use compare::{TextCompare, TextTest};
use concat::{Concat, DIGITS};
use fingerprint::Fingerprints;
use ints::{Held, IntOf, Ints};
use lookup::{FoundColumn, Places};
use number::Number;
use read_number::ReadNumber;
pub use strftime::Format;
use strftime::{Strftime, Writes};
pub(crate) use text::REGEX_BYTES;
pub use text::{parses, Growth, Regex, RegexError, Replace};
use text::{seen_bytes, Text, TextView};

/// What a scan gives its computed columns: batches of up to `batch_rows` rows, dictionaries
/// of at most `dictionary_bytes`, and at most `text_bytes` of a text column's values a batch.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub batch_rows: usize,
    pub dictionary_bytes: usize,
    pub text_bytes: usize,
}

/// Column `id`'s format, read.
fn format_of(id: u32, format: &str) -> WcolResult<Format> {
    Format::new(format).map_err(|why| format!("STRFTIME column {id}'s format: {why}").into())
}

/// An `Arc<Vec<u8>>`'s block: its counts and the vector.
const ARC_BYTES: usize = 2 * size_of::<usize>() + size_of::<Vec<u8>>();

/// A task's computed columns, in the order each may read the ones before it, and in stages: those
/// each of its filters tests, computed before it, and at last the others. So a column is computed
/// for the rows kept so far alone, and one that fails for another row fails nothing.
pub(crate) struct Computing {
    columns: Vec<Column>,
    /// Where each stage ends in `columns`.
    ends: Vec<usize>,
    /// The rows of the batch every stage was last filled for: none while one is not.
    filled: Option<usize>,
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

/// `computed` in stages, and where each ends: for each of `filters` what it tests that none before
/// it does, with what that reads, and then the rest.
fn staged(computed: &[Computed], filters: &[&[Predicate]]) -> (Vec<Computed>, Vec<usize>) {
    let mut rest = computed.to_vec();
    let mut columns = Vec::with_capacity(rest.len());
    let mut ends = Vec::with_capacity(filters.len() + 1);
    for filter in filters {
        let mut tested: Vec<u32> = filter.iter().flat_map(Predicate::columns).collect();
        // A column reads only those before it.
        for column in rest.iter().rev() {
            if tested.contains(&column.id) {
                tested.extend(column.expr.inputs());
            }
        }
        let (now, later) = (rest.into_iter()).partition(|column| tested.contains(&column.id));
        columns.extend::<Vec<_>>(now);
        ends.push(columns.len());
        rest = later;
    }
    columns.append(&mut rest);
    ends.push(columns.len());
    (columns, ends)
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
            // A format no scan takes is refused as the column opens.
            ColumnExpr::Strftime { format, .. } => Bound {
                rows: Format::new(format)
                    .map_or(0, |format| limits.batch_rows.saturating_mul(format.width())),
                dictionary: 0,
            },
            ColumnExpr::Printed { print, .. } => Bound {
                rows: limits.batch_rows.saturating_mul(print.width()),
                dictionary: 0,
            },
            ColumnExpr::Found { of, column, .. } => {
                match of.column(*column).map(|found| &found.values) {
                    Some(FoundValues::Words { words, .. }) => Bound {
                        rows: 0,
                        dictionary: words.byte_len(),
                    },
                    Some(FoundValues::Texts { longest, .. }) => Bound {
                        rows: limits.batch_rows.saturating_mul(*longest as usize),
                        dictionary: 0,
                    },
                    _ => Bound::default(),
                }
            }
            _ => Bound::default(),
        };
        bounds.push(bound);
    }
    bounds
}

struct Column {
    id: u32,
    input: Input,
    /// The last batch's presence.
    present: Vec<u8>,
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
    ReadNumber(Box<ReadNumber>),
    Fingerprint(Box<Fingerprints>),
    /// The high halves the fingerprint column it reads holds: no rows of its own.
    FingerprintHigh,
    TextCompare(Box<TextCompare>),
    Concat(Box<Concat>),
    Strftime(Box<Strftime>),
    Places(Places),
    Found(Box<FoundColumn>),
    /// The same text on every row: each row's id 0, of a dictionary of it alone.
    Word {
        ids: Vec<u32>,
        dictionary: DictEntries,
    },
}

/// Where a computed column's input is.
#[derive(Clone, Copy, Debug)]
enum Input {
    Nothing,
    Read(u32),
    /// The computed column at this place.
    Computed(usize),
}

/// Where `column` finds the input it reads row by row, among the columns the scan `read`s and
/// the computed columns `before` it: each column it reads must be one of them, and its id
/// neither.
fn input_of(
    column: &Computed,
    read: &dyn Fn(u32) -> bool,
    before: &dyn Fn(u32) -> Option<usize>,
) -> WcolResult<Input> {
    let Computed { id, expr } = column;
    if read(*id) || before(*id).is_some() {
        return Err(format!("computed column {id} is already a column").into());
    }
    if let Some(from) = expr
        .inputs()
        .find(|&from| !read(from) && before(from).is_none())
    {
        return Err(format!("computed column {id} reads {from}, not before it").into());
    }
    Ok(match expr.input() {
        Some(from) if !read(from) => before(from).map_or(Input::Nothing, Input::Computed),
        Some(from) => Input::Read(from),
        None => Input::Nothing,
    })
}

/// The name of the column that `id`'s values are from: its own, or, of a `CASE` that gives one
/// column's values or NULL, that one's.
fn name_of(id: u32, computed: &[Computed], catalog: &[CatalogColumn]) -> Option<String> {
    let expr = |id: u32| computed.iter().find(|c| c.id == id).map(|c| &c.expr);
    let Some(own) = expr(id) else {
        return catalog.get(id as usize).map(|column| column.name.clone());
    };
    let ColumnExpr::Case {
        branches,
        otherwise,
        ..
    } = own
    else {
        return None;
    };
    let mut from = None;
    for value in branches.iter().map(|branch| branch.then).chain(*otherwise) {
        let null =
            matches!(expr(value), Some(ColumnExpr::Case { branches, .. }) if branches.is_empty());
        if !null && from.replace(value).is_some() {
            return None;
        }
    }
    name_of(from?, computed, catalog)
}

impl Kind {
    /// What `column`, one of `computed` over a scan of `catalog`, computes, with room for
    /// batches of `batch_rows` rows and `rows` bytes of text. `fingerprint` says whether a
    /// column before it is a fingerprint's low half; `dyn`, so that this is compiled once and not
    /// for each kind of task that opens columns.
    fn open(
        column: &Computed,
        computed: &[Computed],
        catalog: &[CatalogColumn],
        fingerprint: &dyn Fn(u32) -> bool,
        batch_rows: usize,
        rows: usize,
    ) -> WcolResult<Self> {
        let Computed { id, expr } = column;
        let of_text =
            |id: u32| (catalog.get(id as usize)).is_some_and(|c| c.kind() == ColumnKind::Text);
        Ok(match expr {
            ColumnExpr::MapText { map, .. } => Self::Text(Box::new(Text::new(map, batch_rows)?)),
            ColumnExpr::Case {
                branches,
                otherwise,
                of,
            } => Self::Case(Box::new(Case::new(
                branches, *otherwise, *of, catalog, batch_rows, rows,
            )?)),
            ColumnExpr::Compare { op, left, right } if of_text(*left) => {
                let test = TextTest::Compare(*op);
                Self::TextCompare(Box::new(TextCompare::new(test, *left, *right, batch_rows)))
            }
            ColumnExpr::Like { text, pattern } => {
                let test = TextTest::Like;
                Self::TextCompare(Box::new(TextCompare::new(
                    test, *text, *pattern, batch_rows,
                )))
            }
            ColumnExpr::Cast { column, to } if of_text(*column) => {
                let named = name_of(*column, computed, catalog);
                Self::ReadNumber(Box::new(ReadNumber::new(*to, named, batch_rows)?))
            }
            ColumnExpr::Arith { .. }
            | ColumnExpr::Cast { .. }
            | ColumnExpr::Math { .. }
            | ColumnExpr::Round { .. }
            | ColumnExpr::Compare { .. }
            | ColumnExpr::Day { .. }
            | ColumnExpr::DatePart { .. }
            | ColumnExpr::DateTrunc { .. }
            | ColumnExpr::DateSub { .. }
            | ColumnExpr::AddDays { .. }
            | ColumnExpr::AddInterval { .. } => {
                let constant = |id: u32| match computed.iter().find(|c| c.id == id)?.expr {
                    ColumnExpr::Constant(Value::Int(value)) => Some(value),
                    _ => None,
                };
                Self::Number(Box::new(Number::new(expr, catalog, constant, batch_rows)?))
            }
            ColumnExpr::Concat { parts } => {
                Self::Concat(Box::new(Concat::new(parts, batch_rows, rows)))
            }
            ColumnExpr::Strftime { ticks, format, .. } => {
                let writes = Writes::Format(format_of(*id, format)?, ticks.per_day());
                Self::Strftime(Box::new(Strftime::new(writes, batch_rows)))
            }
            ColumnExpr::Printed { print, .. } => {
                Self::Strftime(Box::new(Strftime::new(Writes::Print(*print), batch_rows)))
            }
            ColumnExpr::Fingerprint { .. } => {
                Self::Fingerprint(Box::new(Fingerprints::new(batch_rows)))
            }
            ColumnExpr::FingerprintHigh { low } => {
                if !fingerprint(*low) {
                    return Err(format!("computed column {id} reads no fingerprint").into());
                }
                Self::FingerprintHigh
            }
            // A constant's rows are written once, here.
            ColumnExpr::Constant(Value::Int(value)) => {
                Self::Int(Ints::new(IntOf::Nothing, *value, batch_rows))
            }
            ColumnExpr::Constant(Value::Float(bits)) => {
                Self::Float(vec![f64::from_bits(*bits); batch_rows])
            }
            ColumnExpr::Constant(Value::Text(text)) => Self::Word {
                ids: vec![0; batch_rows],
                dictionary: DictEntries::byte_arrays(&[text.as_bytes()]),
            },
            ColumnExpr::MinuteOfHour { .. } => {
                Self::Int(Ints::new(IntOf::MinuteOfHour, 0, batch_rows))
            }
            ColumnExpr::ByteLength { .. } => Self::Int(Ints::new(IntOf::ByteLength, 0, batch_rows)),
            ColumnExpr::CharLength { .. } => Self::Int(Ints::new(IntOf::CharLength, 0, batch_rows)),
            ColumnExpr::RowId => return Err(format!("row id {id} is the source's to fill").into()),
            ColumnExpr::Place { of, .. } => Self::Places(Places::new(of, batch_rows)),
            ColumnExpr::Found { of, column, .. } => {
                let found = FoundColumn::new(of, *column, batch_rows);
                Self::Found(Box::new(found.ok_or_else(|| {
                    format!("computed column {id} is not in its lookup")
                })?))
            }
        })
    }
}

/// What the [`Kind`] of a column of `expr` holds in a box: itself, and what a `CASE` or a `||`
/// lists of its values or parts. A comparison and a cast are each counted as the larger of their
/// two kinds.
fn boxed_bytes(expr: &ColumnExpr) -> usize {
    match expr {
        ColumnExpr::Fingerprint { .. } => size_of::<Fingerprints>(),
        ColumnExpr::Compare { .. } => size_of::<Number>().max(size_of::<TextCompare>()),
        ColumnExpr::Like { .. } => size_of::<TextCompare>(),
        ColumnExpr::Cast { .. } => size_of::<Number>().max(size_of::<ReadNumber>()),
        ColumnExpr::Arith { .. }
        | ColumnExpr::Math { .. }
        | ColumnExpr::Round { .. }
        | ColumnExpr::Day { .. }
        | ColumnExpr::DatePart { .. }
        | ColumnExpr::DateTrunc { .. }
        | ColumnExpr::DateSub { .. }
        | ColumnExpr::AddDays { .. }
        | ColumnExpr::AddInterval { .. } => size_of::<Number>(),
        ColumnExpr::MapText { .. } => size_of::<Text>(),
        ColumnExpr::Case { branches, .. } => Case::own_bytes(branches.len() + 1),
        ColumnExpr::Concat { parts } => size_of::<Concat>() + size_of_val(&parts[..]),
        ColumnExpr::Strftime { .. } | ColumnExpr::Printed { .. } => size_of::<Strftime>(),
        ColumnExpr::Found { .. } => size_of::<FoundColumn>(),
        ColumnExpr::MinuteOfHour { .. }
        | ColumnExpr::ByteLength { .. }
        | ColumnExpr::CharLength { .. }
        | ColumnExpr::FingerprintHigh { .. }
        | ColumnExpr::RowId
        | ColumnExpr::Place { .. }
        | ColumnExpr::Constant(_) => 0,
    }
}

impl Computing {
    /// Open `computed` over a scan of `catalog` that reads the columns `read` says, in
    /// `limits`, all in one stage: each column it reads must be a read column or a computed
    /// column before it, and each id new.
    pub(crate) fn open(
        computed: &[Computed],
        catalog: &[CatalogColumn],
        read: impl Fn(u32) -> bool,
        limits: Limits,
    ) -> WcolResult<Self> {
        let batch_rows = limits.batch_rows;
        let bounds = bounds(computed, limits);
        let mut columns: Vec<Column> = Vec::with_capacity(computed.len());
        for (column, bound) in computed.iter().zip(bounds) {
            let before = |from: u32| columns.iter().position(|column| column.id == from);
            let input = input_of(column, &read, &before)?;
            let fingerprint = |low: u32| {
                before(low).is_some_and(|at| matches!(columns[at].kind, Kind::Fingerprint(_)))
            };
            let kind = Kind::open(
                column,
                computed,
                catalog,
                &fingerprint,
                batch_rows,
                bound.rows,
            )?;
            columns.push(Column {
                id: column.id,
                input,
                present: vec![1; batch_rows],
                kind,
            });
        }
        Ok(Self {
            ends: vec![columns.len()],
            filled: None,
            columns,
            room: Vec::new(),
        })
    }

    /// [`Self::open`], with a stage for what each of `filters` tests before the last.
    pub(crate) fn staged(
        computed: &[Computed],
        filters: &[&[Predicate]],
        catalog: &[CatalogColumn],
        read: impl Fn(u32) -> bool,
        limits: Limits,
    ) -> WcolResult<Self> {
        let (computed, ends) = staged(computed, filters);
        let opened = Self::open(&computed, catalog, read, limits)?;
        Ok(Self { ends, ..opened })
    }

    /// What `computed` holds at most in `limits`: each column itself ([`boxed_bytes`]), its rows,
    /// and the dictionary it derives from its input's. The scanner charges a dictionary of `n`
    /// entries at least `4n` bytes, and a text one its entries' bytes and 4 bytes an entry
    /// besides: a derived integer entry takes 8, a replaced text entry the most its replacement
    /// writes and 4. A text `CASE` holds its values' rows or their dictionaries back to back
    /// ([`Bound`]), its predicates a byte for each entry of their columns' dictionaries, and a
    /// mask of the rows left. A mapped text column holds the most its map writes of its input's
    /// rows or dictionary; a replacement's pattern takes at most [`REGEX_BYTES`] and its table of
    /// a batch's values [`seen_bytes`]. A number read from text holds each dictionary entry's,
    /// and its column's name. A `||` holds its parts' rows back to back, and a mask.
    pub(crate) fn bytes_for(
        computed: &[Computed],
        catalog: &[CatalogColumn],
        limits: Limits,
    ) -> usize {
        let Limits {
            batch_rows,
            dictionary_bytes,
            ..
        } = limits;
        let dictionary = size_of::<DictEntries>() + 2 * ARC_BYTES;
        let entries = dictionary_bytes / 4;
        let ints = batch_rows * (size_of::<i64>() + 1);
        let texts = (batch_rows + 1) * size_of::<u32>() + batch_rows;
        let ids = batch_rows * (size_of::<u32>() + 1);
        let of_text =
            |id: u32| (catalog.get(id as usize)).is_some_and(|c| c.kind() == ColumnKind::Text);
        let tests = |branches: &[_]| {
            (branches.iter())
                .map(|branch: &Branch| Case::when_bytes(&branch.when, batch_rows, entries))
                .fold(mask_bytes(batch_rows), usize::saturating_add)
        };
        (computed.iter().zip(bounds(computed, limits)))
            .map(|(column, bound)| match &column.expr {
                ColumnExpr::MinuteOfHour { .. }
                | ColumnExpr::ByteLength { .. }
                | ColumnExpr::CharLength { .. } => ints + 2 * dictionary_bytes + dictionary,
                // Both halves of each row, and of each dictionary entry.
                ColumnExpr::Fingerprint { .. } => 2 * ints + 4 * dictionary_bytes,
                // A number or none, 16 bytes, of each entry.
                ColumnExpr::Cast { column, .. } if of_text(*column) => {
                    let name = name_of(*column, computed, catalog).map_or(0, |name| name.len());
                    ints + 4 * dictionary_bytes + name
                }
                ColumnExpr::FingerprintHigh { .. } => 0,
                // A text found is where it starts and its length, as wide as a number.
                ColumnExpr::RowId
                | ColumnExpr::Place { .. }
                | ColumnExpr::Found { .. }
                | ColumnExpr::Constant(Value::Int(_) | Value::Float(_)) => ints,
                // Its rows, and each operand's widened, which is more than two texts' mask.
                ColumnExpr::Arith { .. }
                | ColumnExpr::Cast { .. }
                | ColumnExpr::Math { .. }
                | ColumnExpr::Round { .. }
                | ColumnExpr::Compare { .. }
                | ColumnExpr::Like { .. }
                | ColumnExpr::Day { .. }
                | ColumnExpr::DatePart { .. }
                | ColumnExpr::DateTrunc { .. }
                | ColumnExpr::DateSub { .. }
                | ColumnExpr::AddDays { .. }
                | ColumnExpr::AddInterval { .. } => {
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
                ColumnExpr::Concat { .. }
                | ColumnExpr::Strftime { .. }
                | ColumnExpr::Printed { .. } => {
                    (texts + mask_bytes(batch_rows)).saturating_add(bound.rows.max(1))
                }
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
            .zip(computed)
            .map(|(held, column)| {
                held.saturating_add(size_of::<Column>() + boxed_bytes(&column.expr))
            })
            .fold(0, usize::saturating_add)
    }

    /// Compute the columns of `stage`, after those of the stages before it, for `batch`'s rows
    /// that `selected` keeps (mask words; all without), to lend after its own. An expression
    /// that can fail is checked on those rows alone: others may hold whatever the scanner left
    /// in them.
    pub(crate) fn fill_stage<'c, 'b>(
        &'c mut self,
        stage: usize,
        batch: &'c WcolBatch<'b>,
        selected: Option<&[u32]>,
    ) -> WcolResult<Filled<'c, 'b>> {
        let rows = batch.row_count;
        self.filled = None;
        let first = stage.checked_sub(1).map_or(0, |before| self.ends[before]);
        for at in first..self.ends[stage] {
            let (done, rest) = self.columns.split_at_mut(at);
            let column = &mut rest[0];
            let input = match column.input {
                Input::Nothing => None,
                Input::Read(id) => Some(read_column(batch, id)?),
                Input::Computed(from) => Some(view(done, from, batch)?),
            };
            if rows > column.present.len() {
                return Err(format!("a batch of {rows} rows past the computed column's").into());
            }
            let (id, present) = (column.id, &mut column.present[..]);
            match (&mut column.kind, input) {
                (Kind::Int(ints), input) => ints.compute(id, input, batch, present)?,
                (Kind::Strftime(written), Some(input)) => {
                    written.compute(id, input, rows, selected, present)?
                }
                (Kind::Strftime(_), None) => {
                    return Err(format!("STRFTIME column {id} has no input").into())
                }
                (Kind::Fingerprint(prints), Some(input)) => {
                    prints.compute(id, input, batch, selected, present)?
                }
                (Kind::Fingerprint(_), None) => {
                    return Err(format!("fingerprint column {id} has no input").into())
                }
                (Kind::FingerprintHigh, _) => {}
                (Kind::Text(text), Some(input)) => {
                    text.compute(id, input, batch, selected, present)?
                }
                (Kind::Text(_), None) => {
                    return Err(format!("text column {id} has no input").into())
                }
                // These may read any columns before them.
                (Kind::Case(case), _) => with_lent(&mut self.room, done, batch, |lent| {
                    case.compute(id, lent, selected, present)
                })?,
                (Kind::Number(number), _) => with_lent(&mut self.room, done, batch, |lent| {
                    number.compute(id, lent, selected, present)
                })?,
                (Kind::ReadNumber(read), Some(input)) => {
                    read.compute(id, input, batch, selected, present)?
                }
                (Kind::ReadNumber(_), None) => {
                    return Err(format!("cast column {id} has no input").into())
                }
                (Kind::TextCompare(compare), _) => {
                    with_lent(&mut self.room, done, batch, |lent| {
                        compare.compute(id, lent, selected, present)
                    })?
                }
                (Kind::Concat(concat), _) => with_lent(&mut self.room, done, batch, |lent| {
                    concat.compute(id, lent, selected, present)
                })?,
                (Kind::Places(places), Some(input)) => {
                    places.compute(id, input, rows, selected, present)?
                }
                (Kind::Found(found), Some(places)) => {
                    found.compute(id, places, rows, selected, present)?
                }
                (Kind::Places(_) | Kind::Found(_), None) => {
                    return Err(format!("computed column {id} has no key").into())
                }
                (Kind::Word { .. } | Kind::Float(_), _) => {}
            }
        }
        if stage + 1 == self.ends.len() {
            self.filled = Some(rows);
        }
        Ok(Filled {
            columns: &self.columns[..self.ends[stage]],
            room: &mut self.room,
            batch,
        })
    }

    /// [`Self::fill_stage`] of the last.
    pub(crate) fn fill_last<'c, 'b>(
        &'c mut self,
        batch: &'c WcolBatch<'b>,
        selected: Option<&[u32]>,
    ) -> WcolResult<Filled<'c, 'b>> {
        self.fill_stage(self.ends.len() - 1, batch, selected)
    }

    /// The columns as they were last filled, for `batch` lent again.
    pub(crate) fn again<'c, 'b>(
        &'c mut self,
        batch: &'c WcolBatch<'b>,
    ) -> WcolResult<Filled<'c, 'b>> {
        if self.filled != Some(batch.row_count) {
            return Err("computed columns not filled for the batch they are lent with".into());
        }
        Ok(Filled {
            columns: &self.columns,
            room: &mut self.room,
            batch,
        })
    }
}

/// A batch and the computed columns filled for it.
pub(crate) struct Filled<'c, 'b> {
    batch: &'c WcolBatch<'b>,
    columns: &'c [Column],
    room: &'c mut Vec<WcolColumn<'static>>,
}

impl Filled<'_, '_> {
    /// `f` of the batch with the columns after its own.
    pub(crate) fn with<T>(self, f: impl FnOnce(&WcolBatch<'_>) -> WcolResult<T>) -> WcolResult<T> {
        with_lent(self.room, self.columns, self.batch, f)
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
    WcolBatch::new(batch.row_count, batch.dict_scope, room)
}

fn read_column<'a>(batch: &WcolBatch<'a>, id: u32) -> WcolResult<WcolColumn<'a>> {
    batch
        .columns
        .iter()
        .find(|column| column.column() == id)
        .copied()
        .ok_or_else(|| format!("column {id} was not decoded").into())
}

/// Row `row`'s bytes: none where its span lies outside them, as one the scanner left unset may.
fn row_text<'a>(
    offsets: &[u32],
    lengths: Option<&[u32]>,
    bytes: &'a [u8],
    row: usize,
) -> Option<&'a [u8]> {
    let start = *offsets.get(row)? as usize;
    match lengths {
        Some(lengths) => bytes.get(start..)?.get(..*lengths.get(row)? as usize),
        None => bytes.get(start..*offsets.get(row + 1)? as usize),
    }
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
    let present = &column.present[..rows];
    // A dictionary derived entry by entry has its input's ids and presence.
    let input = || -> WcolResult<(&'a [u32], &'a [u8])> {
        let input = match column.input {
            Input::Read(id) => read_column(batch, id)?,
            Input::Computed(from) => view(columns, from, batch)?,
            Input::Nothing => return Err("a derived dictionary with no input".into()),
        };
        match input {
            WcolColumn::DictId { ids, present, .. } => Ok((ids, present)),
            _ => Err(format!("computed column {id}'s input lost its dictionary").into()),
        }
    };
    let dict = |(ids, present), dictionary| WcolColumn::DictId {
        column: id,
        ids,
        present,
        dictionary: DictRef::Shared(dictionary),
    };
    Ok(match &column.kind {
        Kind::Int(ints) => match &ints.held {
            Held::Plain => WcolColumn::I64 {
                column: id,
                values: IntValues::I64(&ints.values[..rows]),
                present,
            },
            Held::Derived { dictionary, .. } => dict(input()?, dictionary),
        },
        Kind::Text(text) => match text.view(rows) {
            TextView::Plain { offsets, bytes } => WcolColumn::Utf8 {
                column: id,
                offsets,
                lengths: None,
                bytes,
                present,
            },
            TextView::Mapped { dictionary } => dict(input()?, dictionary),
        },
        Kind::Case(case) => case.view(id, rows, present),
        Kind::Number(number) => number.view(id, rows, present),
        Kind::ReadNumber(read) => read.view(id, rows, present),
        Kind::Strftime(written) => written.view(id, rows, present),
        Kind::Fingerprint(prints) => WcolColumn::I64 {
            column: id,
            values: IntValues::I64(&prints.low[..rows]),
            present,
        },
        Kind::FingerprintHigh => match column.input {
            Input::Computed(from) => match &columns[from] {
                Column {
                    kind: Kind::Fingerprint(prints),
                    present,
                    ..
                } => WcolColumn::I64 {
                    column: id,
                    values: IntValues::I64(&prints.high[..rows]),
                    present: &present[..rows],
                },
                _ => return Err(format!("computed column {id} reads no fingerprint").into()),
            },
            _ => return Err(format!("computed column {id} reads no fingerprint").into()),
        },
        Kind::TextCompare(compare) => compare.view(id, rows, present),
        Kind::Concat(concat) => concat.view(id, rows, present),
        Kind::Places(places) => WcolColumn::I64 {
            column: id,
            values: IntValues::I64(&places.values[..rows]),
            present,
        },
        Kind::Found(found) => found.view(id, rows, present)?,
        Kind::Word { ids, dictionary } => dict((&ids[..rows], present), dictionary),
        Kind::Float(values) => WcolColumn::F64 {
            column: id,
            values: FloatValues::F64(&values[..rows]),
            present,
        },
    })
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
