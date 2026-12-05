//! PWCL v5, the payload of a WCS1 Partial frame: the subset the reducer supports, decoded into
//! canonical keys and row-major aggregate rows, and encoded back.
//!
//! Supported: integer, float and string key parts with NULLs; COUNT(*), COUNT, SUM, AVG, MIN,
//! MAX, COUNT(DISTINCT) and approx_count_distinct. Rejected as [`DecodeError::Unsupported`]:
//! unknown header flags.
//!
//! A partial with a COUNT(DISTINCT) holds (group, value) pairs: the counted value is its last
//! key part, and the aggregate a count of the pair's non-NULL rows. Such a schema's
//! [`Schema::output`] is the groups the pairs fold into: the same parts but the last, and the
//! COUNT(DISTINCT)s as COUNTs. The reducer decodes pairs and encodes only groups.
//!
//! A header's LIMIT, OFFSET and ranked flag are a [`Label`]: a producer's describes the query,
//! and a reducer's what it kept. As in the engine, an input's label is read and ignored, and
//! [`encode`] writes the label it is given.
//!
//! A partial stores every aggregate as 11 stat columns (count, flags, an i128 sum/min/max as
//! low and high words, f64 sum/min/max bits). Finalisation reads `count` for COUNT kinds, and
//! `flags & 1` (integer) plus the kind's own field otherwise, so those are all that is decoded
//! and all that is encoded; the other stat columns are written as constant zero.
//!
//! An approx_count_distinct ([`APPROX_DISTINCT`]) is a count, in its stat columns as a COUNT's,
//! and a HyperLogLog sketch per row, in a trailer entry per such aggregate after the columns:
//! its aggregate index, `rows + 1` offsets and the encoded sketches. A sketch is sparse (tag 0,
//! an entry count, then `(register u16, rank u8)` entries in register order) or dense (tag 1,
//! then every register's rank). Decoding checks each sketch where it lies in the payload and
//! points its row at it ([`Agg::Sketch`]); encoding copies each row's stored sketch, which is
//! already the engine's bytes ([`crate::sketch`]).
//!
//! A string key part's values follow the sketches, in a trailer entry per part: its key index,
//! `rows + 1` offsets, the bytes, and a NULL flag per row. Its key column holds placeholder
//! zeros and the same NULL flags.
//!
//! Keys are decoded into, and encoded from, the canonical form of [`crate::key`].
//! [`Schema::max_key_bytes`] bounds every key: [`open`] rejects a longer one, so every group the
//! reducer holds fits a frame of its own.

use core::ops::Range;

use crate::agg::{self, Agg, AggError, State};
use crate::bytes::{le_u32, le_u64};
use crate::key::{self, Layout};
use crate::sketch::{self, DENSE, MAX_SKETCH, SPARSE, SPARSE_MAX};
use crate::stream::{write_header, FrameKind, HEADER_BYTES, MAX_PAYLOAD};
use crate::table::Batch;
use crate::{filled, vec_with, ConfigError, Invalid};

const MAGIC: &[u8; 4] = b"PWCL";
const VERSION: u8 = 5;
const KEY_COLUMN: u32 = 10_000;
const STAT_COLUMN: u32 = 20_000;
const STAT_FIELDS: usize = 11;
const COUNT: usize = 0;
const FLAGS: usize = 1;
/// Value encodings, by wire tag.
const CONSTANT: u8 = 0;
const VARINT: u8 = 1;
const FIXED: u8 = 2;
const SAME_AS: u8 = 3;
const WHOLE_F64: u8 = 4;
/// Null encodings, by wire tag.
const NULLS_CONSTANT: u8 = 0;
const NULLS_RAW: u8 = 1;
/// The `f64` stat fields: sum, min and max.
const FLOAT_FIELDS: [usize; 3] = [8, 9, 10];
/// The flags the existing engine writes on a non-empty integer (or count) stat.
const INT_FLAGS: i64 = 1 | 4;

/// The wire kind of `COUNT(DISTINCT col)`: in a partial, a count of the non-NULL rows of each
/// (group, value) pair, the value being the last key part.
pub const COUNT_DISTINCT: u8 = 7;
const KIND_COUNT: u8 = 1;
/// The wire kind of `approx_count_distinct(col)`: a count of the non-NULL rows and a sketch.
pub const APPROX_DISTINCT: u8 = 6;

/// What every partial frame of a job carries, fixed by the plan.
#[derive(Clone, Debug)]
pub struct Schema {
    key_parts: usize,
    float_keys: u32,
    string_keys: u32,
    specs: Vec<AggSpec>,
    aggs: Vec<Agg>,
    keys: Keys,
}

/// What a row's key is.
#[derive(Clone, Debug)]
pub(crate) enum Keys {
    /// A group's canonical key, of every key part.
    Groups(Layout),
    /// A COUNT(DISTINCT)'s (group, value) pair: the group's canonical key, then the counted
    /// value's, a key of the last part alone. The pairs fold into groups of `output`.
    Pairs { value: Layout, output: Box<Schema> },
}

/// One aggregate: its wire kind (0 COUNT(*), 1 COUNT, 2 SUM, 3 AVG, 4 MIN, 5 MAX,
/// [`APPROX_DISTINCT`], [`COUNT_DISTINCT`]), its wire column id, and the state the reducer keeps
/// for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AggSpec {
    pub kind: u8,
    pub column: u32,
    pub agg: Agg,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodeError {
    Truncated,
    Magic,
    Version(u8),
    /// The header, aggregates, columns or string entries differ from the job's schema, or a
    /// column repeats.
    Schema,
    /// A feature outside the supported subset, including unknown header flags.
    Unsupported,
    Encoding(u8),
    /// More rows than the payload has bytes, or a column with the wrong number of values.
    Rows,
    /// More key bytes than the caller's workspace holds: a bug in the caller, not in the input.
    Workspace,
    Trailing,
    /// A stat's integer flag disagrees with its aggregate's type.
    Type,
    /// A stat's count is negative.
    Count,
    /// A string entry's offsets do not run from 0 to its length without decreasing, its NULL
    /// flags are not 0 or 1, disagree with its key column's or mark a non-empty value, or its
    /// key column holds a value other than the placeholder 0.
    StringKey,
    /// A key longer than [`Schema::max_key_bytes`].
    KeyTooLong,
    /// A sketch entry is missing, out of order or for another aggregate is `Schema`. Otherwise:
    /// its offsets do not run from 0 to its length without decreasing, or a sketch is truncated,
    /// has bytes after it, has an unknown tag, more than [`SPARSE_MAX`] or unsorted entries, a
    /// register or rank out of range (a sparse entry's rank is 1 to [`agg::MAX_RANK`], a dense
    /// rank at most that), or registers set with a count of zero.
    Sketch,
}

/// A partial header's LIMIT (`u32::MAX` for none), OFFSET, and whether its groups were ranked by
/// a count (flag bit 1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Label {
    pub limit: u32,
    pub offset: u32,
    pub ranked: bool,
}

impl Label {
    /// No LIMIT, no OFFSET, not ranked.
    pub const NONE: Label = Label {
        limit: u32::MAX,
        offset: 0,
        ranked: false,
    };
}

/// A frame [`open`] has validated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub rows: usize,
    pub passed_rows: u64,
}

/// Where decoding is in an [`open`]ed frame: each column's place, a [`Slot`] per decoded
/// value, and each sketch and string entry's place. [`Cursor::new`] sizes it for a schema;
/// [`open`] resets it for each frame, and [`decode_rows`] advances it.
#[derive(Debug)]
pub struct Cursor {
    /// Capacity [`Schema::columns`]; it never grows.
    columns: Vec<Column>,
    slots: Box<[Slot]>,
    sketches: Box<[Spans]>,
    strings: Box<[Spans]>,
}

impl Cursor {
    pub fn new(schema: &Schema) -> Result<Self, ConfigError> {
        Ok(Self {
            columns: vec_with(schema.columns())?,
            slots: filled(schema.slots(), Slot::default())?,
            sketches: filled(schema.sketches(), Spans::default())?,
            strings: filled(schema.string_parts(), Spans::default())?,
        })
    }

    /// Bytes [`Cursor::new`] allocates. A schema whose row fits a frame has few enough columns
    /// that this cannot overflow.
    pub fn bytes_for(schema: &Schema) -> usize {
        use core::mem::size_of;
        schema.columns() * size_of::<Column>()
            + schema.slots() * size_of::<Slot>()
            + (schema.sketches() + schema.string_parts()) * size_of::<Spans>()
    }
}

/// Where one decoded value is read from, and how far: one slot per key part, then four per
/// aggregate (count, flags, the value's low word, its high word). Slots that share a source
/// column (a copy, or an unused high word) read it independently. A string part's slot gives
/// only its NULL flags, which are read by row.
///
/// [`open`] places every slot at row 0; [`decode_rows`] advances them. Their positions are a
/// cache of decoding progress, derivable by decoding from row 0 again.
#[derive(Clone, Copy, Debug)]
struct Slot {
    encoding: Encoding,
    at: usize,
    nulls: Nulls,
}

impl Default for Slot {
    fn default() -> Self {
        Self {
            encoding: Encoding::Constant(0),
            at: 0,
            nulls: Nulls::Constant(1),
        }
    }
}

/// Where a sketch or string part's trailer entry is in an [`open`]ed payload: its `rows + 1`
/// offsets and its bytes. Values are read by row, so these never move.
#[derive(Clone, Copy, Debug, Default)]
struct Spans {
    offsets: usize,
    bytes: usize,
}

/// A column's place in the payload, found by one pass over the column directory.
#[derive(Clone, Copy, Debug)]
struct Column {
    id: u32,
    values: Source,
    nulls: Nulls,
}

#[derive(Clone, Copy, Debug)]
enum Source {
    Encoded(Encoding, usize),
    /// The values of an earlier column, by index.
    SameAs(usize),
}

#[derive(Clone, Copy, Debug)]
enum Encoding {
    Constant(i64),
    Varint,
    /// Zigzag varints of f64 values that are all whole numbers.
    WholeF64,
    Fixed,
}

#[derive(Clone, Copy, Debug)]
enum Nulls {
    /// One byte for every row: 1 present, 0 NULL.
    Constant(u8),
    Raw(usize),
}

impl Schema {
    /// A schema of `key_parts` key parts, the parts in `float_keys` floats and those in
    /// `string_keys` strings. With a [`COUNT_DISTINCT`] aggregate, rows are (group, value) pairs
    /// whose value is the last key part, and every such aggregate must count it (the same wire
    /// column).
    pub fn new(
        key_parts: usize,
        float_keys: u32,
        string_keys: u32,
        specs: Vec<AggSpec>,
    ) -> Result<Self, ConfigError> {
        let within = |mask: u32| key_parts == 32 || mask >> key_parts == 0;
        if key_parts > 32 || !within(float_keys | string_keys) || float_keys & string_keys != 0 {
            return Err(ConfigError::Invalid(Invalid::KeyParts));
        }
        if key_parts == 0 && specs.is_empty() {
            return Err(ConfigError::Invalid(Invalid::Empty));
        }
        let fits = |s: &AggSpec| {
            use Agg::*;
            matches!(
                (s.kind, s.agg),
                (0 | 1 | COUNT_DISTINCT, Count)
                    | (2 | 3, SumInt | SumFloat)
                    | (4, MinInt | MinFloat)
                    | (5, MaxInt | MaxFloat)
                    | (APPROX_DISTINCT, Sketch)
            )
        };
        if !specs.iter().all(fits) {
            return Err(ConfigError::Invalid(Invalid::AggregateState));
        }
        let keys = keys(key_parts, float_keys, string_keys, &specs)?;
        let aggs = specs.iter().map(|s| s.agg).collect();
        let schema = Self {
            key_parts,
            float_keys,
            string_keys,
            specs,
            aggs,
            keys,
        };
        if frame_bytes(&schema, 1, schema.max_sketch_bytes()) > MAX_PAYLOAD {
            return Err(ConfigError::Invalid(Invalid::RowTooLarge));
        }
        Ok(schema)
    }

    pub fn aggs(&self) -> &[Agg] {
        &self.aggs
    }

    pub fn specs(&self) -> &[AggSpec] {
        &self.specs
    }

    /// Whether the query has a GROUP BY: a pair's value is not a group part.
    pub fn grouped(&self) -> bool {
        match &self.keys {
            Keys::Groups(_) => self.key_parts > 0,
            Keys::Pairs { output, .. } => output.grouped(),
        }
    }

    /// The schema of the reducer's output: this one, or for pairs, that of the groups they
    /// fold into, whose COUNT(DISTINCT)s are COUNTs.
    pub fn output(&self) -> &Schema {
        match &self.keys {
            Keys::Groups(_) => self,
            Keys::Pairs { output, .. } => output,
        }
    }

    /// Where a key's parts lie in its canonical key; `None` for pairs, whose key is two canonical
    /// keys, a group's then a value's. Keys of either are sized by [`Schema::key_fixed`] and
    /// [`Schema::max_key_bytes`].
    pub fn key_layout(&self) -> Option<Layout> {
        match &self.keys {
            Keys::Groups(layout) => Some(*layout),
            Keys::Pairs { .. } => None,
        }
    }

    /// Where the group parts lie in the key's first canonical key: the whole key for groups.
    fn group_layout(&self) -> Layout {
        match &self.keys {
            Keys::Groups(layout) => *layout,
            Keys::Pairs { output, .. } => output.group_layout(),
        }
    }

    /// Whether rows are (group, value) pairs, which the reducer folds into groups to output.
    pub fn pairs(&self) -> bool {
        matches!(self.keys, Keys::Pairs { .. })
    }

    pub(crate) fn keys(&self) -> &Keys {
        &self.keys
    }

    /// For pairs, where the value's key starts: the length of its group's key.
    pub fn pair_value_at(&self, key: &[u8]) -> Option<usize> {
        match &self.keys {
            Keys::Groups(_) => None,
            Keys::Pairs { output, .. } => Some(output.group_layout().len_of(key)),
        }
    }

    /// The canonical keys a row's key is made of, one after the other, each with the key parts
    /// it holds: the group's, then a pair's value's. A group's second holds none, and has no
    /// bytes.
    fn segments(&self) -> [(Layout, Range<usize>); 2] {
        let k = self.key_parts;
        match &self.keys {
            Keys::Groups(layout) => [(*layout, 0..k), (Layout::new(0, 0), k..k)],
            Keys::Pairs { value, output } => {
                [(output.group_layout(), 0..k - 1), (*value, k - 1..k)]
            }
        }
    }

    /// Bytes of every key but its string values.
    pub fn key_fixed(&self) -> usize {
        self.segments()
            .iter()
            .map(|(layout, _)| layout.fixed())
            .sum()
    }

    /// The longest key: one whose row alone fills a frame in the worst case.
    pub fn max_key_bytes(&self) -> usize {
        let fixed = self.key_fixed();
        match self.string_keys {
            0 => fixed,
            _ => fixed + MAX_PAYLOAD - frame_bytes(self, 1, self.max_sketch_bytes()),
        }
    }

    /// The bytes a row's sketches encode in at most: every one a longest sparse sketch.
    pub fn max_sketch_bytes(&self) -> usize {
        self.sketches() * MAX_SKETCH
    }

    pub fn string_parts(&self) -> usize {
        self.string_keys.count_ones() as usize
    }

    /// Aggregates with a sketch: each has a trailer entry.
    pub fn sketches(&self) -> usize {
        self.sketch_spans().count()
    }

    /// Each aggregate with a sketch, in order: its index, and its words in a row.
    fn sketch_spans(&self) -> impl Iterator<Item = (usize, Range<usize>)> + '_ {
        let spans = agg::spans(&self.aggs).enumerate();
        spans.filter_map(|(index, (g, words))| (g == Agg::Sketch).then_some((index, words)))
    }

    pub fn row_words(&self) -> usize {
        agg::row_words(&self.aggs)
    }

    /// Columns a frame of this schema has.
    pub fn columns(&self) -> usize {
        self.key_parts + STAT_FIELDS * self.specs.len()
    }

    /// [`Slot`]s a frame of this schema decodes through.
    pub fn slots(&self) -> usize {
        self.key_parts + 4 * self.specs.len()
    }

    fn is_string(&self, part: usize) -> bool {
        (self.string_keys >> part) & 1 == 1
    }

    fn is_float(&self, part: usize) -> bool {
        (self.float_keys >> part) & 1 == 1
    }

    /// The integer and float parts, in key order.
    fn numeric_indices(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.key_parts).filter(|&p| !self.is_string(p))
    }

    /// The string parts, in key order.
    fn string_indices(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.key_parts).filter(|&p| self.is_string(p))
    }
}

/// What a schema's rows are keyed by: groups, or with a [`COUNT_DISTINCT`], (group, value)
/// pairs, which fold into groups of the same parts but the last, counted by COUNTs.
fn keys(
    key_parts: usize,
    float_keys: u32,
    string_keys: u32,
    specs: &[AggSpec],
) -> Result<Keys, ConfigError> {
    let layout = |parts: Range<usize>| {
        let strings = parts
            .clone()
            .filter(|p| (string_keys >> p) & 1 == 1)
            .count();
        Layout::new(parts.len() - strings, strings)
    };
    let mut distinct = specs.iter().filter(|s| s.kind == COUNT_DISTINCT);
    let Some(first) = distinct.next() else {
        return Ok(Keys::Groups(layout(0..key_parts)));
    };
    if key_parts == 0 {
        return Err(ConfigError::Invalid(Invalid::DistinctWithoutValue));
    }
    if distinct.any(|s| s.column != first.column) {
        return Err(ConfigError::Invalid(Invalid::DistinctColumns));
    }
    let last = key_parts - 1;
    let group = (1u32 << last) - 1;
    let counts = specs.iter().map(|&s| match s.kind {
        COUNT_DISTINCT => AggSpec {
            kind: KIND_COUNT,
            ..s
        },
        _ => s,
    });
    let output = Schema::new(
        last,
        float_keys & group,
        string_keys & group,
        counts.collect(),
    )?;
    Ok(Keys::Pairs {
        value: layout(last..key_parts),
        output: Box::new(output),
    })
}

/// Write at the start of `key` the key whose every part is NULL, and return its length: none for
/// an ungrouped group, a NULL value's for an ungrouped pair.
pub fn null_key(schema: &Schema, key: &mut [u8]) -> usize {
    let mut at = 0;
    for (layout, parts) in schema
        .segments()
        .iter()
        .filter(|(_, parts)| !parts.is_empty())
    {
        let segment = &mut key[at..][..layout.fixed()];
        segment.fill(0);
        key::put_mask(segment, ((1u64 << parts.len()) - 1) as u32);
        at += segment.len();
    }
    at
}

/// Validate `payload` whole and place `cursor` at its first row.
pub fn open(payload: &[u8], schema: &Schema, cursor: &mut Cursor) -> Result<Header, DecodeError> {
    let mut r = Reader { b: payload, at: 0 };
    let header = read_header(&mut r, schema)?;
    read_directory(&mut r, header.rows, &mut cursor.columns)?;
    let values = read_trailer(&mut r, schema, header.rows, cursor)?;
    if r.at != payload.len() {
        return Err(DecodeError::Trailing);
    }
    place_slots(schema, &cursor.columns, &mut cursor.slots)?;
    check_key_lengths(payload, schema, &cursor.strings, header.rows, values)?;
    Ok(header)
}

/// The header, up to the column directory: it must describe `schema`'s frames.
fn read_header(r: &mut Reader, schema: &Schema) -> Result<Header, DecodeError> {
    if r.bytes(4)? != MAGIC {
        return Err(DecodeError::Magic);
    }
    match r.u8()? {
        VERSION => {}
        v => return Err(DecodeError::Version(v)),
    }
    let flags = r.u8()?;
    // Bit 0 is `grouped`, checked below. Bit 1, the limit and the offset are the producer's
    // label, which the reducer's own spec overrides.
    if flags & !0b11 != 0 {
        return Err(DecodeError::Unsupported);
    }
    r.bytes(8)?;
    let key_parts = usize::from(r.u8()?);
    if (flags & 1 != 0) != schema.grouped()
        || key_parts != schema.key_parts
        || (r.u32()?, r.u32()?) != (schema.float_keys, schema.string_keys)
        || r.u32()? as usize != schema.specs.len()
    {
        return Err(DecodeError::Schema);
    }
    for spec in &schema.specs {
        if (r.u8()?, r.u32()?) != (spec.kind, spec.column) {
            return Err(DecodeError::Schema);
        }
    }
    let passed_rows = r.u64()?;
    // As the existing engine does: no valid partial has more rows than payload bytes.
    let rows = r.u32()? as usize;
    if rows > r.b.len() {
        return Err(DecodeError::Rows);
    }
    Ok(Header { rows, passed_rows })
}

/// The column directory, into `columns`, whose capacity is the schema's column count.
fn read_directory(
    r: &mut Reader,
    rows: usize,
    columns: &mut Vec<Column>,
) -> Result<(), DecodeError> {
    columns.clear();
    for _ in 0..r.u32()? {
        if columns.len() == columns.capacity() {
            return Err(DecodeError::Schema);
        }
        let column = read_column(r, columns.len(), rows)?;
        if columns.iter().any(|c| c.id == column.id) {
            return Err(DecodeError::Schema);
        }
        columns.push(column);
    }
    Ok(())
}

/// The trailer: an entry per sketch, placed in `cursor.sketches`, then an entry per string
/// part, placed in `cursor.strings`. Returns the bytes of every string value in the frame.
/// Sketches themselves are read as their rows are decoded.
fn read_trailer(
    r: &mut Reader,
    schema: &Schema,
    rows: usize,
    cursor: &mut Cursor,
) -> Result<usize, DecodeError> {
    if r.u32()? as usize != schema.sketches() {
        return Err(DecodeError::Schema);
    }
    for (s, (index, _)) in cursor.sketches.iter_mut().zip(schema.sketch_spans()) {
        if r.u32()? as usize != index {
            return Err(DecodeError::Schema);
        }
        let (spans, len) = read_spans(r, rows)?;
        if !ordered(r.b, spans, rows, len) {
            return Err(DecodeError::Sketch);
        }
        *s = spans;
    }
    let entries = r.u32()? as usize;
    // The engine leaves out string entries when a partial has no rows.
    if entries != schema.string_parts() && (rows, entries) != (0, 0) {
        return Err(DecodeError::Schema);
    }
    let mut values = 0;
    let parts = cursor.strings.iter_mut().zip(schema.string_indices());
    for (s, part) in parts.take(entries) {
        if usize::from(r.u8()?) != part {
            return Err(DecodeError::Schema);
        }
        let (spans, len) = read_spans(r, rows)?;
        values += len;
        if r.u32()? as usize != rows {
            return Err(DecodeError::Rows);
        }
        let flags = r.bytes(rows)?;
        *s = spans;
        let column = slot(&cursor.columns, KEY_COLUMN + part as u32)?;
        check_strings(r.b, *s, len, flags, column)?;
    }
    Ok(values)
}

/// A trailer entry's `rows + 1` offsets, its length and its bytes; returns where they are, and
/// the length.
fn read_spans(r: &mut Reader, rows: usize) -> Result<(Spans, usize), DecodeError> {
    let offsets = r.at;
    let offsets_len = rows.checked_add(1).and_then(|n| n.checked_mul(4));
    r.bytes(offsets_len.ok_or(DecodeError::Rows)?)?;
    let len = r.u32()? as usize;
    let bytes = r.at;
    r.bytes(len)?;
    Ok((Spans { offsets, bytes }, len))
}

/// Whether an entry's offsets run from 0 to `len` without decreasing, as the engine writes them.
fn ordered(payload: &[u8], s: Spans, rows: usize, len: usize) -> bool {
    let rising = (0..rows).all(|row| offset(payload, s, row) <= offset(payload, s, row + 1));
    offset(payload, s, 0) == 0 && offset(payload, s, rows) == len && rising
}

/// A slot for each key part, then four for each aggregate: count, flags, and the value's two
/// words (or the count again where it has fewer).
fn place_slots(schema: &Schema, columns: &[Column], slots: &mut [Slot]) -> Result<(), DecodeError> {
    for (part, s) in slots[..schema.key_parts].iter_mut().enumerate() {
        *s = slot(columns, KEY_COLUMN + part as u32)?;
    }
    for (index, &g) in schema.aggs.iter().enumerate() {
        let value = |i: usize| value_fields(g).get(i).copied().unwrap_or(COUNT);
        let fields = [COUNT, FLAGS, value(0), value(1)];
        for (j, field) in fields.into_iter().enumerate() {
            slots[schema.key_parts + 4 * index + j] = slot(columns, stat_id(index, field))?;
        }
    }
    Ok(())
}

/// Every row's key is within [`Schema::max_key_bytes`]. No key's values exceed the frame's, so
/// only a frame holding more `values` bytes than one key may needs each row checked.
fn check_key_lengths(
    payload: &[u8],
    schema: &Schema,
    strings: &[Spans],
    rows: usize,
    values: usize,
) -> Result<(), DecodeError> {
    let (max, fixed) = (schema.max_key_bytes(), schema.key_fixed());
    let too_long = |row| key_len(payload, fixed, strings, row) > max;
    if values > max - fixed && (0..rows).any(too_long) {
        return Err(DecodeError::KeyTooLong);
    }
    Ok(())
}

/// Decode `rows` of an [`open`]ed `payload`, the next ones `cursor` is at: their keys into
/// `keys`, with `rows.len() + 1` offsets from 0 in `key_offsets`, and their states into `out`
/// (row-major). `cursor` advances past them.
///
/// Every key is sized from the string offsets and placed before the cursor moves, so keys that
/// do not fit `keys` fail with `Rows` having decoded nothing. A stat's count and type are
/// checked row by row, so a bad cell can fail a frame after earlier slices of it were applied.
/// Decode errors are terminal for the reducer.
pub fn decode_rows(
    payload: &[u8],
    schema: &Schema,
    cursor: &mut Cursor,
    rows: Range<usize>,
    key_offsets: &mut [u32],
    keys: &mut [u8],
    out: &mut [u64],
) -> Result<(), DecodeError> {
    let (first, n) = (rows.start, rows.len());
    place_keys(payload, schema, cursor, rows, key_offsets, keys)?;
    decode_numeric_parts(payload, schema, cursor, first, &key_offsets[..n], keys)?;
    decode_stats(
        payload,
        schema,
        &mut cursor.slots[schema.key_parts..],
        n,
        out,
    )?;
    decode_sketches(payload, schema, &cursor.sketches, first, n, out)
}

/// Each row's key, sized from the string offsets, with its NULL masks and string values; the
/// numeric parts are left for [`decode_numeric_parts`]. Reads by row, so no slot moves.
fn place_keys(
    payload: &[u8],
    schema: &Schema,
    cursor: &Cursor,
    rows: Range<usize>,
    key_offsets: &mut [u32],
    keys: &mut [u8],
) -> Result<(), DecodeError> {
    // Each segment holding parts, with how many of them are strings.
    let segments = schema.segments().map(|(layout, parts)| {
        let strings = parts.clone().filter(|&p| schema.is_string(p)).count();
        (layout, parts, strings)
    });
    let segments = segments.iter().filter(|(_, parts, _)| !parts.is_empty());
    let fixed = schema.key_fixed();
    key_offsets[0] = 0;
    let mut end = 0;
    for (i, row) in rows.enumerate() {
        let start = end;
        end += key_len(payload, fixed, &cursor.strings, row);
        let key = keys.get_mut(start..end).ok_or(DecodeError::Workspace)?;
        key_offsets[i + 1] = u32::try_from(end).map_err(|_| DecodeError::Workspace)?;
        // String entries are in part order, and so are the segments' parts.
        let mut strings = cursor.strings.iter();
        let mut at = 0;
        for (layout, parts, n) in segments.clone() {
            let nulls = parts
                .clone()
                .filter(|&part| !present(payload, cursor.slots[part].nulls, row));
            let mask = nulls.fold(0u32, |mask, part| mask | 1 << (part - parts.start));
            let segment = &mut key[at..];
            key::put_mask(segment, mask);
            let values = strings
                .by_ref()
                .take(*n)
                .map(|&s| &payload[s.bytes..][span(payload, s, row)]);
            at += layout.put_strings(segment, values);
        }
    }
    Ok(())
}

/// Each numeric part's words, a column at a time, into the keys starting at `key_offsets`;
/// `first` is the first row's index in the frame.
fn decode_numeric_parts(
    payload: &[u8],
    schema: &Schema,
    cursor: &mut Cursor,
    first: usize,
    key_offsets: &[u32],
    keys: &mut [u8],
) -> Result<(), DecodeError> {
    let [(group, groups), (value, values)] = schema.segments();
    for (layout, parts, after_group) in [(group, groups, false), (value, values, true)] {
        let numeric = parts.filter(|&p| !schema.is_string(p));
        for (q, part) in numeric.enumerate() {
            let float = schema.is_float(part);
            let slot = &mut cursor.slots[part];
            for (i, &start) in key_offsets.iter().enumerate() {
                let value = cell(payload, slot)?;
                let word = match (present(payload, slot.nulls, first + i), float) {
                    (false, _) => 0,
                    (true, true) => agg::canonical(f64::from_bits(value as u64)).to_bits(),
                    (true, false) => value as u64,
                };
                let key = &mut keys[start as usize..];
                let at = if after_group { group.len_of(key) } else { 0 };
                layout.put_numeric(&mut key[at..], q, word);
            }
        }
    }
    Ok(())
}

/// `n` rows of states, an aggregate at a time, through its four `slots`.
fn decode_stats(
    payload: &[u8],
    schema: &Schema,
    slots: &mut [Slot],
    n: usize,
    out: &mut [u64],
) -> Result<(), DecodeError> {
    let rw = schema.row_words();
    for ((g, span), s) in agg::spans(&schema.aggs).zip(slots.chunks_exact_mut(4)) {
        for row in out[..n * rw].chunks_exact_mut(rw) {
            let count = cell(payload, &mut s[0])?;
            let int = cell(payload, &mut s[1])? & 1 != 0;
            let (lo, hi) = (cell(payload, &mut s[2])?, cell(payload, &mut s[3])?);
            let count = u64::try_from(count).map_err(|_| DecodeError::Count)?;
            let state = stat_state(g, count, int, lo, hi)?;
            agg::write(g, &mut row[span.clone()], state).map_err(|error| match error {
                AggError::Overflow => DecodeError::Count,
                // Writing a state merges no sketch, so it never finds an arena full.
                AggError::Mismatch | AggError::Full => DecodeError::Type,
            })?;
        }
    }
    Ok(())
}

/// The sketches of `n` rows, the first `first` in the frame: each checked where it lies in
/// `payload`, and its row's slot pointed at it.
fn decode_sketches(
    payload: &[u8],
    schema: &Schema,
    sketches: &[Spans],
    first: usize,
    n: usize,
    out: &mut [u64],
) -> Result<(), DecodeError> {
    let rw = schema.row_words();
    for ((_, words), &s) in schema.sketch_spans().zip(sketches) {
        for (i, row) in out[..n * rw].chunks_exact_mut(rw).enumerate() {
            let span = span(payload, s, first + i);
            let at = s.bytes + span.start..s.bytes + span.end;
            let set = check_sketch(&payload[at.clone()])?;
            let words = &mut row[words.clone()];
            if words[0] == 0 && set {
                return Err(DecodeError::Sketch);
            }
            words[1] = sketch::Slot::of(at).word();
        }
    }
    Ok(())
}

/// Check `sketch` as the engine's `Hll::decode` does, and more: it must be the whole entry, its
/// sparse ranks at least 1, and every rank at most [`agg::MAX_RANK`], as [`crate::sketch`]
/// keeps them. Whether it sets any register.
fn check_sketch(sketch: &[u8]) -> Result<bool, DecodeError> {
    let bad = Err(DecodeError::Sketch);
    match sketch.split_first() {
        Some((&SPARSE, rest)) if rest.len() >= 4 => {
            let (count, entries) = rest.split_at(4);
            let count = le_u32(count, 0) as usize;
            if count > SPARSE_MAX || entries.len() != 3 * count {
                return bad;
            }
            // The lowest register the next entry may set: entries are in register order.
            let mut next = 0;
            for entry in entries.chunks_exact(3) {
                let register = usize::from(u16::from_le_bytes([entry[0], entry[1]]));
                let rank = entry[2];
                if register < next
                    || register >= agg::REGISTERS
                    || rank == 0
                    || rank > agg::MAX_RANK
                {
                    return bad;
                }
                next = register + 1;
            }
            Ok(count > 0)
        }
        Some((&DENSE, ranks)) if ranks.len() == agg::REGISTERS => {
            // A fold, not a search that stops early, so it vectorises over the 16 KiB.
            let highest = ranks.iter().fold(0, |highest, &rank| highest.max(rank));
            match highest {
                0..=agg::MAX_RANK => Ok(highest > 0),
                _ => bad,
            }
        }
        _ => bad,
    }
}

/// The canonical key length of `row`, whose keys have `fixed` bytes besides string values.
fn key_len(payload: &[u8], fixed: usize, strings: &[Spans], row: usize) -> usize {
    let values: usize = strings.iter().map(|&s| span(payload, s, row).len()).sum();
    fixed + values
}

/// Where `row`'s value lies in a string entry's bytes.
fn span(payload: &[u8], s: Spans, row: usize) -> Range<usize> {
    offset(payload, s, row)..offset(payload, s, row + 1)
}

fn offset(payload: &[u8], s: Spans, row: usize) -> usize {
    le_u32(payload, s.offsets + 4 * row) as usize
}

/// A string entry's offsets run from 0 to `len` without decreasing; each NULL flag is 0 or 1,
/// agrees with the key column's, and marks an empty value when 0; and the key column holds only
/// placeholder zeros. The engine writes them so, and guessing which of two disagreeing flags is
/// right would be a silent fallback.
fn check_strings(
    payload: &[u8],
    s: Spans,
    len: usize,
    flags: &[u8],
    mut column: Slot,
) -> Result<(), DecodeError> {
    if !ordered(payload, s, flags.len(), len) {
        return Err(DecodeError::StringKey);
    }
    for (row, &flag) in flags.iter().enumerate() {
        let span = span(payload, s, row);
        let ok = cell(payload, &mut column)? == 0
            && match (flag, present(payload, column.nulls, row)) {
                (1, true) => true,
                (0, false) => span.is_empty(),
                _ => false,
            };
        if !ok {
            return Err(DecodeError::StringKey);
        }
    }
    Ok(())
}

/// The worst-case payload size of `rows` groups whose string values and encoded sketches hold
/// `varying` bytes in all, from [`frame_cost`].
fn frame_bytes(schema: &Schema, rows: usize, varying: usize) -> usize {
    let cost = frame_cost(schema);
    cost.per_row
        .saturating_mul(rows)
        .saturating_add(cost.once)
        .saturating_add(varying)
}

/// What part of a frame costs in the worst case: bytes once, and bytes per row.
struct Cost {
    once: usize,
    per_row: usize,
}

/// The header: magic (4), version and flags (2), limit and offset (8), key parts (1), float and
/// string masks (8), aggregate count (4), passed rows (8), rows (4), column count (4), and the
/// trailer's sketch and string-entry counts (8); then each aggregate's kind and column (5).
const HEADER: usize = 4 + 2 + 8 + 1 + 8 + 4 + 8 + 4 + 4 + 8;
const AGG_SPEC: usize = 1 + 4;
/// A numeric key column: id, fixed-words tag and NULL tag; then a word and a NULL flag a row.
const NUMERIC_KEY: Cost = Cost {
    once: 4 + 1 + 1,
    per_row: 8 + 1,
};
/// A string part: its key column's id, zero constant and NULL tag, and its trailer entry's
/// index, first offset, value length and flag count; then a NULL flag in each, and an offset,
/// a row (the values themselves are counted apart).
const STRING_KEY: Cost = Cost {
    once: (4 + 1 + 8 + 1) + (1 + 4 + 4 + 4),
    per_row: 1 + 1 + 4,
};
/// A sketch's trailer entry: its aggregate index, first offset and length; then an offset a
/// row (the sketches themselves are counted apart). Its stat columns are a count's.
const SKETCH: Cost = Cost {
    once: 4 + 4 + 4,
    per_row: 4,
};
/// A count or value stat column: id, fixed-words tag and a constant NULL flag; then a word a row.
const WIDE_STAT: Cost = Cost {
    once: 4 + 1 + 2,
    per_row: 8,
};
/// A count or integer aggregate's flags column, only ever zero (when empty) or [`INT_FLAGS`]:
/// id, varint tag and length, and a constant NULL flag; then a one-byte varint a row. A float
/// aggregate's flags are always zero, so its flags column is one of the zero columns below.
const FLAGS_STAT: Cost = Cost {
    once: 4 + 1 + 4 + 2,
    per_row: 1,
};
/// Columns known to be zero (unused stat fields, and float aggregates' flags): the first a zero
/// constant (id, tag, word, NULL flag), the rest copies of it (id, tag, column index, NULL flag).
const FIRST_ZERO: usize = 4 + 1 + 8 + 2;
const ZERO_COPY: usize = 4 + 1 + 4 + 2;

/// A frame's worst-case size, as bytes once and bytes per row, besides the string values and
/// sketches.
fn frame_cost(schema: &Schema) -> Cost {
    let (a, s) = (schema.specs.len(), schema.string_parts());
    // Counts and values; flags are counted apart.
    let wide: usize = schema.aggs.iter().map(|&g| 1 + value_fields(g).len()).sum();
    let floats = schema
        .aggs
        .iter()
        .filter(|g| matches!(g, Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat))
        .count();
    let zeros = match STAT_FIELDS * a - wide - a + floats {
        0 => 0,
        z => FIRST_ZERO + ZERO_COPY * (z - 1),
    };
    let columns = [
        (schema.key_parts - s, NUMERIC_KEY),
        (s, STRING_KEY),
        (wide, WIDE_STAT),
        (a - floats, FLAGS_STAT),
        (schema.sketches(), SKETCH),
    ];
    Cost {
        once: HEADER
            + AGG_SPEC * a
            + zeros
            + columns.iter().map(|(n, c)| n * c.once).sum::<usize>(),
        per_row: columns.iter().map(|(n, c)| n * c.per_row).sum(),
    }
}

/// The most groups a frame holds: as many as fit when every string value and sketch is empty;
/// always one. Workspace for a frame's rows and cells is sized by this.
pub fn max_frame_rows(schema: &Schema) -> usize {
    let cost = frame_cost(schema);
    let empty = cost.per_row + schema.sketches() * sketch::EMPTY.len();
    ((MAX_PAYLOAD - cost.once) / empty).max(1)
}

/// How many leading groups of `batch` one frame holds. At least one unless `batch` is empty,
/// as every key is within [`Schema::max_key_bytes`].
pub fn frame_rows(schema: &Schema, batch: Batch) -> usize {
    let (mut key_bytes, mut sketch_bytes, rw) = (0, 0, schema.row_words());
    for i in 0..batch.len() {
        key_bytes += batch.key(i).len();
        sketch_bytes += row_sketch_bytes(schema, &batch.rows[i * rw..][..rw], batch.sketches);
        if !fits_frame(schema, i + 1, key_bytes, sketch_bytes) {
            return i;
        }
    }
    batch.len()
}

/// Whether `rows` groups whose keys hold `key_bytes` bytes and whose sketches encode in
/// `sketch_bytes` bytes, in all, fit one frame: its workspace, and its payload in the worst
/// case for the rest.
pub fn fits_frame(schema: &Schema, rows: usize, key_bytes: usize, sketch_bytes: usize) -> bool {
    let string_bytes = key_bytes - rows * schema.key_fixed();
    rows <= max_frame_rows(schema)
        && frame_bytes(schema, rows, string_bytes + sketch_bytes) <= MAX_PAYLOAD
}

/// The bytes `row`'s sketches, in its holder's `sketches`, encode in.
pub fn row_sketch_bytes(schema: &Schema, row: &[u64], sketches: &[u8]) -> usize {
    let spans = schema.sketch_spans();
    spans
        .map(|(_, words)| agg::sketch_in(&row[words], sketches).len())
        .sum()
}

/// Encode the groups of `batch` as a WCS1 Partial frame at the start of `out`, returning its
/// length. Every group fits ([`frame_rows`]), `out` holds a frame, and `cells` holds
/// [`cell_columns`] columns of [`max_frame_rows`] cells. Each column takes its smallest
/// encoding (see [`put_values`]); none is larger than [`frame_cost`] assumes.
///
/// The reducer outputs groups only: `schema` is an [`Schema::output`], never one of pairs.
pub fn encode(
    out: &mut [u8],
    cells: &mut [i64],
    schema: &Schema,
    label: Label,
    passed_rows: u64,
    batch: Batch,
) -> usize {
    let n = batch.len();
    debug_assert!(
        matches!(schema.keys, Keys::Groups(_)),
        "pairs are folded before output"
    );
    debug_assert_eq!(frame_rows(schema, batch), n);
    // The groups transposed into columns of `n` cells, keys first, then each used stat field:
    // every state is read once, and choosing and writing an encoding scan plain slices.
    let cells = &mut cells[..cell_columns(schema) * n];
    let (key_cells, stat_cells) = cells.split_at_mut(schema.key_parts * n);
    transpose_keys(schema, batch, key_cells);
    transpose_stats(schema, batch, stat_cells);
    let mut w = Writer {
        b: &mut out[HEADER_BYTES..],
        at: 0,
    };
    put_header(&mut w, schema, label, passed_rows, n);
    put_key_columns(&mut w, schema, batch, key_cells);
    put_stat_columns(&mut w, schema, n, stat_cells);
    put_trailer(&mut w, schema, batch);
    let len = w.at;
    // No column is larger than `frame_cost` assumes. An empty frame's constant NULL flags may
    // take a byte more than its estimate, but never more than a row's.
    debug_assert!({
        let rows = batch.rows.chunks_exact(schema.row_words());
        let sketches: usize = rows
            .map(|row| row_sketch_bytes(schema, row, batch.sketches))
            .sum();
        len <= frame_bytes(schema, n.max(1), string_bytes(schema, batch) + sketches)
    });
    write_header(out, FrameKind::Partial, len);
    HEADER_BYTES + len
}

/// The bytes of `batch`'s string values.
fn string_bytes(schema: &Schema, batch: Batch) -> usize {
    let key_bytes: usize = (0..batch.len()).map(|i| batch.key(i).len()).sum();
    key_bytes - batch.len() * schema.key_fixed()
}

/// Each key part's cells: numeric parts' words, and placeholder zeros for string parts.
fn transpose_keys(schema: &Schema, batch: Batch, cells: &mut [i64]) {
    let (n, layout) = (batch.len(), schema.group_layout());
    for part in schema.string_indices() {
        cells[part * n..][..n].fill(0);
    }
    for (q, part) in schema.numeric_indices().enumerate() {
        for (i, cell) in cells[part * n..][..n].iter_mut().enumerate() {
            *cell = layout.numeric(batch.key(i), q) as i64;
        }
    }
}

/// Each used stat field's cells, in directory order.
fn transpose_stats(schema: &Schema, batch: Batch, cells: &mut [i64]) {
    let (n, rw) = (batch.len(), schema.row_words());
    for i in 0..n {
        let row = &batch.rows[i * rw..][..rw];
        let mut column = 0;
        for (g, span) in agg::spans(&schema.aggs) {
            let state = agg::read(g, &row[span]);
            for field in used_fields(g) {
                cells[column * n + i] = stat_cell(state, g, field);
                column += 1;
            }
        }
    }
}

/// The header, up to the column directory, for `rows` groups.
fn put_header(w: &mut Writer, schema: &Schema, label: Label, passed_rows: u64, rows: usize) {
    w.put(MAGIC);
    w.put(&[
        VERSION,
        u8::from(schema.grouped()) | u8::from(label.ranked) << 1,
    ]);
    w.put(&label.limit.to_le_bytes());
    w.put(&label.offset.to_le_bytes());
    w.put(&[schema.key_parts as u8]);
    w.put(&schema.float_keys.to_le_bytes());
    w.put(&schema.string_keys.to_le_bytes());
    w.put(&(schema.specs.len() as u32).to_le_bytes());
    for spec in &schema.specs {
        w.put(&[spec.kind]);
        w.put(&spec.column.to_le_bytes());
    }
    w.put(&passed_rows.to_le_bytes());
    w.put(&(rows as u32).to_le_bytes());
    w.put(&(schema.columns() as u32).to_le_bytes());
}

/// A key column per part: its cells, then its NULL flags from the keys' masks.
fn put_key_columns(w: &mut Writer, schema: &Schema, batch: Batch, cells: &[i64]) {
    let n = batch.len();
    for part in 0..schema.key_parts {
        w.put(&(KEY_COLUMN + part as u32).to_le_bytes());
        put_values(w, schema.is_float(part), None, &cells[part * n..][..n]);
        match (0..n).filter(|&i| present_in(batch.key(i), part)).count() {
            all if all == n => w.put(&[NULLS_CONSTANT, 1]),
            0 => w.put(&[NULLS_CONSTANT, 0]),
            _ => {
                w.put(&[NULLS_RAW]);
                for i in 0..n {
                    w.put(&[u8::from(present_in(batch.key(i), part))]);
                }
            }
        }
    }
}

/// Every aggregate's 11 stat columns: used fields from their `cells` of `n` rows, each copying
/// an earlier column with the same values where it can; unused fields as one zero constant and
/// copies of it.
fn put_stat_columns(w: &mut Writer, schema: &Schema, n: usize, cells: &[i64]) {
    let used = |j: usize| &cells[j * n..][..n];
    let directory =
        |index: usize, field: usize| (schema.key_parts + index * STAT_FIELDS + field) as u32;
    let (mut column, mut zeros) = (0, None);
    for (index, &g) in schema.aggs.iter().enumerate() {
        for field in 0..STAT_FIELDS {
            w.put(&stat_id(index, field).to_le_bytes());
            if used_fields(g).any(|f| f == field) {
                let values = used(column);
                // The first earlier stat column with the same values, or the zero column:
                // aggregates over the same rows share counts and flags, a one-row group's sum,
                // minimum and maximum of one column agree, and small values' high words are 0.
                let copy = used_columns(schema)
                    .take(column)
                    .enumerate()
                    .find(|&(j, _)| used(j) == values)
                    .map(|(_, (j_index, j_field))| directory(j_index, j_field))
                    .or_else(|| zeros.filter(|_| values.iter().all(|&v| v == 0)));
                put_values(w, FLOAT_FIELDS.contains(&field), copy, values);
                // An all-zero column, however written, is the one later zero columns copy.
                if zeros.is_none() && values.iter().all(|&v| v == 0) {
                    zeros = Some(directory(index, field));
                }
                column += 1;
            } else if let Some(zeros) = zeros {
                w.put(&[SAME_AS]);
                w.put(&u32::to_le_bytes(zeros));
            } else {
                w.put(&[CONSTANT]);
                w.put(&0i64.to_le_bytes());
                zeros = Some(directory(index, field));
            }
            w.put(&[NULLS_CONSTANT, 1]);
        }
    }
}

/// The trailer: an entry per sketch, its aggregate index, offsets and sketches; then an entry
/// per string part, its index, offsets, values and NULL flags.
fn put_trailer(w: &mut Writer, schema: &Schema, batch: Batch) {
    let (n, layout, rw) = (batch.len(), schema.group_layout(), schema.row_words());
    w.put(&(schema.sketches() as u32).to_le_bytes());
    for (index, words) in schema.sketch_spans() {
        let sketch =
            |i: usize| agg::sketch_in(&batch.rows[i * rw..][words.clone()], batch.sketches);
        w.put(&(index as u32).to_le_bytes());
        let mut end = 0u32;
        w.put(&end.to_le_bytes());
        for i in 0..n {
            // A frame's sketches are within its payload, so their total fits a `u32`.
            end += sketch(i).len() as u32;
            w.put(&end.to_le_bytes());
        }
        w.put(&end.to_le_bytes());
        for i in 0..n {
            w.put(sketch(i));
        }
    }
    w.put(&(schema.string_parts() as u32).to_le_bytes());
    for (j, part) in schema.string_indices().enumerate() {
        let value = |i: usize| layout.string(batch.key(i), j);
        w.put(&[part as u8]);
        let mut end = 0u32;
        w.put(&end.to_le_bytes());
        for i in 0..n {
            // A frame's values are within its payload, so their total fits a `u32`.
            end += value(i).len() as u32;
            w.put(&end.to_le_bytes());
        }
        w.put(&end.to_le_bytes());
        for i in 0..n {
            w.put(value(i));
        }
        w.put(&(n as u32).to_le_bytes());
        for i in 0..n {
            w.put(&[u8::from(present_in(batch.key(i), part))]);
        }
    }
}

/// Whether `key`'s part `part` is present (not NULL).
fn present_in(key: &[u8], part: usize) -> bool {
    (key::mask(key) >> part) & 1 == 0
}

/// Columns of cells [`encode`] needs per row: each key part and each used stat field.
pub fn cell_columns(schema: &Schema) -> usize {
    schema.key_parts + used_columns(schema).count()
}

/// The stat fields an aggregate's state fills, in directory order; the rest are zero.
fn used_fields(g: Agg) -> impl Iterator<Item = usize> {
    [COUNT, FLAGS]
        .into_iter()
        .chain(value_fields(g).iter().copied())
}

/// Every used stat column, as (aggregate index, field), in directory order.
fn used_columns(schema: &Schema) -> impl Iterator<Item = (usize, usize)> + '_ {
    let aggs = schema.aggs.iter().enumerate();
    aggs.flat_map(|(index, &g)| used_fields(g).map(move |field| (index, field)))
}

fn read_column(r: &mut Reader, index: usize, rows: usize) -> Result<Column, DecodeError> {
    let id = r.u32()?;
    let values = match r.u8()? {
        CONSTANT => Source::Encoded(Encoding::Constant(r.u64()? as i64), 0),
        tag @ (VARINT | WHOLE_F64) => {
            let len = r.u32()? as usize;
            let start = r.at;
            let body = r.bytes(len)?;
            let mut at = 0;
            let mut count = 0;
            while at < body.len() {
                varint(body, &mut at).ok_or(DecodeError::Encoding(tag))?;
                count += 1;
            }
            if count != rows {
                return Err(DecodeError::Rows);
            }
            let encoding = if tag == VARINT {
                Encoding::Varint
            } else {
                Encoding::WholeF64
            };
            Source::Encoded(encoding, start)
        }
        FIXED => {
            let start = r.at;
            r.bytes(rows.checked_mul(8).ok_or(DecodeError::Rows)?)?;
            Source::Encoded(Encoding::Fixed, start)
        }
        SAME_AS => match r.u32()? as usize {
            earlier if earlier < index => Source::SameAs(earlier),
            _ => return Err(DecodeError::Encoding(SAME_AS)),
        },
        tag => return Err(DecodeError::Encoding(tag)),
    };
    let nulls = match r.u8()? {
        NULLS_CONSTANT => Nulls::Constant(r.u8()?),
        NULLS_RAW => {
            let start = r.at;
            r.bytes(rows)?;
            Nulls::Raw(start)
        }
        tag => return Err(DecodeError::Encoding(tag)),
    };
    Ok(Column { id, values, nulls })
}

/// The state a stat holds for `g`. An empty stat may carry either type's flags.
fn stat_state(g: Agg, count: u64, int: bool, lo: i64, hi: i64) -> Result<State, DecodeError> {
    use Agg::*;
    match g {
        Count | Sketch => Ok(State::Count(count)),
        SumInt | MinInt | MaxInt if int || count == 0 => Ok(State::Int {
            count,
            value: (i128::from(hi) << 64) | i128::from(lo as u64),
        }),
        SumFloat | MinFloat | MaxFloat if !int || count == 0 => Ok(State::Float {
            count,
            value: f64::from_bits(lo as u64),
        }),
        _ => Err(DecodeError::Type),
    }
}

/// Stat `field` of `state` as the wire carries it. An empty stat's value fields are zero, so
/// stale words in a row never reach the wire.
fn stat_cell(state: State, g: Agg, field: usize) -> i64 {
    let (count, flags, value) = match state {
        State::Count(count) => (count, INT_FLAGS, [0, 0]),
        State::Int { count, value } => (count, INT_FLAGS, [value as i64, (value >> 64) as i64]),
        State::Float { count, value } => (count, 0, [value.to_bits() as i64, 0]),
    };
    match field {
        COUNT => count as i64,
        _ if count == 0 => 0,
        FLAGS => flags,
        _ => value_fields(g)
            .iter()
            .position(|&f| f == field)
            .map_or(0, |i| value[i]),
    }
}

/// The stat fields holding an aggregate's value: an i128's low and high words, or f64 bits.
fn value_fields(g: Agg) -> &'static [usize] {
    match g {
        Agg::Count | Agg::Sketch => &[],
        Agg::SumInt => &[2, 3],
        Agg::MinInt => &[4, 5],
        Agg::MaxInt => &[6, 7],
        Agg::SumFloat => &[8],
        Agg::MinFloat => &[9],
        Agg::MaxFloat => &[10],
    }
}

fn stat_id(index: usize, field: usize) -> u32 {
    STAT_COLUMN + (index * STAT_FIELDS + field) as u32
}

/// A slot for column `id` at row 0, following copies to the encoding that holds its values.
fn slot(columns: &[Column], id: u32) -> Result<Slot, DecodeError> {
    let column = columns
        .iter()
        .find(|c| c.id == id)
        .ok_or(DecodeError::Schema)?;
    let mut source = column.values;
    loop {
        match source {
            Source::SameAs(index) => source = columns[index].values,
            Source::Encoded(encoding, at) => {
                return Ok(Slot {
                    encoding,
                    at,
                    nulls: column.nulls,
                })
            }
        }
    }
}

/// The slot's next value. [`open`] checked that every column holds a value for each row.
fn cell(payload: &[u8], slot: &mut Slot) -> Result<i64, DecodeError> {
    let unzigzag = |v: u64| (v >> 1) as i64 ^ -((v & 1) as i64);
    let mut varint = || {
        varint(payload, &mut slot.at)
            .map(unzigzag)
            .ok_or(DecodeError::Truncated)
    };
    Ok(match slot.encoding {
        Encoding::Constant(v) => v,
        Encoding::Varint => varint()?,
        Encoding::WholeF64 => (varint()? as f64).to_bits() as i64,
        Encoding::Fixed => {
            let at = slot.at;
            let bytes = payload.get(at..at + 8).ok_or(DecodeError::Truncated)?;
            slot.at += 8;
            le_u64(bytes, 0) as i64
        }
    })
}

fn present(payload: &[u8], nulls: Nulls, row: usize) -> bool {
    match nulls {
        Nulls::Constant(byte) => byte != 0,
        Nulls::Raw(start) => payload[start + row] != 0,
    }
}

fn varint(b: &[u8], at: &mut usize) -> Option<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *b.get(*at)?;
        *at += 1;
        // The tenth byte holds only bit 63; anything more would be silently dropped.
        if shift == 63 && byte > 1 {
            return None;
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

struct Reader<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn bytes(&mut self, len: usize) -> Result<&'a [u8], DecodeError> {
        let end = self.at.checked_add(len).ok_or(DecodeError::Truncated)?;
        let out = self.b.get(self.at..end).ok_or(DecodeError::Truncated)?;
        self.at = end;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.bytes(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, DecodeError> {
        Ok(le_u32(self.bytes(4)?, 0))
    }

    fn u64(&mut self) -> Result<u64, DecodeError> {
        Ok(le_u64(self.bytes(8)?, 0))
    }
}

/// How a column's values are written.
#[derive(Clone, Copy)]
enum Choice {
    Constant(i64),
    /// The same values as the column at this directory index.
    SameAs(u32),
    /// Zigzag varints of the values, this many bytes of them.
    Varint(usize),
    /// Zigzag varints of the whole numbers the `f64` values hold, this many bytes of them.
    WholeF64(usize),
    Fixed,
}

impl Choice {
    /// Bytes after the column id, before its nulls.
    fn size(self, n: usize) -> usize {
        match self {
            Choice::Constant(_) => 9,
            Choice::SameAs(_) => 5,
            Choice::Varint(len) | Choice::WholeF64(len) => 5 + len,
            Choice::Fixed => 1 + 8 * n,
        }
    }
}

/// Write a column's `values` in their smallest encoding: one constant, a copy
/// of the earlier column `copy` (whose values must be equal), zigzag varints, whole-number
/// floats as varints (`float` columns), or fixed words. Nothing larger than fixed words is
/// chosen, and a column of one-byte varints is always smaller, so [`frame_cost`] bounds every
/// frame.
fn put_values(w: &mut Writer, float: bool, copy: Option<u32>, values: &[i64]) {
    put_choice(w, choose(float, copy, values), values);
}

/// The smallest encoding of `values`, among those [`put_values`] lists.
fn choose(float: bool, copy: Option<u32>, values: &[i64]) -> Choice {
    let first = values.first().copied().unwrap_or(0);
    let (mut constant, mut whole) = (true, float);
    let (mut varints, mut wholes) = (0, 0);
    for &v in values {
        constant &= v == first;
        varints += varint_len(zigzag(v));
        if whole {
            match whole_number(v) {
                Some(x) => wholes += varint_len(zigzag(x)),
                None => whole = false,
            }
        }
    }
    let choices = [
        constant.then_some(Choice::Constant(first)),
        copy.map(Choice::SameAs),
        Some(Choice::Varint(varints)),
        whole.then_some(Choice::WholeF64(wholes)),
        Some(Choice::Fixed),
    ];
    choices
        .into_iter()
        .flatten()
        .min_by_key(|c| c.size(values.len()))
        .unwrap_or(Choice::Fixed)
}

/// Write `values` in the encoding `choice`.
fn put_choice(w: &mut Writer, choice: Choice, values: &[i64]) {
    match choice {
        Choice::Constant(v) => {
            w.put(&[CONSTANT]);
            w.put(&v.to_le_bytes());
        }
        Choice::SameAs(column) => {
            w.put(&[SAME_AS]);
            w.put(&column.to_le_bytes());
        }
        Choice::Varint(len) => {
            w.put(&[VARINT]);
            w.put(&(len as u32).to_le_bytes());
            for &v in values {
                w.varint(zigzag(v));
            }
        }
        Choice::WholeF64(len) => {
            w.put(&[WHOLE_F64]);
            w.put(&(len as u32).to_le_bytes());
            for &v in values {
                // Every value was checked to be a whole number, which the cast keeps exactly.
                w.varint(zigzag(f64::from_bits(v as u64) as i64));
            }
        }
        Choice::Fixed => {
            w.put(&[FIXED]);
            for &v in values {
                w.put(&v.to_le_bytes());
            }
        }
    }
}

fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

fn varint_len(v: u64) -> usize {
    (64 - v.leading_zeros() as usize).div_ceil(7).max(1)
}

/// The integer whose `f64` has exactly these bits, if there is one.
fn whole_number(bits: i64) -> Option<i64> {
    let f = f64::from_bits(bits as u64);
    let x = f as i64;
    ((x as f64).to_bits() == f.to_bits()).then_some(x)
}

struct Writer<'a> {
    b: &'a mut [u8],
    at: usize,
}

impl Writer<'_> {
    fn put(&mut self, bytes: &[u8]) {
        self.b[self.at..self.at + bytes.len()].copy_from_slice(bytes);
        self.at += bytes.len();
    }

    fn varint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.put(&[v as u8 | 0x80]);
            v >>= 7;
        }
        self.put(&[v as u8]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream::MAX_FRAME;
    use crate::testutil::{Groups, Rng};
    use wcol_engine::ops::query::hll::Hll;
    use wcol_engine::ops::query::{
        PartialAggSpec, PartialGroup, PartialKeyPart, PartialSnapshot, PartialStat,
    };
    use wcol_engine::stream::partial_wcs::partial_state_to_wcs_payload;
    use wcol_engine::stream::partials::{
        partial_snapshot_from_wire, partial_snapshot_to_wcol, partial_state_payloads,
        PartialStateWcol,
    };
    use PartialKeyPart::{Bytes, Float, Int, Null};

    /// Enough key bytes for any frame's slice of rows in these tests.
    const KEY_BYTES: usize = 1 << 17;

    fn spec(kind: u8, agg: Agg) -> AggSpec {
        AggSpec {
            kind,
            column: 1,
            agg,
        }
    }

    /// GROUP BY (int, float): COUNT(*), SUM(int), MIN(float).
    fn schema() -> Schema {
        let specs = vec![
            spec(0, Agg::Count),
            spec(2, Agg::SumInt),
            spec(4, Agg::MinFloat),
        ];
        Schema::new(2, 0b10, 0, specs).unwrap()
    }

    /// GROUP BY (string, int, string): COUNT(*), SUM(int).
    fn string_schema() -> Schema {
        Schema::new(3, 0, 0b101, vec![spec(0, Agg::Count), spec(2, Agg::SumInt)]).unwrap()
    }

    /// The canonical key of engine key parts.
    fn canonical(s: &Schema, parts: &[PartialKeyPart]) -> Vec<u8> {
        if !s.grouped() {
            return Vec::new();
        }
        let nulls = parts.iter().enumerate().filter(|(_, p)| **p == Null);
        let mask = nulls.fold(0u32, |mask, (p, _)| mask | 1 << p);
        let mut key = mask.to_be_bytes().to_vec();
        for p in s.numeric_indices() {
            let word = match parts[p] {
                Null => 0,
                Int(v) => v as i64 as u64,
                Float(bits) => agg::canonical(f64::from_bits(bits)).to_bits(),
                Bytes(_) => panic!("a string in numeric part {p}"),
            };
            key.extend(word.to_be_bytes());
        }
        for p in s.string_indices() {
            let value: &[u8] = match &parts[p] {
                Null => &[],
                Bytes(b) => b,
                _ => panic!("a number in string part {p}"),
            };
            key.extend((value.len() as u32).to_be_bytes());
            key.extend_from_slice(value);
        }
        key
    }

    /// The engine key parts a canonical key holds.
    fn parts(s: &Schema, key: &[u8]) -> Vec<PartialKeyPart> {
        let (layout, mask) = (s.key_layout().expect("a group schema"), key::mask(key));
        let mut out = vec![Null; s.key_parts];
        for (q, p) in s.numeric_indices().enumerate() {
            let word = layout.numeric(key, q);
            if (mask >> p) & 1 == 0 {
                out[p] = if s.is_float(p) {
                    Float(word)
                } else {
                    Int((word as i64).into())
                };
            }
        }
        for (j, p) in s.string_indices().enumerate() {
            if (mask >> p) & 1 == 0 {
                out[p] = Bytes(layout.string(key, j).to_vec());
            }
        }
        out
    }

    /// Rows `(int key or NULL, float key or NULL, count, value)` for [`schema`].
    fn batch(s: &Schema, rows: &[(Option<i64>, Option<f64>, u64, i64)]) -> Groups {
        let mut groups = Groups::new(s.row_words());
        for &(a, b, count, v) in rows {
            let key = canonical(
                s,
                &[
                    a.map_or(Null, |a| Int(a.into())),
                    b.map_or(Null, |f| Float(f.to_bits())),
                ],
            );
            let mut row = vec![0; s.row_words()];
            agg::write_at(s.aggs(), &mut row, 0, State::Count(count)).unwrap();
            let value = i128::from(v) << 70;
            agg::write_at(s.aggs(), &mut row, 1, State::Int { count, value }).unwrap();
            let value = v as f64;
            agg::write_at(s.aggs(), &mut row, 2, State::Float { count, value }).unwrap();
            groups.push(&key, &row);
        }
        groups
    }

    /// A row of `count` rows summing `sum`, for a COUNT(*), SUM(int) schema.
    fn count_sum_row(s: &Schema, count: u64, sum: i128) -> Vec<u64> {
        let mut row = vec![0; s.row_words()];
        agg::write_at(s.aggs(), &mut row, 0, State::Count(count)).unwrap();
        agg::write_at(s.aggs(), &mut row, 1, State::Int { count, value: sum }).unwrap();
        row
    }

    /// Open `frame` and decode it `slice` rows at a time, through workspace of that many rows.
    fn decode_in(s: &Schema, frame: &[u8], slice: usize) -> Result<(Header, Groups), DecodeError> {
        let payload = &frame[HEADER_BYTES..];
        let mut cursor = Cursor::new(s).unwrap();
        let header = open(payload, s, &mut cursor)?;
        let rw = s.row_words();
        let mut offsets = vec![u32::MAX; slice + 1];
        let (mut keys, mut rows) = (vec![0xee; KEY_BYTES], vec![u64::MAX; slice * rw]);
        let mut all = Groups::new(s.row_words());
        let mut first = 0;
        while first < header.rows {
            let n = slice.min(header.rows - first);
            let rows_now = first..first + n;
            decode_rows(
                payload,
                s,
                &mut cursor,
                rows_now,
                &mut offsets,
                &mut keys,
                &mut rows,
            )?;
            for i in 0..n {
                let key = &keys[offsets[i] as usize..offsets[i + 1] as usize];
                all.push_sketched(s.aggs(), key, &rows[i * rw..][..rw], payload);
            }
            first += n;
        }
        Ok((header, all))
    }

    fn decode_all(s: &Schema, frame: &[u8]) -> Result<(Header, Groups), DecodeError> {
        decode_in(s, frame, 64)
    }

    /// `groups` as frames: as many groups to a frame as fit.
    fn encoded_frames(s: &Schema, groups: &Groups) -> Vec<Vec<u8>> {
        let mut cells = vec![0; cell_columns(s) * max_frame_rows(s)];
        let mut frames = Vec::new();
        let mut first = 0;
        loop {
            let rest = groups.batch(first..groups.len());
            let n = frame_rows(s, rest);
            let batch = groups.batch(first..first + n);
            let mut out = vec![0; MAX_FRAME];
            let len = encode(&mut out, &mut cells, s, Label::NONE, 7, batch);
            out.truncate(len);
            frames.push(out);
            first += n;
            if first == groups.len() {
                return frames;
            }
            assert!(n > 0, "no progress");
        }
    }

    fn encoded(s: &Schema, groups: &Groups) -> Vec<u8> {
        let mut frames = encoded_frames(s, groups);
        assert_eq!(frames.len(), 1);
        frames.remove(0)
    }

    fn framed(payload: &[u8]) -> Vec<u8> {
        let mut frame = vec![0; HEADER_BYTES + payload.len()];
        frame[HEADER_BYTES..].copy_from_slice(payload);
        write_header(&mut frame, FrameKind::Partial, payload.len());
        frame
    }

    /// The engine's frames, of at most `max_payload` bytes, for groups of COUNT(*) and SUM(int)
    /// states `(key, count, sum)`.
    fn engine_frames(
        s: &Schema,
        groups: &[(Vec<PartialKeyPart>, u64, i64)],
        max_payload: usize,
    ) -> Vec<Vec<u8>> {
        engine_frames_labelled(s, groups, max_payload, Label::NONE)
    }

    /// [`engine_frames`], carrying `label` as a producer would.
    fn engine_frames_labelled(
        s: &Schema,
        groups: &[(Vec<PartialKeyPart>, u64, i64)],
        max_payload: usize,
        label: Label,
    ) -> Vec<Vec<u8>> {
        let stat = |count: u64, sum: i64| PartialStat {
            count,
            flags: if count == 0 { 0 } else { INT_FLAGS as u8 },
            sum_i: sum.into(),
            sum_f: 0.0,
            min_i: 0,
            max_i: 0,
            min_f: 0.0,
            max_f: 0.0,
            sketch: None,
        };
        let snapshot = PartialSnapshot {
            grouped: s.grouped(),
            order_groups_by_count: label.ranked,
            limit: label.limit,
            offset: label.offset,
            passed_rows: 7,
            aggs: s
                .specs
                .iter()
                .map(|a| PartialAggSpec {
                    kind: a.kind,
                    column: a.column,
                })
                .collect(),
            groups: groups
                .iter()
                .map(|(key, count, sum)| PartialGroup {
                    key: key.clone(),
                    stats: vec![stat(*count, 0), stat(*count, *sum)],
                })
                .collect(),
            key_len: s.key_parts as u8,
            key_float_mask: s.float_keys,
            key_string_mask: s.string_keys,
        };
        let state = partial_snapshot_to_wcol(&snapshot).unwrap();
        let payloads = partial_state_payloads(&state, max_payload).unwrap();
        payloads.iter().map(|p| framed(p)).collect()
    }

    /// Each group's key parts, count and sum.
    fn summary(s: &Schema, groups: &Groups) -> Vec<(Vec<PartialKeyPart>, u64, i128)> {
        (0..groups.len())
            .map(|i| {
                let key = &groups.keys[groups.offsets[i] as usize..groups.offsets[i + 1] as usize];
                let row = &groups.rows[i * s.row_words()..][..s.row_words()];
                let State::Count(count) = agg::read_at(s.aggs(), row, 0) else {
                    panic!("not a count")
                };
                let State::Int { value, .. } = agg::read_at(s.aggs(), row, 1) else {
                    panic!("not an integer sum")
                };
                (parts(s, key), count, value)
            })
            .collect()
    }

    /// String keys with NULLs and empty values, shared prefixes, long values and every
    /// integer extreme.
    fn string_groups() -> Vec<(Vec<PartialKeyPart>, u64, i64)> {
        let b = |s: &[u8]| Bytes(s.to_vec());
        let mut groups = vec![
            (vec![b(b""), Int(1), b(b"a")], 1, 10),
            (vec![Null, Int(1), b(b"a")], 2, 20),
            (vec![b(b"ab"), Null, b(b"")], 3, -30),
            (vec![b(b"abc"), Int(i64::MIN.into()), Null], 4, 40),
            (
                vec![b(&[b'x'; 1000]), Int(i64::MAX.into()), b(b"zz")],
                5,
                50,
            ),
            (vec![Null, Null, Null], 0, 0),
        ];
        for i in 0..300u64 {
            let first = format!("k{}", i % 37).repeat(1 + (i % 7) as usize);
            let last = format!("prefix/{}", i / 3);
            groups.push((
                vec![b(first.as_bytes()), Int(i.into()), b(last.as_bytes())],
                1 + i % 4,
                i as i64,
            ));
        }
        groups
    }

    fn expected(
        groups: &[(Vec<PartialKeyPart>, u64, i64)],
    ) -> Vec<(Vec<PartialKeyPart>, u64, i128)> {
        groups
            .iter()
            .map(|(key, count, sum)| (key.clone(), *count, i128::from(*sum)))
            .collect()
    }

    #[test]
    fn engine_string_keys_decode_to_their_canonical_keys() {
        let s = string_schema();
        let groups = string_groups();
        // Whole, and split into frames whose string offsets the engine rebases.
        for max_payload in [usize::MAX, 2000] {
            let frames = engine_frames(&s, &groups, max_payload);
            assert_eq!(frames.len() > 1, max_payload == 2000);
            let mut decoded = Vec::new();
            for frame in &frames {
                let (_, g) = decode_in(&s, frame, 7).unwrap();
                decoded.extend(summary(&s, &g));
            }
            assert_eq!(decoded, expected(&groups), "max payload {max_payload}");
        }
    }

    #[test]
    fn engine_pairs_decode_to_their_groups_key_then_their_values() {
        let distinct = AggSpec {
            kind: COUNT_DISTINCT,
            column: 4,
            agg: Agg::Count,
        };
        // GROUP BY (string, int, string), COUNT(DISTINCT) of a string, SUM(int).
        let s = Schema::new(4, 0, 0b1101, vec![distinct, spec(2, Agg::SumInt)]).unwrap();
        let value = Schema::new(1, 0, 0b1, vec![spec(0, Agg::Count)]).unwrap();
        let values = [
            Null,
            Bytes(Vec::new()),
            Bytes(b"v".to_vec()),
            Bytes(vec![b'w'; 300]),
        ];
        let pairs: Vec<_> = string_groups()
            .into_iter()
            .take(60)
            .flat_map(|(group, count, sum)| {
                values.iter().map(move |v| {
                    let key = group.iter().chain([v]).cloned().collect::<Vec<_>>();
                    (key, count, sum)
                })
            })
            .collect();
        let pair_key = |parts: &[PartialKeyPart]| {
            let (group, v) = parts.split_at(3);
            [canonical(s.output(), group), canonical(&value, v)]
        };
        // Whole, and split into frames whose string offsets the engine rebases.
        for max_payload in [usize::MAX, 2000] {
            let mut keys = Vec::new();
            for frame in engine_frames(&s, &pairs, max_payload) {
                let (_, g) = decode_in(&s, &frame, 7).unwrap();
                keys.extend((0..g.len()).map(|i| g.key(i).to_vec()));
            }
            assert_eq!(keys.len(), pairs.len());
            for (key, (parts, ..)) in keys.iter().zip(&pairs) {
                let [group, value] = pair_key(parts);
                assert_eq!(*key, [&group[..], &value].concat());
                assert_eq!(s.pair_value_at(key), Some(group.len()));
            }
            // Sorted, each group's pairs are adjacent.
            keys.sort();
            let groups = keys.iter().map(|key| &key[..s.pair_value_at(key).unwrap()]);
            let mut runs: Vec<&[u8]> = Vec::new();
            for group in groups {
                if runs.last() != Some(&group) {
                    assert!(!runs.contains(&group), "a group's pairs apart");
                    runs.push(group);
                }
            }
            assert_eq!(runs.len(), 60);
        }
    }

    #[test]
    fn string_frames_decode_in_the_engine_and_in_v2() {
        let s = string_schema();
        let mut groups = Groups::new(s.row_words());
        for (key, count, sum) in string_groups() {
            groups.push(&canonical(&s, &key), &count_sum_row(&s, count, sum.into()));
        }
        let (mut by_engine, mut by_v2) = (Vec::new(), Groups::new(s.row_words()));
        for frame in encoded_frames(&s, &groups) {
            assert!(frame.len() <= MAX_FRAME);
            let snapshot = partial_snapshot_from_wire(&frame[HEADER_BYTES..]).unwrap();
            for g in snapshot.groups {
                let sum = if g.stats[1].count == 0 {
                    0
                } else {
                    g.stats[1].sum_i
                };
                by_engine.push((g.key, g.stats[0].count, sum));
            }
            let (_, decoded) = decode_all(&s, &frame).unwrap();
            for i in 0..decoded.len() {
                let key =
                    &decoded.keys[decoded.offsets[i] as usize..decoded.offsets[i + 1] as usize];
                by_v2.push(key, &decoded.rows[i * s.row_words()..][..s.row_words()]);
            }
        }
        assert_eq!(by_engine, expected(&string_groups()));
        assert_eq!(by_v2, groups);
    }

    #[test]
    fn an_empty_partial_may_leave_out_its_string_entries() {
        let s = string_schema();
        let frames = engine_frames(&s, &[], usize::MAX);
        let (header, groups) = decode_all(&s, &frames[0]).unwrap();
        assert_eq!((header.rows, groups.len()), (0, 0));
        // v2 writes the entries, empty, and both decode them.
        let empty = encoded(&s, &Groups::new(s.row_words()));
        assert_eq!(decode_all(&s, &empty).unwrap().0.rows, 0);
        assert!(partial_snapshot_from_wire(&empty[HEADER_BYTES..])
            .unwrap()
            .groups
            .is_empty());
    }

    #[test]
    fn keys_are_bounded_and_the_longest_fits_a_frame_alone() {
        let s = string_schema();
        let values = s.max_key_bytes() - s.key_fixed();
        let key = |len: usize| {
            vec![
                Bytes(vec![b'x'; len - 1]),
                Int(i64::MIN.into()),
                Bytes(b"y".to_vec()),
            ]
        };

        let too_long = engine_frames(&s, &[(key(values + 1), 1, 1)], usize::MAX);
        assert_eq!(
            decode_all(&s, &too_long[0]).err(),
            Some(DecodeError::KeyTooLong)
        );

        let longest = engine_frames(&s, &[(key(values), 1, 1)], usize::MAX);
        let (_, decoded) = decode_all(&s, &longest[0]).unwrap();
        assert_eq!(decoded.keys.len(), s.max_key_bytes());
        // The worst stats it could gather: every count and sum as large as they get.
        let mut worst = Groups::new(s.row_words());
        worst.push(
            &decoded.keys,
            &count_sum_row(&s, agg::MAX_COUNT, i128::MAX - 1),
        );
        let frame = encoded(&s, &worst);
        assert!(frame.len() <= MAX_FRAME);
        assert_eq!(decode_all(&s, &frame).unwrap().1, worst);
        let snapshot = partial_snapshot_from_wire(&frame[HEADER_BYTES..]).unwrap();
        assert_eq!(snapshot.groups[0].key, parts(&s, &worst.keys));
    }

    #[test]
    fn a_slice_whose_keys_do_not_fit_fails_having_decoded_nothing() {
        let s = string_schema();
        let mut groups = Groups::new(s.row_words());
        for (key, count, sum) in string_groups()
            .into_iter()
            .filter(|g| g.0[0] != Bytes(vec![b'x'; 1000]))
        {
            groups.push(&canonical(&s, &key), &count_sum_row(&s, count, sum.into()));
        }
        let frame = encoded(&s, &groups);
        let longest = (0..groups.len())
            .map(|i| (groups.offsets[i + 1] - groups.offsets[i]) as usize)
            .max()
            .unwrap();

        // A slice whose keys do not fit fails having moved nothing: decoding resumes from the
        // same cursor and still matches.
        let payload = &frame[HEADER_BYTES..];
        let mut cursor = Cursor::new(&s).unwrap();
        let rows = open(payload, &s, &mut cursor).unwrap().rows;
        let rw = s.row_words();
        let (mut offsets, mut out) = (vec![0; rows + 1], vec![0; rows * rw]);
        let mut small = vec![0; longest];
        let failed = decode_rows(
            payload,
            &s,
            &mut cursor,
            0..rows,
            &mut offsets,
            &mut small,
            &mut out,
        );
        assert_eq!(failed, Err(DecodeError::Workspace));
        let mut keys = vec![0; KEY_BYTES];
        decode_rows(
            payload,
            &s,
            &mut cursor,
            0..rows,
            &mut offsets,
            &mut keys,
            &mut out,
        )
        .unwrap();
        assert_eq!(
            (&keys[..groups.keys.len()], &out),
            (&groups.keys[..], &groups.rows)
        );
    }

    #[test]
    fn malformed_string_entries_are_rejected() {
        let s = Schema::new(1, 0, 1, vec![spec(0, Agg::Count)]).unwrap();
        let frame = |values: &[Option<&[u8]>]| {
            let mut groups = Groups::new(s.row_words());
            for v in values {
                let key = canonical(&s, &[v.map_or(Null, |v| Bytes(v.to_vec()))]);
                let mut row = vec![0; s.row_words()];
                agg::write_at(s.aggs(), &mut row, 0, State::Count(1)).unwrap();
                groups.push(&key, &row);
            }
            encoded(&s, &groups)
        };
        // The entry ends the frame: index, 3 offsets, length, bytes, length, 2 flags.
        let entry = |frame: &[u8], len: usize| frame.len() - (1 + 12 + 4 + len + 4 + 2);
        let set = |frame: &[u8], at: usize, bytes: &[u8]| {
            let mut f = frame.to_vec();
            f[at..at + bytes.len()].copy_from_slice(bytes);
            f
        };
        let err = |f: &[u8]| decode_all(&s, f).err();

        let null_then_ab = frame(&[None, Some(b"ab")]);
        let at = entry(&null_then_ab, 2);
        assert!(err(&null_then_ab).is_none());
        assert_eq!(
            err(&set(&null_then_ab, at + 1 + 12 + 4 + 2 + 4, &[1])),
            Some(DecodeError::StringKey),
            "flags disagree"
        );
        assert_eq!(
            err(&set(&null_then_ab, at + 5, &1u32.to_le_bytes())),
            Some(DecodeError::StringKey),
            "a NULL with a value"
        );

        let ab_then_c = frame(&[Some(b"ab"), Some(b"c")]);
        let at = entry(&ab_then_c, 3);
        assert!(err(&ab_then_c).is_none());
        assert_eq!(
            err(&set(&ab_then_c, at + 5, &4u32.to_le_bytes())),
            Some(DecodeError::StringKey),
            "offsets decrease"
        );
        assert_eq!(
            err(&set(&ab_then_c, at + 9, &2u32.to_le_bytes())),
            Some(DecodeError::StringKey),
            "offsets end short"
        );
        assert_eq!(
            err(&set(&ab_then_c, at + 1, &1u32.to_le_bytes())),
            Some(DecodeError::StringKey),
            "offsets start late"
        );
        assert_eq!(
            err(&set(&ab_then_c, at + 1 + 12 + 4 + 3 + 4, &[2])),
            Some(DecodeError::StringKey),
            "a flag of 2"
        );
        assert_eq!(
            err(&set(&ab_then_c, at, &[1])),
            Some(DecodeError::Schema),
            "the wrong part"
        );
        let no_entries = set(&ab_then_c, at - 4, &0u32.to_le_bytes());
        assert_eq!(
            err(&no_entries[..at]),
            Some(DecodeError::Schema),
            "rows without entries"
        );

        // The key column's placeholders: two rows of zero varints, after its id, tag and length.
        let key = HEADER_BYTES
            + ab_then_c[HEADER_BYTES..]
                .windows(4)
                .position(|w| w == KEY_COLUMN.to_le_bytes())
                .unwrap();
        assert_eq!(ab_then_c[key + 4..key + 11], [VARINT, 2, 0, 0, 0, 0, 0]);
        assert_eq!(
            err(&set(&ab_then_c, key + 10, &[2])),
            Some(DecodeError::StringKey),
            "a placeholder other than 0"
        );
    }

    #[test]
    fn float_keys_decode_canonical() {
        let s = Schema::new(1, 1, 0, vec![spec(0, Agg::Count), spec(2, Agg::SumInt)]).unwrap();
        let keys = |floats: [f64; 2]| {
            let groups: Vec<_> = floats
                .iter()
                .map(|f| (vec![Float(f.to_bits())], 1, 1))
                .collect();
            decode_all(&s, &engine_frames(&s, &groups, usize::MAX)[0])
                .unwrap()
                .1
                .keys
        };
        assert_eq!(keys([-0.0, -f64::NAN]), keys([0.0, f64::NAN]));
    }

    #[test]
    fn encoded_groups_decode_to_the_same_keys_and_rows() {
        let s = schema();
        let groups = batch(
            &s,
            &[
                (Some(1), Some(2.5), 3, -4),
                (None, Some(-1.0), 1, 9),
                (Some(-7), None, 0, 0),
                (None, None, 2, i64::MIN),
            ],
        );
        let frame = encoded(&s, &groups);
        let (header, decoded) = decode_all(&s, &frame).unwrap();
        assert_eq!(
            header,
            Header {
                rows: 4,
                passed_rows: 7
            }
        );
        assert_eq!(decoded, groups);
    }

    #[test]
    fn decoding_in_slices_matches_decoding_whole() {
        let s = schema();
        let input: Vec<_> = (0..23)
            .map(|i| {
                let a = (i % 4 != 0).then_some(i * 1000 - 7);
                let b = (i % 5 != 1).then_some(i as f64 * 0.5);
                // An empty stat goes on the wire as zeros, so give empty rows zero values.
                let (count, v) = (i as u64 % 3, i * 37 - 400);
                (a, b, count, if count == 0 { 0 } else { v })
            })
            .collect();
        let groups = batch(&s, &input);
        let frame = encoded(&s, &groups);
        for slice in [1, 2, 3, 7, 23, 64] {
            let (_, g) = decode_in(&s, &frame, slice).unwrap();
            assert_eq!(g, groups, "slice {slice}");
        }
    }

    #[test]
    fn a_frame_holds_the_most_groups_that_fit_the_worst_case() {
        // Huge, distinct values with rare NULLs and empties, different in every aggregate: keys,
        // counts and values stay fixed words, and flags one-byte varints.
        let s = Schema::new(2, 0b10, 0, vec![spec(0, Agg::Count), spec(2, Agg::SumInt)]).unwrap();
        let n = max_frame_rows(&s);
        let huge = |i: usize, salt: u64| (i as u64 + 1).wrapping_mul(salt) | 1 << 62;
        let mut groups = Groups::new(s.row_words());
        for i in 0..n + 1 {
            let (int, float) = (i % 16 != 0, i % 16 != 1);
            let key = [
                if int {
                    Int((huge(i, 3) as i64).into())
                } else {
                    Null
                },
                if float {
                    Float((i as f64 + 0.5).to_bits())
                } else {
                    Null
                },
            ];
            let count = |a: usize| match i % 16 == 2 + a {
                true => 0,
                false => agg::MAX_COUNT - (3 * i + a) as u64,
            };
            let mut row = vec![0; s.row_words()];
            agg::write_at(s.aggs(), &mut row, 0, State::Count(count(0))).unwrap();
            let value = i128::from(huge(i, 5)) << 64 | i128::from(huge(i, 7));
            let int = State::Int {
                count: count(1),
                value,
            };
            agg::write_at(s.aggs(), &mut row, 1, int).unwrap();
            groups.push(&canonical(&s, &key), &row);
        }
        let frames = encoded_frames(&s, &groups);
        assert_eq!(frames.len(), 2);
        assert_eq!(decode_all(&s, &frames[0]).unwrap().0.rows, n);
        let per_row = 9 * 2 + 8 * (1 + 3) + 2;
        assert!(frames[0].len() <= MAX_FRAME && frames[0].len() + per_row > MAX_FRAME);
        // Every column takes its worst case, so the estimate is exact.
        assert_eq!(frames[0].len() - HEADER_BYTES, frame_bytes(&s, n, 0));
    }

    #[test]
    fn a_frame_of_string_keys_fills_by_bytes() {
        // Huge numbers and 100-byte values, with a NULL of each and an empty count in every 16
        // rows, so that no column's values or NULL flags are constant.
        let s = Schema::new(2, 0, 0b10, vec![spec(0, Agg::Count)]).unwrap();
        let mut groups = Groups::new(s.row_words());
        for i in 0..2000u64 {
            let value = (i % 16 != 0).then(|| format!("{i:0>100}").into_bytes());
            let int = Int((((i + 1) * 3) as i64 | 1 << 62).into());
            let key = [
                if i % 16 == 1 { Null } else { int },
                value.map_or(Null, Bytes),
            ];
            let count = if i % 16 == 2 { 0 } else { agg::MAX_COUNT - i };
            let mut row = vec![0; s.row_words()];
            agg::write_at(s.aggs(), &mut row, 0, State::Count(count)).unwrap();
            groups.push(&canonical(&s, &key), &row);
        }
        let frames = encoded_frames(&s, &groups);
        let mut rows = 0;
        for frame in &frames[..frames.len() - 1] {
            // Within the limit, and short of it by less than a group in the worst case.
            assert!(frame.len() <= MAX_FRAME && frame.len() + 9 + 6 + 8 + 1 + 100 > MAX_FRAME);
            // Every column takes its worst case, so the estimate is exact.
            let (header, decoded) = decode_all(&s, frame).unwrap();
            let values = decoded.keys.len() - header.rows * s.key_fixed();
            assert_eq!(
                frame.len() - HEADER_BYTES,
                frame_bytes(&s, header.rows, values)
            );
            rows += header.rows;
        }
        assert!(frames.len() > 2);
        assert_eq!(
            rows + decode_all(&s, frames.last().unwrap()).unwrap().0.rows,
            2000
        );
    }

    #[test]
    fn mixed_schemas_fill_frames_exactly_to_the_worst_case() {
        // GROUP BY (float, int, string) with every aggregate kind. Huge distinct numbers,
        // fractional floats, NULLs of each part and empty counts now and then: every column
        // takes its largest encoding and none copies another.
        let kinds = [
            (0, Agg::Count),
            (2, Agg::SumInt),
            (2, Agg::SumFloat),
            (4, Agg::MinFloat),
            (5, Agg::MaxInt),
            (5, Agg::MaxFloat),
        ];
        let s = Schema::new(3, 0b001, 0b100, kinds.map(|(k, g)| spec(k, g)).to_vec()).unwrap();
        let huge = |i: u64, salt: u64| ((i + 1).wrapping_mul(salt) | 1 << 62) as i64;
        let mut groups = Groups::new(s.row_words());
        for i in 0..3_000u64 {
            let float = Float((i as f64 * 1.5 + 0.375).to_bits());
            let int = Int(huge(i, 3).into());
            let value = Bytes(vec![b'v'; (i % 41) as usize]);
            let key = [
                if i % 16 == 3 { Null } else { float },
                if i % 16 == 4 { Null } else { int },
                if i % 16 == 5 { Null } else { value },
            ];
            let mut row = vec![0; s.row_words()];
            for (a, &(_, g)) in kinds.iter().enumerate() {
                let count = match i % 16 == 6 + a as u64 {
                    true => 0,
                    false => agg::MAX_COUNT - 7 * i - a as u64,
                };
                let x = (i as f64 + 0.5) * 1e7 + a as f64 + 0.125;
                let wide = i128::from(huge(i, 5 + a as u64)) << 64 | i128::from(huge(i, 11));
                let state = match g {
                    Agg::Count => State::Count(count),
                    Agg::SumInt | Agg::MaxInt => State::Int { count, value: wide },
                    _ => State::Float { count, value: x },
                };
                // An empty stat holds zeros, as the wire does.
                let state = if count == 0 { empty(g) } else { state };
                agg::write_at(s.aggs(), &mut row, a, state).unwrap();
            }
            groups.push(&canonical(&s, &key), &row);
        }
        let frames = encoded_frames(&s, &groups);
        assert!(frames.len() > 2);
        for frame in &frames[..frames.len() - 1] {
            let (header, decoded) = decode_all(&s, frame).unwrap();
            let values = decoded.keys.len() - header.rows * s.key_fixed();
            assert_eq!(
                frame.len() - HEADER_BYTES,
                frame_bytes(&s, header.rows, values)
            );
        }
    }

    /// An empty state of `g`'s kind.
    fn empty(g: Agg) -> State {
        match g {
            Agg::Count => State::Count(0),
            Agg::SumInt | Agg::MinInt | Agg::MaxInt => State::Int { count: 0, value: 0 },
            _ => State::Float {
                count: 0,
                value: 0.0,
            },
        }
    }

    /// The value encoding tag of the first column whose id is `id`.
    fn tag(frame: &[u8], id: u32) -> u8 {
        frame[column_at(frame, id) + 4]
    }

    #[test]
    fn each_column_takes_its_smallest_encoding() {
        let s = schema();
        let input: Vec<_> = (0..40)
            .map(|i| (Some(i * 3), Some(i as f64 + 0.5), 1 + i as u64 % 4, i - 20))
            .collect();
        let groups = batch(&s, &input);
        let frame = encoded(&s, &groups);
        let stat = |index: usize, field: usize| STAT_COLUMN + (index * STAT_FIELDS + field) as u32;
        let cases = [
            (KEY_COLUMN, VARINT, "small integers: varints"),
            (KEY_COLUMN + 1, FIXED, "fractional floats: fixed"),
            (stat(0, FLAGS), CONSTANT, "every flag set: a constant"),
            (stat(1, COUNT), SAME_AS, "the same counts: a copy"),
            (stat(2, 9), WHOLE_F64, "whole floats: whole-number varints"),
            (
                stat(0, 2),
                CONSTANT,
                "the first unused field: a zero constant",
            ),
            (stat(1, 4), SAME_AS, "later unused fields: copies of it"),
            (stat(1, 2), SAME_AS, "a used column of zeros: a copy too"),
        ];
        for (id, expect, why) in cases {
            assert_eq!(tag(&frame, id), expect, "{why}");
        }
        assert_eq!(decode_all(&s, &frame).unwrap().1, groups);
    }

    #[test]
    fn one_row_groups_share_sum_min_and_max() {
        let aggs = [(2, Agg::SumInt), (4, Agg::MinInt), (5, Agg::MaxInt)];
        let s = Schema::new(1, 0, 0, aggs.map(|(k, g)| spec(k, g)).to_vec()).unwrap();
        let mut groups = Groups::new(s.row_words());
        for i in 0..30i64 {
            let mut row = vec![0; s.row_words()];
            for a in 0..3 {
                let value = i128::from(i * 1_000_003 - 7);
                agg::write_at(s.aggs(), &mut row, a, State::Int { count: 1, value }).unwrap();
            }
            groups.push(&canonical(&s, &[Int(i.into())]), &row);
        }
        let frame = encoded(&s, &groups);
        let stat = |index: usize, field: usize| STAT_COLUMN + (index * STAT_FIELDS + field) as u32;
        let copy_of = |id: u32| {
            let at = column_at(&frame, id) + 5;
            u32::from_le_bytes(frame[at..at + 4].try_into().unwrap())
        };
        // Directory index 1 + 2: after the key column, SUM's low words.
        assert_eq!(tag(&frame, stat(1, 4)), SAME_AS);
        assert_eq!(copy_of(stat(1, 4)), 1 + 2, "MIN's low words copy SUM's");
        assert_eq!(tag(&frame, stat(2, 6)), SAME_AS);
        assert_eq!(copy_of(stat(2, 6)), 1 + 2, "and so do MAX's");
        assert_eq!(decode_all(&s, &frame).unwrap().1, groups);
    }

    #[test]
    fn every_truncation_is_an_error() {
        let s = schema();
        let numbers = encoded(
            &s,
            &batch(&s, &[(Some(1), Some(2.0), 3, 4), (None, None, 1, 1)]),
        );
        let t = string_schema();
        let mut groups = Groups::new(t.row_words());
        for (key, count, sum) in string_groups().into_iter().take(4) {
            groups.push(&canonical(&t, &key), &count_sum_row(&t, count, sum.into()));
        }
        let strings = encoded(&t, &groups);
        for (s, frame) in [(&s, numbers), (&t, strings)] {
            assert!(decode_all(s, &frame).is_ok());
            for len in HEADER_BYTES..frame.len() {
                assert!(
                    decode_all(s, &frame[..len]).is_err(),
                    "prefix {len} decoded"
                );
            }
        }
    }

    #[test]
    fn labels_are_ignored_on_input_and_written_on_output() {
        let s = string_schema();
        let groups = string_groups();
        // The engine's frames carry the producer's label: v2 accepts them as if unlabelled.
        let plain = engine_frames(&s, &groups, usize::MAX);
        let label = Label {
            limit: 10,
            offset: 1000,
            ranked: true,
        };
        let labelled = engine_frames_labelled(&s, &groups, usize::MAX, label);
        assert_ne!(plain[0], labelled[0]);
        assert_eq!(decode_all(&s, &labelled[0]), decode_all(&s, &plain[0]));
        // v2 writes the label it is given, and the engine reads it back.
        let mut g = Groups::new(s.row_words());
        for (key, count, sum) in &groups {
            g.push(
                &canonical(&s, key),
                &count_sum_row(&s, *count, (*sum).into()),
            );
        }
        let mut cells = vec![0; cell_columns(&s) * max_frame_rows(&s)];
        for label in [
            Label::NONE,
            Label {
                limit: 10,
                offset: 10_000,
                ranked: true,
            },
            Label {
                limit: u32::MAX,
                offset: 0,
                ranked: true,
            },
        ] {
            let mut out = vec![0; MAX_FRAME];
            let n = frame_rows(&s, g.all());
            let len = encode(&mut out, &mut cells, &s, label, 7, g.batch(0..n));
            let snap = partial_snapshot_from_wire(&out[HEADER_BYTES..len]).unwrap();
            let read = Label {
                limit: snap.limit,
                offset: snap.offset,
                ranked: snap.order_groups_by_count,
            };
            assert_eq!(read, label);
            assert_eq!(decode_all(&s, &out[..len]).unwrap().0.rows, n);
        }
    }

    #[test]
    fn frames_that_do_not_match_the_schema_are_rejected() {
        let s = schema();
        let frame = encoded(&s, &batch(&s, &[(Some(1), Some(2.0), 3, 4)]));
        for (floats, strings) in [(0b11, 0), (0, 0b10), (0b10, 0b01)] {
            let other = Schema::new(2, floats, strings, s.specs.clone()).unwrap();
            assert_eq!(decode_all(&other, &frame).err(), Some(DecodeError::Schema));
        }

        // The SUM is integer in the frame but a float aggregate in this schema.
        let mut specs = s.specs.clone();
        specs[1].agg = Agg::SumFloat;
        let floats = Schema::new(2, 0b10, 0, specs).unwrap();
        assert_eq!(decode_all(&floats, &frame).err(), Some(DecodeError::Type));
    }

    /// Offset in a [`schema`] `frame` of the first column whose id is `id`.
    fn column_at(frame: &[u8], id: u32) -> usize {
        let start = HEADER_BYTES + 54 + 4;
        start
            + frame[start..]
                .windows(4)
                .position(|w| w == id.to_le_bytes())
                .unwrap()
    }

    #[test]
    fn malformed_headers_counts_and_directories_are_rejected() {
        let s = schema();
        let frame = encoded(&s, &batch(&s, &[(Some(1), Some(2.0), 3, 4)]));
        assert!(decode_all(&s, &frame).is_ok());

        for flag in [4, 0x80] {
            let mut flagged = frame.clone();
            flagged[HEADER_BYTES + 5] |= flag;
            assert_eq!(
                decode_all(&s, &flagged).err(),
                Some(DecodeError::Unsupported)
            );
        }

        // COUNT(*)'s count: one varint after its id, value tag and length; zigzag 1 is -1.
        let mut negative = frame.clone();
        let at = column_at(&frame, STAT_COLUMN);
        assert_eq!(negative[at + 4..at + 9], [1, 1, 0, 0, 0]);
        negative[at + 9] = 1;
        assert_eq!(decode_all(&s, &negative).err(), Some(DecodeError::Count));

        let mut repeated = frame.clone();
        let at = column_at(&frame, KEY_COLUMN + 1);
        repeated[at..at + 4].copy_from_slice(&KEY_COLUMN.to_le_bytes());
        assert_eq!(decode_all(&s, &repeated).err(), Some(DecodeError::Schema));
    }

    #[test]
    fn a_varint_past_64_bits_is_rejected() {
        let decode = |bytes: &[u8]| varint(bytes, &mut 0);
        let ten = |last: u8| [[0xff; 9].as_slice(), &[last]].concat();
        assert_eq!(decode(&ten(0x01)), Some(u64::MAX));
        assert_eq!(decode(&ten(0x02)), None);
        assert_eq!(decode(&ten(0x81)), None);
        assert_eq!(decode(&[0x80; 10]), None);
    }

    #[test]
    fn invalid_schemas_are_rejected() {
        let count = spec(0, Agg::Count);
        assert!(Schema::new(0, 0, 0, vec![]).is_err());
        assert!(Schema::new(1, 0b10, 0, vec![count]).is_err());
        assert!(Schema::new(1, 0, 0b10, vec![count]).is_err());
        assert!(Schema::new(2, 0b10, 0b10, vec![count]).is_err());
        assert!(Schema::new(1, 0, 0, vec![AggSpec { kind: 2, ..count }]).is_err());
        assert!(Schema::new(33, 0, 0, vec![count]).is_err());
        let state = Err(ConfigError::Invalid(Invalid::AggregateState));
        assert_eq!(
            Schema::new(1, 0, 0, vec![spec(6, Agg::Count)]).map(drop),
            state
        );
        assert_eq!(
            Schema::new(1, 0, 0, vec![spec(2, Agg::Sketch)]).map(drop),
            state
        );
    }

    // --- Sketches --------------------------------------------------------------------------

    /// GROUP BY int: COUNT(*), approx_count_distinct, SUM(int), approx_count_distinct.
    fn sketch_schema() -> Schema {
        let approx = spec(APPROX_DISTINCT, Agg::Sketch);
        let specs = vec![spec(0, Agg::Count), approx, spec(2, Agg::SumInt), approx];
        Schema::new(1, 0, 0, specs).unwrap()
    }

    /// A sparse sketch of `(register, rank)` entries, as the engine encodes one.
    fn sparse(entries: &[(u16, u8)]) -> Vec<u8> {
        let mut bytes = vec![SPARSE];
        bytes.extend((entries.len() as u32).to_le_bytes());
        for &(register, rank) in entries {
            bytes.extend(register.to_le_bytes());
            bytes.push(rank);
        }
        bytes
    }

    /// The engine's sketch of `ranks`, a rank a register, built as the engine builds one: from
    /// sparse sketches, which its own merge densifies once too many registers are set.
    fn engine_hll(ranks: &[u8]) -> Hll {
        let entries: Vec<(u16, u8)> = (0..)
            .zip(ranks)
            .filter(|&(_, &rank)| rank != 0)
            .map(|(register, &rank)| (register, rank))
            .collect();
        let mut hll = Hll::new();
        for chunk in entries.chunks(SPARSE_MAX) {
            hll.merge(&Hll::decode(&sparse(chunk)).unwrap().0);
        }
        hll
    }

    fn hll_bytes(hll: &Hll) -> Vec<u8> {
        let mut bytes = Vec::new();
        hll.encode(&mut bytes);
        bytes
    }

    /// A sketch's ranks, a register at a time, read from the engine's encoding.
    fn ranks_of(hll: &Hll) -> Vec<u8> {
        let bytes = hll_bytes(hll);
        let mut ranks = vec![0; agg::REGISTERS];
        match bytes[0] {
            SPARSE => {
                for entry in bytes[5..].chunks_exact(3) {
                    ranks[usize::from(u16::from_le_bytes([entry[0], entry[1]]))] = entry[2];
                }
            }
            _ => ranks.copy_from_slice(&bytes[1..]),
        }
        ranks
    }

    /// Group `i` of `g` as its key, states and sketches: what two holders of it agree on,
    /// wherever their sketches lie.
    fn view(s: &Schema, g: &Groups, i: usize) -> (Vec<u8>, Vec<State>, Vec<Vec<u8>>) {
        let row = g.row(i);
        let states = (0..s.aggs.len()).map(|a| agg::read_at(&s.aggs, row, a));
        let sketches = agg::row_sketches(&s.aggs, row, &g.sketches).map(<[u8]>::to_vec);
        (g.key(i).to_vec(), states.collect(), sketches.collect())
    }

    /// Push a group of `s` with `states`, its sketches `sketches`.
    fn push_group(s: &Schema, g: &mut Groups, key: &[u8], states: &[State], sketches: &[&[u8]]) {
        let mut row = vec![0; s.row_words()];
        let mut bytes = Vec::new();
        let mut sketches = sketches.iter();
        for (a, (agg, span)) in agg::spans(&s.aggs).enumerate() {
            agg::write(agg, &mut row[span.clone()], states[a]).unwrap();
            if agg == Agg::Sketch {
                let sketch = sketches.next().unwrap();
                let at = bytes.len();
                bytes.extend_from_slice(sketch);
                row[span.start + 1] = sketch::Slot::of(at..bytes.len()).word();
            }
        }
        g.push_sketched(&s.aggs, key, &row, &bytes);
    }

    /// Rows a sketch has seen: here, one a register it sets, so that only an empty one has none.
    fn seen(hll: &Hll) -> u64 {
        ranks_of(hll).iter().filter(|&&rank| rank != 0).count() as u64
    }

    /// `set` registers spread over the sketch, of ranks from 1 to the highest.
    fn spread(rng: &mut Rng, set: usize) -> Vec<u8> {
        let mut ranks = vec![0; agg::REGISTERS];
        for i in 0..set {
            ranks[i * agg::REGISTERS / set] = 1 + rng.below(u64::from(agg::MAX_RANK)) as u8;
        }
        ranks
    }

    /// Empty, one register, the last register at the highest rank, the most a sparse sketch
    /// holds, one more, every register, and the engine's own of 200,000 values.
    fn sketch_cases() -> Vec<Hll> {
        let mut rng = Rng::new(3);
        let one = |register: usize, rank: u8| {
            let mut ranks = vec![0; agg::REGISTERS];
            ranks[register] = rank;
            engine_hll(&ranks)
        };
        let mut cases = vec![
            Hll::new(),
            one(7, 3),
            one(agg::REGISTERS - 1, agg::MAX_RANK),
        ];
        for set in [SPARSE_MAX, SPARSE_MAX + 1, agg::REGISTERS] {
            cases.push(engine_hll(&spread(&mut rng, set)));
        }
        let mut inserted = Hll::new();
        (0..200_000).for_each(|v| inserted.insert_i64(v));
        cases.push(inserted);
        cases
    }

    /// A stat of `count` rows, flagged as the engine flags a count's, with `sketch`.
    fn sketch_stat(count: u64, sum: i128, sketch: Option<Hll>) -> PartialStat {
        PartialStat {
            count,
            flags: if count == 0 { 0 } else { INT_FLAGS as u8 },
            sum_i: sum,
            sum_f: 0.0,
            min_i: 0,
            max_i: 0,
            min_f: 0.0,
            max_f: 0.0,
            sketch,
        }
    }

    /// The engine's state of `groups` for schema `s`.
    fn engine_state(s: &Schema, groups: Vec<PartialGroup>) -> PartialStateWcol {
        let snapshot = PartialSnapshot {
            grouped: s.grouped(),
            order_groups_by_count: false,
            limit: u32::MAX,
            offset: 0,
            passed_rows: 7,
            aggs: s
                .specs
                .iter()
                .map(|a| PartialAggSpec {
                    kind: a.kind,
                    column: a.column,
                })
                .collect(),
            groups,
            key_len: s.key_parts as u8,
            key_float_mask: s.float_keys,
            key_string_mask: s.string_keys,
        };
        partial_snapshot_to_wcol(&snapshot).unwrap()
    }

    /// For [`sketch_schema`]: group `i` with sketches `a` and `b`.
    fn sketch_group(i: usize, a: &Hll, b: &Hll) -> PartialGroup {
        let n = seen(a);
        PartialGroup {
            key: vec![Int(i as i128)],
            stats: vec![
                sketch_stat(n, n.into(), None),
                sketch_stat(n, n.into(), Some(a.clone())),
                sketch_stat(n, i as i128, None),
                sketch_stat(seen(b), seen(b).into(), Some(b.clone())),
            ],
        }
    }

    #[test]
    fn engine_sketches_decode_to_their_registers_and_encode_to_its_bytes() {
        let s = sketch_schema();
        let cases = sketch_cases();
        let n = cases.len();
        // Group `i` holds case `i` and case `-i`: the first both empty, the rest two different.
        let pair = |i: usize| (&cases[i], &cases[(n - i) % n]);
        let groups = (0..n)
            .map(|i| sketch_group(i, pair(i).0, pair(i).1))
            .collect();
        let frames = partial_state_payloads(&engine_state(&s, groups), MAX_PAYLOAD).unwrap();
        let mut decoded = Groups::new(s.row_words());
        for (slice, frame) in frames.iter().enumerate() {
            let (_, g) = decode_in(&s, &framed(frame), 1 + slice % 3).unwrap();
            for i in 0..g.len() {
                decoded.push_sketched(s.aggs(), g.key(i), g.row(i), &g.sketches);
            }
        }
        assert_eq!(decoded.len(), n);
        let spans: Vec<_> = s.sketch_spans().map(|(_, words)| words).collect();
        for i in 0..n {
            let (a, b) = pair(i);
            assert_eq!(parts(&s, decoded.key(i)), [Int(i as i128)]);
            for (words, hll) in spans.iter().zip([a, b]) {
                let words = &decoded.row(i)[words.clone()];
                assert_eq!(
                    (words[0], agg::sketch_in(words, &decoded.sketches)),
                    (seen(hll), &hll_bytes(hll)[..]),
                    "{i}"
                );
            }
        }
        // Encoded again, every sketch is the engine's bytes.
        let mut out = Vec::new();
        for frame in encoded_frames(&s, &decoded) {
            out.extend(
                partial_snapshot_from_wire(&frame[HEADER_BYTES..])
                    .unwrap()
                    .groups,
            );
        }
        for (i, group) in out.iter().enumerate() {
            let (a, b) = pair(i);
            for (stat, hll) in [(&group.stats[1], a), (&group.stats[3], b)] {
                assert_eq!(stat.count, seen(hll));
                assert_eq!(
                    stat.sketch.as_ref().map(hll_bytes),
                    Some(hll_bytes(hll)),
                    "{i}"
                );
            }
        }
    }

    #[test]
    fn merged_sketches_densify_where_the_engines_merge_does() {
        let s = Schema::new(1, 0, 0, vec![spec(APPROX_DISTINCT, Agg::Sketch)]).unwrap();
        let group = |hll: &Hll| PartialGroup {
            key: vec![Int(0)],
            stats: vec![sketch_stat(seen(hll), 0, Some(hll.clone()))],
        };
        let decoded = |hll: &Hll| {
            let state = engine_state(&s, vec![group(hll)]);
            let payload = partial_state_to_wcs_payload(&state).unwrap();
            decode_all(&s, &framed(&payload)).unwrap().1
        };
        // A sketch one register short of the most a sparse one holds, and one at it; each meets
        // a sketch setting one register more and raising one it shares.
        for set in [SPARSE_MAX - 1, SPARSE_MAX] {
            let mut ranks = vec![0; agg::REGISTERS];
            for (i, rank) in ranks.iter_mut().step_by(2).take(set).enumerate() {
                *rank = 1 + (i % 51) as u8;
            }
            let mut more = vec![0; agg::REGISTERS];
            (more[0], more[1]) = (agg::MAX_RANK, 7);
            let (mut engine, other) = (engine_hll(&ranks), engine_hll(&more));
            let (ours, theirs) = (decoded(&engine), decoded(&other));
            let mut arena = sketch::Arena::new(1 << 16).unwrap();
            let mut row = vec![0; s.row_words()];
            for g in [&ours, &theirs] {
                agg::merge_row(s.aggs(), &mut row, &mut arena, &g.rows, &g.sketches).unwrap();
            }
            engine.merge(&other);
            let mut merged = Groups::new(s.row_words());
            merged.push_sketched(s.aggs(), ours.key(0), &row, arena.bytes());
            let frame = encoded(&s, &merged);
            let snap = partial_snapshot_from_wire(&frame[HEADER_BYTES..]).unwrap();
            let bytes = snap.groups[0].stats[0]
                .sketch
                .as_ref()
                .map(hll_bytes)
                .unwrap();
            assert_eq!(bytes, hll_bytes(&engine), "{set} set");
            assert_eq!(bytes[0], if set < SPARSE_MAX { SPARSE } else { DENSE });
        }
    }

    #[test]
    fn malformed_sketches_are_rejected() {
        let s = Schema::new(1, 0, 0, vec![spec(APPROX_DISTINCT, Agg::Sketch)]).unwrap();
        // The engine's state of groups of these counts, with empty sketches, changed by `change`
        // and then encoded by the engine, which checks nothing of the sketches.
        let decode = |counts: &[u64], change: &dyn Fn(&mut PartialStateWcol)| {
            let groups = (0..counts.len()).map(|i| PartialGroup {
                key: vec![Int(i as i128)],
                stats: vec![sketch_stat(counts[i], 0, Some(Hll::new()))],
            });
            let mut state = engine_state(&s, groups.collect());
            change(&mut state);
            let payload = partial_state_to_wcs_payload(&state).unwrap();
            decode_all(&s, &framed(&payload)).map(drop)
        };
        // One group's sketch.
        let sketch = |count: u64, bytes: &[u8]| {
            decode(&[count], &|state| {
                let column = &mut state.sketches[0];
                column.bytes = bytes.to_vec();
                column.offsets = vec![0, bytes.len() as u32];
            })
        };
        let dense = |rank: u8| [vec![DENSE], vec![rank; agg::REGISTERS]].concat();
        let too_many: Vec<_> = (0..=SPARSE_MAX as u16)
            .map(|register| (register, 1))
            .collect();
        let entry = sparse(&[(5, 3)]);
        let bad = [
            (1, vec![]),
            (1, vec![SPARSE, 1, 0, 0]),
            (1, entry[..entry.len() - 1].to_vec()),
            (1, [&entry[..], &[0]].concat()),
            (1, vec![2]),
            (1, sparse(&too_many)),
            (1, sparse(&[(5, 3), (3, 3)])),
            (1, sparse(&[(5, 3), (5, 4)])),
            (1, sparse(&[(agg::REGISTERS as u16, 3)])),
            (1, sparse(&[(5, 0)])),
            (1, sparse(&[(5, agg::MAX_RANK + 1)])),
            (1, dense(1)[..agg::REGISTERS].to_vec()),
            (1, [dense(1), vec![0]].concat()),
            (1, dense(agg::MAX_RANK + 1)),
            (1, dense(0x80)),
            (1, dense(u8::MAX)),
            // Registers set with a count of zero.
            (0, entry.clone()),
            (0, dense(1)),
        ];
        for (case, (count, bytes)) in bad.iter().enumerate() {
            assert_eq!(
                sketch(*count, bytes),
                Err(DecodeError::Sketch),
                "case {case}"
            );
        }
        for (count, bytes) in [
            (0, sparse(&[])),
            (0, dense(0)),
            (1, sparse(&[(3, 1), (5, agg::MAX_RANK)])),
            (1, dense(agg::MAX_RANK)),
        ] {
            assert_eq!(sketch(count, &bytes), Ok(()));
        }
        // An entry's offsets that do not start at 0, decrease, or end short of its bytes.
        let empty = sparse(&[]);
        for offsets in [[5, 5, 10, 15], [0, 10, 5, 15], [0, 5, 10, 14]] {
            let result = decode(&[0; 3], &|state| {
                state.sketches[0].bytes = empty.repeat(3);
                state.sketches[0].offsets = offsets.to_vec();
            });
            assert_eq!(result, Err(DecodeError::Sketch), "{offsets:?}");
        }
        // An entry missing, for another aggregate, or one too many.
        let entries: [&dyn Fn(&mut PartialStateWcol); 3] = [
            &|state| state.sketches.clear(),
            &|state| state.sketches[0].agg = 1,
            &|state| state.sketches.push(state.sketches[0].clone()),
        ];
        for change in entries {
            assert_eq!(decode(&[1], change), Err(DecodeError::Schema));
        }
    }

    #[test]
    fn an_empty_sketch_state_encodes_as_the_empty_sketch() {
        // Whatever stale slot an empty state's words hold: here, past any holder's bytes.
        let s = Schema::new(1, 0, 0, vec![spec(APPROX_DISTINCT, Agg::Sketch)]).unwrap();
        let mut groups = Groups::new(s.row_words());
        let row = [0, sketch::Slot::of(1 << 30..1 << 31).word()];
        groups.push(&canonical(&s, &[Int(1)]), &row);
        let frame = encoded(&s, &groups);
        let snap = partial_snapshot_from_wire(&frame[HEADER_BYTES..]).unwrap();
        let stat = &snap.groups[0].stats[0];
        assert_eq!(stat.count, 0);
        assert_eq!(stat.sketch.as_ref().map(hll_bytes), Some(sparse(&[])));
    }

    #[test]
    fn sketch_frames_fit_the_largest_sketches() {
        let approx = spec(APPROX_DISTINCT, Agg::Sketch);
        let with = |n: usize| {
            Schema::new(
                1,
                0,
                0,
                [vec![spec(0, Agg::Count)], vec![approx; n]].concat(),
            )
        };
        // Three of the longest sketches fit a payload; four do not.
        assert!(with(3).is_ok());
        let too_large = ConfigError::Invalid(Invalid::RowTooLarge);
        assert_eq!(with(4).map(drop), Err(too_large));
        // Rows whose sketch is the longest there is, the most a sparse one holds.
        let s = with(1).unwrap();
        let mut rng = Rng::new(9);
        let mut groups = Groups::new(s.row_words());
        for i in 0..7 {
            let longest = hll_bytes(&engine_hll(&spread(&mut rng, SPARSE_MAX)));
            let states = [State::Count(1 + i), State::Count(agg::MAX_COUNT - i)];
            let key = canonical(&s, &[Int((i as i128) << 60)]);
            push_group(&s, &mut groups, &key, &states, &[&longest]);
        }
        let frames = encoded_frames(&s, &groups);
        assert_eq!(frames.len(), 3);
        for (f, frame) in frames.iter().enumerate() {
            let rows = (3 * f)..(3 * f + 3).min(7);
            assert!(frame.len() <= MAX_FRAME);
            let (_, decoded) = decode_all(&s, frame).unwrap();
            for (i, row) in rows.enumerate() {
                assert_eq!(view(&s, &decoded, i), view(&s, &groups, row));
            }
            // The engine reads each back as the longest sketch there is.
            let snap = partial_snapshot_from_wire(&frame[HEADER_BYTES..]).unwrap();
            for group in &snap.groups {
                let sketch = group.stats[1].sketch.as_ref().map(hll_bytes).unwrap();
                assert_eq!(sketch.len(), MAX_SKETCH);
            }
        }
        // So a row's sketch costs its count and flags, as a COUNT's, its offset, and its bytes,
        // which are counted apart.
        let per_row = |s: &Schema| frame_bytes(s, 2, 0) - frame_bytes(s, 1, 0);
        let count = Schema::new(1, 0, 0, vec![spec(0, Agg::Count)]).unwrap();
        assert_eq!(per_row(&s) - per_row(&count), (8 + 1) + 4);
    }

    /// Frames take as many groups as their encoded sketches leave room for.
    #[test]
    fn sketch_frames_pack_by_encoded_size() {
        let s = Schema::new(
            1,
            0,
            0,
            vec![spec(0, Agg::Count), spec(APPROX_DISTINCT, Agg::Sketch)],
        )
        .unwrap();
        let mut rng = Rng::new(11);
        // Each group's sketch holds `set` registers, encoded in 5 + 3 * set bytes.
        let frames_of = |rng: &mut Rng, groups: usize, set: usize| {
            let mut all = Groups::new(s.row_words());
            for i in 0..groups {
                let sketch = hll_bytes(&engine_hll(&spread(rng, set)));
                let key = canonical(&s, &[Int(i as i128)]);
                push_group(&s, &mut all, &key, &[State::Count(1); 2], &[&sketch]);
            }
            let mut rows = Vec::new();
            for frame in &encoded_frames(&s, &all) {
                assert!(frame.len() <= MAX_FRAME);
                let (_, decoded) = decode_all(&s, frame).unwrap();
                for i in 0..decoded.len() {
                    let row = rows.iter().sum::<usize>() + i;
                    assert_eq!(view(&s, &decoded, i), view(&s, &all, row));
                }
                rows.push(decoded.len());
            }
            assert_eq!(rows.iter().sum::<usize>(), groups);
            rows
        };
        // Each frame but the last as full as its sketches allow: 29-byte sketches, then
        // 3,005-byte ones.
        for (set, groups, full) in [(8, 5_000, 1_086), (1_000, 50, 21)] {
            let rows = frames_of(&mut rng, groups, set);
            let (last, whole) = rows.split_last().unwrap();
            assert!(
                whole.iter().all(|&n| n == full) && *last <= full,
                "{rows:?}"
            );
            let frame_cost = |n| frame_bytes(&s, n, n * (5 + 3 * set));
            assert!(frame_cost(full) <= MAX_PAYLOAD && frame_cost(full + 1) > MAX_PAYLOAD);
        }
    }
}
