//! PWCL v5, the payload of a WCS1 Partial frame: the subset the reducer supports, decoded into
//! row-major canonical keys and aggregate rows, and encoded back.
//!
//! Supported: integer and float key parts with NULLs; COUNT(*), COUNT, SUM, AVG, MIN and MAX.
//! Rejected as [`DecodeError::Unsupported`]: string keys, sketches (approx_count_distinct),
//! LIMIT/OFFSET and ORDER BY count. COUNT DISTINCT cannot be described by a [`Schema`].
//!
//! A partial stores every aggregate as 11 stat columns (count, flags, an i128 sum/min/max as
//! low and high words, f64 sum/min/max bits). Finalisation reads `count` for COUNT kinds, and
//! `flags & 1` (integer) plus the kind's own field otherwise, so those are all that is decoded
//! and all that is encoded; the other stat columns are written as constant zero.
//!
//! The canonical key ([`Schema::key_words`]): no words for an ungrouped aggregate; otherwise a
//! NULL mask word (bit `i` set when part `i` is NULL), then one word per part: the integer's
//! bits, the float's canonical bits (`-0.0` as `0.0`, one NaN), or zero for a NULL part.

use crate::agg::{self, Agg, State};
use crate::stream::{write_header, FrameKind, HEADER_BYTES, MAX_PAYLOAD};
use crate::ConfigError;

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

/// What every partial frame of a job carries, fixed by the plan.
#[derive(Clone, Debug)]
pub struct Schema {
    key_parts: usize,
    float_keys: u32,
    specs: Vec<AggSpec>,
    aggs: Vec<Agg>,
}

/// One aggregate: its wire kind (0 COUNT(*), 1 COUNT, 2 SUM, 3 AVG, 4 MIN, 5 MAX), its wire
/// column id, and the state the reducer keeps for it.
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
    /// The header, aggregates or columns differ from the job's schema, or a column repeats.
    Schema,
    /// A feature outside the supported subset, including unknown header flags.
    Unsupported,
    Encoding(u8),
    /// More rows than the workspace holds, or a column with the wrong number of values.
    Rows,
    Trailing,
    /// A stat's integer flag disagrees with its aggregate's type.
    Type,
    /// A stat's count is negative.
    Count,
}

/// A frame [`open`] has validated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub rows: usize,
    pub passed_rows: u64,
}

/// Where one decoded value is read from, and how far: one slot per key part, then four per
/// aggregate (count, flags, the value's low word, its high word). Slots that share a source
/// column (a copy, or an unused high word) read it independently.
///
/// [`open`] places every slot at row 0; [`decode_rows`] advances them. Their positions are a
/// cache of decoding progress, derivable by decoding from row 0 again.
#[derive(Clone, Copy, Debug)]
pub struct Slot {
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

/// A column's place in the payload, found by one pass over the column directory.
#[derive(Clone, Copy, Debug)]
pub struct Column {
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
    pub fn new(
        key_parts: usize,
        float_keys: u32,
        specs: Vec<AggSpec>,
    ) -> Result<Self, ConfigError> {
        if key_parts > 32 || (key_parts < 32 && float_keys >> key_parts != 0) {
            return Err(ConfigError::Invalid("key parts"));
        }
        if key_parts == 0 && specs.is_empty() {
            return Err(ConfigError::Invalid("no keys and no aggregates"));
        }
        let fits = |s: &AggSpec| {
            use Agg::*;
            matches!(
                (s.kind, s.agg),
                (0 | 1, Count)
                    | (2 | 3, SumInt | SumFloat)
                    | (4, MinInt | MinFloat)
                    | (5, MaxInt | MaxFloat)
            )
        };
        if !specs.iter().all(fits) {
            return Err(ConfigError::Invalid("aggregate kind and state disagree"));
        }
        let aggs = specs.iter().map(|s| s.agg).collect();
        let schema = Self {
            key_parts,
            float_keys,
            specs,
            aggs,
        };
        if frame_rows(&schema) == 0 {
            return Err(ConfigError::Invalid("one row does not fit a frame"));
        }
        Ok(schema)
    }

    pub fn aggs(&self) -> &[Agg] {
        &self.aggs
    }

    pub fn grouped(&self) -> bool {
        self.key_parts > 0
    }

    pub fn key_words(&self) -> usize {
        if self.key_parts == 0 {
            0
        } else {
            1 + self.key_parts
        }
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
}

/// Validate `payload` whole and place `slots` (length [`Schema::slots`]) at its first row.
/// `columns` is workspace whose capacity is [`Schema::columns`]; it never grows.
pub fn open(
    payload: &[u8],
    schema: &Schema,
    columns: &mut Vec<Column>,
    slots: &mut [Slot],
) -> Result<Header, DecodeError> {
    let mut r = Reader { b: payload, at: 0 };
    if r.bytes(4)? != MAGIC {
        return Err(DecodeError::Magic);
    }
    match r.u8()? {
        VERSION => {}
        v => return Err(DecodeError::Version(v)),
    }
    let flags = r.u8()?;
    let (limit, offset) = (r.u32()?, r.u32()?);
    // Bit 0 is `grouped`, checked below; bit 1 (ORDER BY count) and any unknown bit are not
    // supported.
    if flags & !1 != 0 || limit != u32::MAX || offset != 0 {
        return Err(DecodeError::Unsupported);
    }
    let key_parts = usize::from(r.u8()?);
    let (float_keys, string_keys) = (r.u32()?, r.u32()?);
    if string_keys != 0 {
        return Err(DecodeError::Unsupported);
    }
    if (flags & 1 != 0) != schema.grouped()
        || key_parts != schema.key_parts
        || float_keys != schema.float_keys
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
    let n = r.u32()? as usize;
    if n > payload.len() {
        return Err(DecodeError::Rows);
    }
    columns.clear();
    for _ in 0..r.u32()? {
        if columns.len() == columns.capacity() {
            return Err(DecodeError::Schema);
        }
        let column = read_column(&mut r, columns.len(), n)?;
        if columns.iter().any(|c| c.id == column.id) {
            return Err(DecodeError::Schema);
        }
        columns.push(column);
    }
    if r.u32()? != 0 || r.u32()? != 0 {
        return Err(DecodeError::Unsupported);
    }
    if r.at != payload.len() {
        return Err(DecodeError::Trailing);
    }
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
    Ok(Header {
        rows: n,
        passed_rows,
    })
}

/// Decode the next `n` rows of an [`open`]ed `payload`, starting at row `first`, into `keys` and
/// `rows` (row-major), and advance `slots` past them.
///
/// A stat's count and type are checked here, row by row, so a bad cell can fail a frame after
/// earlier slices of it were applied. Decode errors are terminal for the reducer.
pub fn decode_rows(
    payload: &[u8],
    schema: &Schema,
    slots: &mut [Slot],
    first: usize,
    n: usize,
    keys: &mut [u64],
    rows: &mut [u64],
) -> Result<(), DecodeError> {
    let (kw, rw) = (schema.key_words(), schema.row_words());
    let (keys, rows) = (&mut keys[..n * kw], &mut rows[..n * rw]);
    // An ungrouped schema has no key words at all.
    if kw > 0 {
        for key in keys.chunks_exact_mut(kw) {
            key[0] = 0;
        }
    }
    for (part, slot) in slots[..schema.key_parts].iter_mut().enumerate() {
        let float = (schema.float_keys >> part) & 1 == 1;
        for (i, key) in keys.chunks_exact_mut(kw).enumerate() {
            let value = cell(payload, slot)?;
            key[1 + part] = match (present(payload, slot.nulls, first + i), float) {
                (false, _) => {
                    key[0] |= 1 << part;
                    0
                }
                (true, true) => agg::canonical(f64::from_bits(value as u64)).to_bits(),
                (true, false) => value as u64,
            };
        }
    }
    let stats = slots[schema.key_parts..].chunks_exact_mut(4);
    for ((g, span), s) in agg::spans(&schema.aggs).zip(stats) {
        for row in rows.chunks_exact_mut(rw) {
            let count = cell(payload, &mut s[0])?;
            let int = cell(payload, &mut s[1])? & 1 != 0;
            let (lo, hi) = (cell(payload, &mut s[2])?, cell(payload, &mut s[3])?);
            let count = u64::try_from(count).map_err(|_| DecodeError::Count)?;
            let state = stat_state(g, count, int, lo, hi)?;
            agg::write(g, &mut row[span.clone()], state).map_err(|_| DecodeError::Type)?;
        }
    }
    Ok(())
}

/// Rows a frame can hold: the most whose encoding fits [`MAX_PAYLOAD`] in the worst case.
/// That is fixed words for keys, counts and values, but one-byte varints for flags, which are
/// only ever zero or [`INT_FLAGS`]. An unused stat field is a zero constant the first time and
/// a copy of it after.
pub fn frame_rows(schema: &Schema) -> usize {
    let (k, a) = (schema.key_parts, schema.specs.len());
    // Counts and values; flags are counted apart.
    let wide: usize = schema.aggs.iter().map(|&g| 1 + value_fields(g).len()).sum();
    let unused = STAT_FIELDS * a - wide - a;
    let header = 39 + 5 * a + 4 + 8;
    let fixed = header + 6 * k + 7 * wide + 11 * a + 15 + 11 * unused;
    let per_row = 9 * k + 8 * wide + a;
    MAX_PAYLOAD.saturating_sub(fixed) / per_row
}

/// Encode `n` groups as a WCS1 Partial frame at the start of `out`, returning its length.
/// `n` is at most [`frame_rows`], `out` holds a frame of that many rows, and `cells` holds
/// [`cell_columns`] columns of that many cells. Each column takes its smallest encoding (see
/// [`put_values`]); none is larger than [`frame_rows`] assumes.
pub fn encode(
    out: &mut [u8],
    cells: &mut [i64],
    schema: &Schema,
    passed_rows: u64,
    keys: &[u64],
    rows: &[u64],
    n: usize,
) -> usize {
    debug_assert!(n <= frame_rows(schema));
    let (kw, rw, k) = (schema.key_words(), schema.row_words(), schema.key_parts);
    // The groups transposed into columns of `n` cells, keys first, then each used stat field:
    // every state is read once, and choosing and writing an encoding scan plain slices.
    let cells = &mut cells[..cell_columns(schema) * n];
    let (key_cells, stat_cells) = cells.split_at_mut(k * n);
    // An ungrouped schema has no key words at all.
    if k > 0 {
        for (i, key) in keys.chunks_exact(kw).take(n).enumerate() {
            for part in 0..k {
                key_cells[part * n + i] = key[1 + part] as i64;
            }
        }
    }
    for i in 0..n {
        let row = &rows[i * rw..][..rw];
        let mut column = 0;
        for (g, span) in agg::spans(&schema.aggs) {
            let state = agg::read(g, &row[span]);
            for field in used_fields(g) {
                stat_cells[column * n + i] = stat_cell(state, g, field);
                column += 1;
            }
        }
    }
    let mut w = Writer {
        b: &mut out[HEADER_BYTES..],
        at: 0,
    };
    w.put(MAGIC);
    w.put(&[VERSION, u8::from(schema.grouped())]);
    w.put(&u32::MAX.to_le_bytes());
    w.put(&0u32.to_le_bytes());
    w.put(&[k as u8]);
    w.put(&schema.float_keys.to_le_bytes());
    w.put(&0u32.to_le_bytes());
    w.put(&(schema.specs.len() as u32).to_le_bytes());
    for spec in &schema.specs {
        w.put(&[spec.kind]);
        w.put(&spec.column.to_le_bytes());
    }
    w.put(&passed_rows.to_le_bytes());
    w.put(&(n as u32).to_le_bytes());
    w.put(&(schema.columns() as u32).to_le_bytes());
    for part in 0..k {
        let float = (schema.float_keys >> part) & 1 == 1;
        w.put(&(KEY_COLUMN + part as u32).to_le_bytes());
        put_values(&mut w, float, None, &key_cells[part * n..][..n]);
        let present = |i: usize| (keys[i * kw] >> part) & 1 == 0;
        match (0..n).filter(|&i| present(i)).count() {
            all if all == n => w.put(&[NULLS_CONSTANT, 1]),
            0 => w.put(&[NULLS_CONSTANT, 0]),
            _ => {
                w.put(&[NULLS_RAW]);
                for i in 0..n {
                    w.put(&[u8::from(present(i))]);
                }
            }
        }
    }
    let used = |j: usize| &stat_cells[j * n..][..n];
    let directory = |index: usize, field: usize| (k + index * STAT_FIELDS + field) as u32;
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
                put_values(&mut w, FLOAT_FIELDS.contains(&field), copy, values);
                column += 1;
            } else if let Some(zeros) = zeros {
                w.put(&[SAME_AS]);
                w.put(&u32::to_le_bytes(zeros));
            } else {
                // Every unused field is zero: a zero constant once, then copies of it.
                w.put(&[CONSTANT]);
                w.put(&0i64.to_le_bytes());
                zeros = Some(directory(index, field));
            }
            w.put(&[NULLS_CONSTANT, 1]);
        }
    }
    w.put(&0u32.to_le_bytes());
    w.put(&0u32.to_le_bytes());
    let len = w.at;
    write_header(out, FrameKind::Partial, len);
    HEADER_BYTES + len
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
        Count => Ok(State::Count(count)),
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
        Agg::Count => &[],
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
            word(bytes) as i64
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

fn word(b: &[u8]) -> u64 {
    let mut le = [0; 8];
    le.copy_from_slice(b);
    u64::from_le_bytes(le)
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
        let b = self.bytes(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn u64(&mut self) -> Result<u64, DecodeError> {
        Ok(word(self.bytes(8)?))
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
/// chosen, and a column of one-byte varints is always smaller, so [`frame_rows`] bounds every
/// frame.
fn put_values(w: &mut Writer, float: bool, copy: Option<u32>, values: &[i64]) {
    let n = values.len();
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
    let best = choices
        .into_iter()
        .flatten()
        .min_by_key(|c| c.size(n))
        .unwrap_or(Choice::Fixed);
    match best {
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

    fn schema() -> Schema {
        let spec = |kind, agg| AggSpec {
            kind,
            column: 1,
            agg,
        };
        let specs = vec![
            spec(0, Agg::Count),
            spec(2, Agg::SumInt),
            spec(4, Agg::MinFloat),
        ];
        Schema::new(2, 0b10, specs).unwrap()
    }

    /// Rows `(int key or NULL, float key bits or NULL, count, value)`.
    fn batch(s: &Schema, rows: &[(Option<i64>, Option<f64>, u64, i64)]) -> (Vec<u64>, Vec<u64>) {
        let (mut keys, mut out) = (Vec::new(), Vec::new());
        for &(a, b, count, v) in rows {
            let mask = u64::from(a.is_none()) | u64::from(b.is_none()) << 1;
            keys.extend([
                mask,
                a.unwrap_or(0) as u64,
                b.map_or(0, |f| agg::canonical(f).to_bits()),
            ]);
            let mut row = vec![0; s.row_words()];
            agg::write_at(s.aggs(), &mut row, 0, State::Count(count)).unwrap();
            let value = i128::from(v) << 70;
            agg::write_at(s.aggs(), &mut row, 1, State::Int { count, value }).unwrap();
            let value = v as f64;
            agg::write_at(s.aggs(), &mut row, 2, State::Float { count, value }).unwrap();
            out.extend(row);
        }
        (keys, out)
    }

    /// Open `frame` and decode it `slice` rows at a time through a `slice`-row workspace.
    fn decode_in(
        s: &Schema,
        frame: &[u8],
        slice: usize,
    ) -> Result<(Header, Vec<u64>, Vec<u64>), DecodeError> {
        let payload = &frame[HEADER_BYTES..];
        let mut columns = Vec::with_capacity(s.columns());
        let mut slots = vec![Slot::default(); s.slots()];
        let header = open(payload, s, &mut columns, &mut slots)?;
        let (kw, rw) = (s.key_words(), s.row_words());
        let (mut keys, mut rows) = (vec![u64::MAX; slice * kw], vec![u64::MAX; slice * rw]);
        let (mut all_keys, mut all_rows) = (Vec::new(), Vec::new());
        for first in (0..header.rows).step_by(slice) {
            let n = slice.min(header.rows - first);
            decode_rows(payload, s, &mut slots, first, n, &mut keys, &mut rows)?;
            all_keys.extend_from_slice(&keys[..n * kw]);
            all_rows.extend_from_slice(&rows[..n * rw]);
        }
        Ok((header, all_keys, all_rows))
    }

    fn decode_all(s: &Schema, frame: &[u8]) -> Result<(Header, Vec<u64>, Vec<u64>), DecodeError> {
        decode_in(s, frame, 64)
    }

    fn encoded(s: &Schema, keys: &[u64], rows: &[u64], n: usize) -> Vec<u8> {
        let mut out = vec![0; MAX_FRAME];
        let mut cells = vec![0; cell_columns(s) * n];
        let len = encode(&mut out, &mut cells, s, 7, keys, rows, n);
        out.truncate(len);
        out
    }

    #[test]
    fn encoded_groups_decode_to_the_same_words() {
        let s = schema();
        let (keys, rows) = batch(
            &s,
            &[
                (Some(1), Some(2.5), 3, -4),
                (None, Some(-1.0), 1, 9),
                (Some(-7), None, 0, 0),
                (None, None, 2, i64::MIN),
            ],
        );
        let frame = encoded(&s, &keys, &rows, 4);
        let (d, k, r) = decode_all(&s, &frame).unwrap();
        assert_eq!(
            d,
            Header {
                rows: 4,
                passed_rows: 7
            }
        );
        assert_eq!((k, r), (keys, rows));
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
        let (keys, rows) = batch(&s, &input);
        let frame = encoded(&s, &keys, &rows, input.len());
        for slice in [1, 2, 3, 7, 23, 64] {
            let (_, k, r) = decode_in(&s, &frame, slice).unwrap();
            assert_eq!((&k, &r), (&keys, &rows), "slice {slice}");
        }
    }

    #[test]
    fn float_keys_are_canonical() {
        let s = schema();
        let (a, _) = batch(
            &s,
            &[(Some(1), Some(-0.0), 1, 1), (Some(1), Some(f64::NAN), 1, 1)],
        );
        let (b, _) = batch(
            &s,
            &[(Some(1), Some(0.0), 1, 1), (Some(1), Some(-f64::NAN), 1, 1)],
        );
        assert_eq!(a, b);
    }

    #[test]
    fn frame_rows_is_the_most_that_fits_the_worst_case() {
        // Huge, distinct values with rare NULLs and empties, different in every aggregate: keys,
        // counts and values stay fixed words, and flags one-byte varints.
        let spec = |kind, agg| AggSpec {
            kind,
            column: 1,
            agg,
        };
        let s = Schema::new(2, 0b10, vec![spec(0, Agg::Count), spec(2, Agg::SumInt)]).unwrap();
        let n = frame_rows(&s);
        let huge = |i: usize, salt: u64| (i as u64 + 1).wrapping_mul(salt) | 1 << 62;
        let (mut keys, mut rows) = (Vec::new(), Vec::new());
        for i in 0..n {
            let (int, float) = (i % 16 != 0, i % 16 != 1);
            let null = u64::from(!int) | u64::from(!float) << 1;
            let float_bits = (i as f64 + 0.5).to_bits();
            keys.extend([
                null,
                huge(i, 3) * u64::from(int),
                float_bits * u64::from(float),
            ]);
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
            rows.extend(row);
        }
        let full = encoded(&s, &keys, &rows, n);
        assert_eq!(decode_all(&s, &full).unwrap().0.rows, n);
        let per_row = 9 * 2 + 8 * (1 + 3) + 2;
        assert!(full.len() <= MAX_FRAME && full.len() + per_row > MAX_FRAME);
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
        let (keys, rows) = batch(&s, &input);
        let frame = encoded(&s, &keys, &rows, input.len());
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
        let (_, k, r) = decode_all(&s, &frame).unwrap();
        assert_eq!((k, r), (keys, rows));
    }

    #[test]
    fn one_row_groups_share_sum_min_and_max() {
        let spec = |kind, agg| AggSpec {
            kind,
            column: 1,
            agg,
        };
        let aggs = [(2, Agg::SumInt), (4, Agg::MinInt), (5, Agg::MaxInt)];
        let s = Schema::new(1, 0, aggs.map(|(k, g)| spec(k, g)).to_vec()).unwrap();
        let (mut keys, mut rows) = (Vec::new(), Vec::new());
        for i in 0..30i64 {
            keys.extend([0, i as u64]);
            let mut row = vec![0; s.row_words()];
            for a in 0..3 {
                let value = i128::from(i * 1_000_003 - 7);
                agg::write_at(s.aggs(), &mut row, a, State::Int { count: 1, value }).unwrap();
            }
            rows.extend(row);
        }
        let frame = encoded(&s, &keys, &rows, 30);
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
        let (_, k, r) = decode_all(&s, &frame).unwrap();
        assert_eq!((k, r), (keys, rows));
    }

    #[test]
    fn every_truncation_is_an_error() {
        let s = schema();
        let (keys, rows) = batch(&s, &[(Some(1), Some(2.0), 3, 4), (None, None, 1, 1)]);
        let frame = encoded(&s, &keys, &rows, 2);
        for len in HEADER_BYTES..frame.len() {
            assert!(
                decode_all(&s, &frame[..len]).is_err(),
                "prefix {len} decoded"
            );
        }
    }

    #[test]
    fn frames_that_do_not_match_the_schema_are_rejected() {
        let s = schema();
        let (keys, rows) = batch(&s, &[(Some(1), Some(2.0), 3, 4)]);
        let frame = encoded(&s, &keys, &rows, 1);
        let other = Schema::new(2, 0b11, s.specs.clone()).unwrap();
        assert_eq!(decode_all(&other, &frame).err(), Some(DecodeError::Schema));

        let mut limited = frame.clone();
        limited[HEADER_BYTES + 6..HEADER_BYTES + 10].copy_from_slice(&10u32.to_le_bytes());
        assert_eq!(
            decode_all(&s, &limited).err(),
            Some(DecodeError::Unsupported)
        );

        // The SUM is integer in the frame but a float aggregate in this schema.
        let mut specs = s.specs.clone();
        specs[1].agg = Agg::SumFloat;
        let floats = Schema::new(2, 0b10, specs).unwrap();
        assert_eq!(decode_all(&floats, &frame).err(), Some(DecodeError::Type));
    }

    /// Offset in `frame` of the first column whose id is `id`.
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
        let (keys, rows) = batch(&s, &[(Some(1), Some(2.0), 3, 4)]);
        let frame = encoded(&s, &keys, &rows, 1);
        assert!(decode_all(&s, &frame).is_ok());

        for flag in [2, 0x80] {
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
        let count = AggSpec {
            kind: 0,
            column: 1,
            agg: Agg::Count,
        };
        assert!(Schema::new(0, 0, vec![]).is_err());
        assert!(Schema::new(1, 0b10, vec![count]).is_err());
        assert!(Schema::new(1, 0, vec![AggSpec { kind: 2, ..count }]).is_err());
        assert!(Schema::new(33, 0, vec![count]).is_err());
    }
}
