//! An Arrow stream as a table that queries read ([`ArrowTable`]): its arrays are held as their
//! maker made them, and scans read their columns where they lie.

use std::ffi::{c_char, CStr};
use std::mem::{align_of, size_of};
use std::slice::from_raw_parts;

use wcol_data::catalog::{Logical, TimeUnit};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::tasks::scan::held::{viewed, Bits, HeldColumn, HeldTable, HeldValues, TextBuffers};
use wcol_parquet::encoding::Physical;
use wcol_parquet::footer_plan::Leaf;
use wcol_plan::plan::held::{HeldFile, HeldValues as Known};

use super::{ArrowArray, ArrowArrayStream, ArrowSchema, NULLABLE};

/// An Arrow stream's batches, held as a table ([`Tables::with_arrow`](crate::query::Tables)).
pub struct ArrowTable {
    pub(crate) file: HeldFile,
    pub(crate) held: Held,
}

/// The arrays of a table, whose columns lie as `layouts` say: `None` of a type WCOL does not read.
pub(crate) struct Held {
    layouts: Vec<Option<Layout>>,
    chunks: Vec<ArrowArray>,
}

impl std::fmt::Debug for Held {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Held({} chunks of {:?})",
            self.chunks.len(),
            self.layouts
        )
    }
}

// SAFETY: the interface has an array's buffers never change until it is released, which is once
// nothing holds the table; until then its threads only read them.
unsafe impl Sync for Held {}

/// How a column's values lie, by its format.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Bool,
    I8,
    U8,
    I16,
    U16,
    I32,
    U32,
    I64,
    U64,
    F32,
    F64,
    I128,
    Text,
    LongText,
    View,
    Fixed(usize),
}

/// How a column lies: its values, or a dictionary's keys and the text they name.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Layout {
    values: Kind,
    entries: Option<Kind>,
}

impl ArrowTable {
    /// Read `stream` to its end. A column of a type WCOL has none for is refused once a query
    /// reads it.
    pub fn read(mut stream: ArrowArrayStream) -> WcolResult<Self> {
        let mut table = Self::empty(&stream.schema()?)?;
        while let Some(chunk) = stream.next_array()? {
            table.add(chunk)?;
        }
        Ok(table)
    }

    /// The table of `chunks`, batches of `schema`, otherwise as [`Self::read`]'s.
    ///
    /// # Safety
    /// Each of `chunks` is a batch whose columns are of the types that `schema` gives.
    pub unsafe fn of_batches(
        schema: &ArrowSchema,
        chunks: impl IntoIterator<Item = WcolResult<ArrowArray>>,
    ) -> WcolResult<Self> {
        let mut table = Self::empty(schema)?;
        for chunk in chunks {
            table.add(chunk?)?;
        }
        Ok(table)
    }

    fn empty(schema: &ArrowSchema) -> WcolResult<Self> {
        if schema.text(schema.format) != "+s" {
            return Err(bad("a stream of no record batches"));
        }
        let fields = schema.children()?;
        let (leaves, layouts): (Vec<Leaf>, Vec<_>) =
            fields.iter().map(|field| column(field)).unzip();
        Ok(Self {
            file: HeldFile {
                columns: vec![Known::default(); leaves.len()],
                leaves,
                chunks: Vec::new(),
            },
            held: Held {
                layouts,
                chunks: Vec::new(),
            },
        })
    }

    /// Hold `chunk` too, once each of its columns is seen to be what its scans rely on.
    fn add(&mut self, chunk: ArrowArray) -> WcolResult<()> {
        let rows = u32::try_from(chunk.length)
            .map_err(|_| bad("a batch of more than 4,294,967,295 rows"))?;
        if chunk.n_children != self.held.layouts.len() as i64 {
            return Err(bad("a batch without a column for each field"));
        }
        let whole = chunk.valid(chunk.offset, rows as usize)?;
        if whole.is_some_and(|valid| !(0..rows as usize).all(|row| valid.get(row))) {
            return Err(bad("a batch that is NULL in some rows as a whole"));
        }
        let HeldFile {
            leaves, columns, ..
        } = &mut self.file;
        let columns = leaves.iter().zip(columns).zip(&self.held.layouts);
        for (at, ((leaf, all), layout)) in columns.enumerate() {
            let Some(layout) = layout else { continue };
            let known =
                (chunk.column(at, *layout)).and_then(|column| known(&column, rows as usize));
            // Planning proves from the schema that a column has no NULL, and what runs relies on it.
            let known = known.and_then(|known| match known.nulls && leaf.max_def == 0 {
                true => Err(bad("NULLs in a column that its schema says has none")),
                false => Ok(known),
            });
            let known = known.map_err(|why| why.context(format!("column {}", leaf.name)))?;
            all.nulls |= known.nulls;
            all.bytes = all.bytes.saturating_add(known.bytes);
            all.longest = all.longest.max(known.longest);
            all.copied |= known.copied;
        }
        if rows > 0 {
            self.file.chunks.push(rows);
            self.held.chunks.push(chunk);
        }
        Ok(())
    }

    pub fn rows(&self) -> u64 {
        self.file.rows()
    }
}

impl HeldTable for Held {
    fn column(&self, chunk: u32, column: u32) -> HeldColumn<'_> {
        let read = || {
            let layout = (*self.layouts.get(column as usize)?)?;
            self.chunks[chunk as usize]
                .column(column as usize, layout)
                .ok()
        };
        // Each column of each chunk was made once before, as the table was.
        read().expect("a column that was read as its table was made")
    }
}

fn bad(why: &str) -> WcolError {
    WcolError::new(ErrorClass::BadInput, format!("an Arrow table with {why}"))
}

/// What `field` is as a column, and how it lies, if WCOL reads it.
fn column(field: &ArrowSchema) -> (Leaf, Option<Layout>) {
    let format = field.text(field.format);
    let read = match field.dictionary() {
        None => plain(format).map(|(values, physical, logical)| {
            let uuid = values == Kind::Fixed(16) && field.is_uuid();
            let logical = if uuid { Logical::Uuid } else { logical };
            let entries = None;
            (Layout { values, entries }, physical, logical)
        }),
        Some(entries) => keyed(format, entries.text(entries.format)),
    };
    let (layout, physical, logical) = match read {
        Some((layout, physical, logical)) => (Some(layout), physical, logical),
        // Refused as a Parquet column of a type WCOL does not know is, if a query reads it.
        None => (None, Physical::ByteArray, Logical::Other(0)),
    };
    let nullable = field.flags & NULLABLE != 0;
    let leaf = Leaf {
        logical,
        ..Leaf::flat(field.text(field.name), physical, nullable)
    };
    (leaf, layout)
}

/// A column of `format` that is no dictionary's.
fn plain(format: &str) -> Option<(Kind, Physical, Logical)> {
    use Physical::{Boolean, ByteArray, Double, Float, Int32, Int64};
    let int = |bits, signed| Logical::Integer { bits, signed };
    Some(match format {
        "b" => (Kind::Bool, Boolean, Logical::None),
        "c" => (Kind::I8, Int32, int(8, true)),
        "C" => (Kind::U8, Int32, int(8, false)),
        "s" => (Kind::I16, Int32, int(16, true)),
        "S" => (Kind::U16, Int32, int(16, false)),
        "i" => (Kind::I32, Int32, Logical::None),
        // Widened, as WCOL has no unsigned numbers.
        "I" => (Kind::U32, Int64, Logical::None),
        "l" => (Kind::I64, Int64, Logical::None),
        "L" => (Kind::U64, Int64, Logical::None),
        "f" => (Kind::F32, Float, Logical::None),
        "g" => (Kind::F64, Double, Logical::None),
        "u" => (Kind::Text, ByteArray, Logical::String),
        "U" => (Kind::LongText, ByteArray, Logical::String),
        "vu" => (Kind::View, ByteArray, Logical::String),
        "vz" => (Kind::View, ByteArray, Logical::None),
        "z" => (Kind::Text, ByteArray, Logical::None),
        "Z" => (Kind::LongText, ByteArray, Logical::None),
        "tdD" => (Kind::I32, Int32, Logical::Date),
        _ => return parameterised(format),
    })
}

fn parameterised(format: &str) -> Option<(Kind, Physical, Logical)> {
    use Physical::{FixedLenByteArray, Int32, Int64};
    let (of, parameters) = format.split_once(':').unwrap_or((format, ""));
    let unit = |of: &str| {
        Some(match of.as_bytes().last()? {
            b's' => TimeUnit::Seconds,
            b'm' => TimeUnit::Millis,
            b'u' => TimeUnit::Micros,
            b'n' => TimeUnit::Nanos,
            _ => return None,
        })
    };
    Some(match of {
        "ttm" | "ttu" | "ttn" => {
            let (unit, utc) = (unit(of)?, false);
            let (kind, physical) = match unit {
                TimeUnit::Seconds | TimeUnit::Millis => (Kind::I32, Int32),
                TimeUnit::Micros | TimeUnit::Nanos => (Kind::I64, Int64),
            };
            (kind, physical, Logical::Time { unit, utc })
        }
        // A zone says how to show an instant, which its value counts from UTC.
        "tss" | "tsm" | "tsu" | "tsn" => {
            let (unit, utc) = (unit(of)?, !parameters.is_empty());
            (Kind::I64, Int64, Logical::Timestamp { unit, utc })
        }
        "w" => {
            let width: usize = parameters
                .parse()
                .ok()
                .filter(|width| (1..=1 << 20).contains(width))?;
            (Kind::Fixed(width), FixedLenByteArray(width), Logical::None)
        }
        "d" => {
            let mut parameters = parameters.split(',');
            let mut next = || parameters.next()?.parse::<u8>().ok();
            // The most digits that 64 bits always hold.
            let precision = next().filter(|precision| *precision <= 18)?;
            let scale = next().filter(|scale| *scale <= precision)?;
            if next().unwrap_or(128) != 128 {
                return None;
            }
            (Kind::I128, Int64, Logical::Decimal { precision, scale })
        }
        _ => return None,
    })
}

/// A column of keys of `format`, each an entry of a dictionary of `entries`.
fn keyed(format: &str, entries: &str) -> Option<(Layout, Physical, Logical)> {
    use Kind::{LongText, Text, View, I16, I32, I64, I8, U16, U32, U64, U8};
    let (values, _, Logical::None | Logical::Integer { .. }) = plain(format)? else {
        return None;
    };
    let (kind, physical, logical) = plain(entries)?;
    let read = matches!(values, I8 | U8 | I16 | U16 | I32 | U32 | I64 | U64)
        && matches!(kind, Text | LongText | View);
    let layout = Layout {
        values,
        entries: Some(kind),
    };
    read.then_some((layout, physical, logical))
}

/// What planning is told of `column`'s `rows` rows, once what its scans rely on is seen to hold:
/// offsets that never fall, views within their buffers, and keys within their dictionary.
fn known(column: &HeldColumn<'_>, rows: usize) -> WcolResult<Known> {
    let within = |column: &HeldColumn<'_>| match &column.values {
        HeldValues::Text { offsets, bytes } => {
            offsets.is_sorted()
                && offsets
                    .last()
                    .is_none_or(|end| *end as usize <= bytes.len())
        }
        HeldValues::LongText { offsets, bytes } => {
            offsets.is_sorted() && offsets.last().is_none_or(|end| *end <= bytes.len() as u64)
        }
        HeldValues::Views { views, buffers } => (0..views.len())
            .filter(|&row| column.is_valid(row))
            .all(|row| viewed(&views[row], *buffers).is_some()),
        HeldValues::Bools(_)
        | HeldValues::I8(_)
        | HeldValues::U8(_)
        | HeldValues::I16(_)
        | HeldValues::U16(_)
        | HeldValues::I32(_)
        | HeldValues::U32(_)
        | HeldValues::I64(_)
        | HeldValues::U64(_)
        | HeldValues::I128(_)
        | HeldValues::F32(_)
        | HeldValues::F64(_)
        | HeldValues::Fixed { .. }
        | HeldValues::Keyed { .. } => true,
    };
    let mut nulls = column
        .valid
        .is_some_and(|valid| !(0..rows).all(|row| valid.get(row)));
    let width = match &column.values {
        HeldValues::Keyed { keys, entries } => {
            let len = match &entries.values {
                HeldValues::Text { offsets, .. } => offsets.len() - 1,
                HeldValues::LongText { offsets, .. } => offsets.len() - 1,
                HeldValues::Views { views, .. } => views.len(),
                HeldValues::Bools(_)
                | HeldValues::I8(_)
                | HeldValues::U8(_)
                | HeldValues::I16(_)
                | HeldValues::U16(_)
                | HeldValues::I32(_)
                | HeldValues::U32(_)
                | HeldValues::I64(_)
                | HeldValues::U64(_)
                | HeldValues::I128(_)
                | HeldValues::F32(_)
                | HeldValues::F64(_)
                | HeldValues::Fixed { .. }
                | HeldValues::Keyed { .. } => 0,
            };
            let mut known = within(entries);
            for row in (0..rows).filter(|&row| column.is_valid(row)) {
                match keys.key(row).filter(|&key| key < len) {
                    Some(key) => nulls |= !entries.is_valid(key),
                    None => known = false,
                }
            }
            if !known {
                return Err(bad("keys past their dictionary"));
            }
            4
        }
        HeldValues::Text { .. } | HeldValues::LongText { .. } => {
            if !within(column) {
                return Err(bad("offsets out of order"));
            }
            4
        }
        HeldValues::Views { .. } => {
            if !within(column) {
                return Err(bad("views past their buffers"));
            }
            16
        }
        HeldValues::Fixed { .. } => 0,
        HeldValues::Bools(_) | HeldValues::I8(_) | HeldValues::U8(_) => 1,
        HeldValues::I16(_) | HeldValues::U16(_) => 2,
        HeldValues::I32(_) | HeldValues::U32(_) | HeldValues::F32(_) => 4,
        HeldValues::I64(_) | HeldValues::U64(_) | HeldValues::F64(_) => 8,
        HeldValues::I128(_) => 16,
    };
    let lengths = (0..rows).map(|row| column.text(row).len() as u64);
    let (bytes, longest) = lengths.fold((0, 0), |(sum, longest): (u64, u64), length| {
        (sum + length, longest.max(length))
    });
    Ok(Known {
        nulls,
        bytes: bytes + (rows * width) as u64,
        longest,
        copied: column.is_copied(),
    })
}

impl ArrowArrayStream {
    fn schema(&mut self) -> WcolResult<ArrowSchema> {
        let get = self
            .get_schema
            .ok_or_else(|| bad("a stream already read"))?;
        let mut schema = ArrowSchema::NONE;
        // SAFETY: the stream is live, as one that is not has no `get_schema`, and `schema` is a
        // place with nothing live in it.
        let failed = unsafe { get(self, &mut schema) };
        self.checked(failed)?;
        Ok(schema)
    }

    /// The next array, until the stream ends.
    fn next_array(&mut self) -> WcolResult<Option<ArrowArray>> {
        let get = self.get_next.ok_or_else(|| bad("a stream already read"))?;
        let mut array = ArrowArray::NONE;
        // SAFETY: as in `schema`.
        let failed = unsafe { get(self, &mut array) };
        self.checked(failed)?;
        Ok(array.release.is_some().then_some(array))
    }

    /// An error, if the stream's last call `failed`, with what the stream says of it.
    fn checked(&mut self, failed: std::ffi::c_int) -> WcolResult<()> {
        if failed == 0 {
            return Ok(());
        }
        // SAFETY: the stream is live, and its last call failed, as this function asks.
        let why = self.get_last_error.map(|get| unsafe { get(self) });
        // SAFETY: null, or a C string that stays until the stream's next call.
        let why = why.and_then(|why| unsafe { text(why) });
        let why = why.unwrap_or("it says nothing of why").to_string();
        let class = match failed {
            super::EINVAL => ErrorClass::BadInput,
            _ => ErrorClass::Retryable,
        };
        Err(WcolError::new(class, why).context("an Arrow stream failed"))
    }
}

/// The C string at `at`: `None` if it is null, or not UTF-8.
///
/// # Safety
/// `at` is null or a C string that outlives `'a`.
unsafe fn text<'a>(at: *const c_char) -> Option<&'a str> {
    // SAFETY: the caller's.
    (!at.is_null())
        .then(|| unsafe { CStr::from_ptr(at) })?
        .to_str()
        .ok()
}

impl ArrowSchema {
    pub(super) const NONE: Self = Self {
        format: std::ptr::null(),
        name: std::ptr::null(),
        metadata: std::ptr::null(),
        flags: 0,
        n_children: 0,
        children: std::ptr::null_mut(),
        dictionary: std::ptr::null_mut(),
        release: None,
        private_data: std::ptr::null_mut(),
    };

    /// One of this schema's own C strings.
    fn text(&self, own: *const c_char) -> &str {
        // SAFETY: its strings live as long as it does.
        unsafe { text(own) }.unwrap_or("")
    }

    fn children(&self) -> WcolResult<Vec<&ArrowSchema>> {
        if self.n_children > 0 && self.children.is_null() {
            return Err(bad("fields it does not have"));
        }
        // SAFETY: `children` is to `n_children` pointers, each to a schema that lives as long as
        // this one.
        let child = |at| unsafe { &**self.children.add(at) };
        Ok((0..self.n_children.max(0) as usize).map(child).collect())
    }

    fn dictionary(&self) -> Option<&ArrowSchema> {
        // SAFETY: null, or a schema that lives as long as this one.
        unsafe { self.dictionary.as_ref() }
    }

    /// Whether its metadata names it Arrow's UUID.
    fn is_uuid(&self) -> bool {
        if self.metadata.is_null() {
            return false;
        }
        let mut at = self.metadata.cast::<u8>();
        let mut take = |len: usize| {
            // SAFETY: the interface lays metadata out as counts and lengths, each before what it
            // counts, and this reads no more than they say.
            let bytes = unsafe { from_raw_parts(at, len) };
            // SAFETY: as above: at most one past the last of them.
            at = unsafe { at.add(len) };
            bytes
        };
        let count = |bytes: &[u8]| {
            let count = bytes.try_into().map_or(0, i32::from_ne_bytes);
            count.max(0) as usize
        };
        let mut found = false;
        for _ in 0..count(take(size_of::<i32>())) {
            let len = count(take(size_of::<i32>()));
            let named = take(len) == b"ARROW:extension:name";
            let len = count(take(size_of::<i32>()));
            found |= take(len) == b"arrow.uuid" && named;
        }
        found
    }
}

impl ArrowArray {
    /// Column `at` of this batch, which lies as `layout` says, over all the batch's rows.
    fn column(&self, at: usize, layout: Layout) -> WcolResult<HeldColumn<'_>> {
        if at as i64 >= self.n_children || self.children.is_null() {
            return Err(bad("a column it does not have"));
        }
        // SAFETY: `children` is to `n_children` pointers, each to an array that lives as long as
        // this one.
        let child = unsafe { &**self.children.add(at) };
        let (first, rows) = (self.offset, self.length);
        if first < 0 || rows < 0 || child.offset < 0 || child.length < first.saturating_add(rows) {
            return Err(bad("a column shorter than its batch"));
        }
        let keys = child.values(first as usize, rows as usize, layout.values)?;
        let Some(kind) = layout.entries else {
            return Ok(keys);
        };
        // SAFETY: null, or an array that lives as long as this one.
        let entries = unsafe { child.dictionary.as_ref() };
        let entries = entries.ok_or_else(|| bad("keys without their dictionary"))?;
        if entries.offset < 0 || entries.length < 0 {
            return Err(bad("a dictionary of fewer than no entries"));
        }
        Ok(HeldColumn {
            values: HeldValues::Keyed {
                keys: Box::new(keys.values),
                entries: Box::new(entries.values(0, entries.length as usize, kind)?),
            },
            valid: keys.valid,
        })
    }

    /// Its `rows` rows from `first`, of `kind`.
    fn values(&self, first: usize, rows: usize, kind: Kind) -> WcolResult<HeldColumn<'_>> {
        let first = first + self.offset as usize;
        let values = match kind {
            Kind::Bool => HeldValues::Bools(Bits {
                bytes: self.buffer(1, 0, (first + rows).div_ceil(8))?,
                offset: first,
            }),
            Kind::I8 => HeldValues::I8(self.buffer(1, first, rows)?),
            Kind::U8 => HeldValues::U8(self.buffer(1, first, rows)?),
            Kind::I16 => HeldValues::I16(self.buffer(1, first, rows)?),
            Kind::U16 => HeldValues::U16(self.buffer(1, first, rows)?),
            Kind::I32 => HeldValues::I32(self.buffer(1, first, rows)?),
            Kind::U32 => HeldValues::U32(self.buffer(1, first, rows)?),
            Kind::I64 => HeldValues::I64(self.buffer(1, first, rows)?),
            Kind::U64 => HeldValues::U64(self.buffer(1, first, rows)?),
            Kind::F32 => HeldValues::F32(self.buffer(1, first, rows)?),
            Kind::F64 => HeldValues::F64(self.buffer(1, first, rows)?),
            Kind::I128 => HeldValues::I128(self.buffer(1, first, rows)?),
            Kind::View => HeldValues::Views {
                views: self.buffer(1, first, rows)?,
                buffers: self,
            },
            Kind::Fixed(width) => HeldValues::Fixed {
                width,
                bytes: self.buffer(1, first * width, rows * width)?,
            },
            // An array of no rows may have no offsets.
            Kind::Text if rows == 0 => HeldValues::Text {
                offsets: &[0],
                bytes: &[],
            },
            Kind::LongText if rows == 0 => HeldValues::LongText {
                offsets: &[0],
                bytes: &[],
            },
            Kind::Text => {
                // Signed, and never below 0: below 0, they are out of order as unsigned.
                let offsets: &[u32] = self.buffer(1, first, rows + 1)?;
                let end = offsets[rows] as usize;
                HeldValues::Text {
                    offsets,
                    bytes: self.buffer(2, 0, end)?,
                }
            }
            Kind::LongText => {
                let offsets: &[u64] = self.buffer(1, first, rows + 1)?;
                let end = usize::try_from(offsets[rows]).map_err(|_| bad("offsets too large"))?;
                HeldValues::LongText {
                    offsets,
                    bytes: self.buffer(2, 0, end)?,
                }
            }
        };
        let valid = self.valid(first as i64, rows)?;
        Ok(HeldColumn { values, valid })
    }

    /// Which of `rows` rows from place `first` of its buffers have a value: `None` if all do, and
    /// maybe where its maker did not count them.
    fn valid(&self, first: i64, rows: usize) -> WcolResult<Option<Bits<'_>>> {
        let first = usize::try_from(first).map_err(|_| bad("an offset below 0"))?;
        if self.null_count == 0 || self.pointer(0).is_null() {
            return Ok(None);
        }
        Ok(Some(Bits {
            bytes: self.buffer(0, 0, (first + rows).div_ceil(8))?,
            offset: first,
        }))
    }

    /// Where buffer `at` is: null if it has none.
    fn pointer(&self, at: usize) -> *const std::ffi::c_void {
        if at as i64 >= self.n_buffers || self.buffers.is_null() {
            return std::ptr::null();
        }
        // SAFETY: `buffers` is to `n_buffers` pointers.
        unsafe { *self.buffers.add(at) }
    }

    /// `len` values of buffer `at`, from its value `first`.
    fn buffer<T: Plain>(&self, at: usize, first: usize, len: usize) -> WcolResult<&[T]> {
        if len == 0 {
            return Ok(&[]);
        }
        let values = self.pointer(at).cast::<T>();
        if values.is_null() {
            return Err(bad("a buffer it does not have"));
        }
        if values.addr() % align_of::<T>() != 0 {
            return Err(bad("a buffer that is not aligned to its values"));
        }
        // SAFETY: the interface gives the buffer at least the values that the array's offset and
        // length ask for, which its callers ask for no more than, unchanged for as long as the
        // array lives; and any bits are a `T`.
        Ok(unsafe { from_raw_parts(values.add(first), len) })
    }
}

/// The buffers of an array of views: those between its views and, in the last, their lengths.
impl TextBuffers for ArrowArray {
    fn buffer(&self, at: usize) -> Option<&[u8]> {
        let last = usize::try_from(self.n_buffers - 1).ok()?;
        let place = at.checked_add(2).filter(|&place| place < last)?;
        let lengths: &[i64] = self.buffer(last, 0, last - 2).ok()?;
        self.buffer(place, 0, usize::try_from(lengths[at]).ok()?)
            .ok()
    }
}

impl std::fmt::Debug for ArrowArray {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ArrowArray({} rows in {} buffers)",
            self.length, self.n_buffers
        )
    }
}

/// Types of which any bits are a value.
trait Plain: Copy {}
impl Plain for i8 {}
impl Plain for u8 {}
impl Plain for i16 {}
impl Plain for u16 {}
impl Plain for i32 {}
impl Plain for u32 {}
impl Plain for i64 {}
impl Plain for u64 {}
impl Plain for f32 {}
impl Plain for f64 {}
impl Plain for [u8; 16] {}
