//! An Arrow stream as a table that queries read ([`ArrowTable`]): its arrays are held as their
//! maker made them, and scans read their columns where they lie.

use std::ffi::{c_char, CStr};
use std::mem::{align_of, size_of};
use std::slice::from_raw_parts;

use wcol_data::catalog::{Logical, TimeUnit};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::tasks::scan::held::{
    Bits, HeldColumn, HeldTable, HeldValues, Ints, TextBuffers, Texts,
};
use wcol_parquet::encoding::Physical;
use wcol_parquet::footer_plan::Leaf;
use wcol_plan::plan::held::{Facts, HeldFile, Known};

use super::{ArrowArray, ArrowArrayStream, ArrowSchema, NULLABLE};

/// An Arrow stream's batches, held as a table ([`Tables::with_arrow`](crate::query::Tables)).
pub struct ArrowTable {
    columns: Vec<Column>,
    chunks: Vec<ArrowArray>,
}

/// A column of a table.
enum Column {
    Read {
        leaf: Leaf,
        layout: Layout,
        /// Of the chunks held so far.
        facts: Facts,
    },
    /// Of a type WCOL does not read.
    Unread { name: String, ty: String },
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

/// How a column lies, as [`HeldValues`] has it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Layout {
    Bool,
    Int(IntKind),
    I128,
    F32,
    F64,
    Text(TextKind),
    /// A dictionary's keys and the texts they name.
    Keyed {
        keys: IntKind,
        entries: TextKind,
    },
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum IntKind {
    I8,
    U8,
    I16,
    U16,
    I32,
    U32,
    I64,
    U64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum TextKind {
    Short,
    Long,
    View,
    Fixed(usize),
}

/// A layout, and what planning calls the type of what lies so.
type Typed<T> = (T, Physical, Logical);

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
        if schema.text(schema.format)? != "+s" {
            return Err(bad("a stream of no record batches"));
        }
        let fields = schema.children()?;
        let of = fields.len();
        let columns = fields.into_iter().enumerate().map(|(at, field)| {
            let placed = |why: WcolError| why.context(format!("column {} of {of}", at + 1));
            column(field).map_err(placed)
        });
        Ok(Self {
            columns: columns.collect::<WcolResult<_>>()?,
            chunks: Vec::new(),
        })
    }

    /// Hold `chunk` too, once each of its columns is seen to be what its scans rely on.
    fn add(&mut self, chunk: ArrowArray) -> WcolResult<()> {
        let rows = u32::try_from(chunk.length)
            .map_err(|_| bad("a batch of more than 4,294,967,295 rows"))?;
        if chunk.n_children != self.columns.len() as i64 {
            return Err(bad("a batch without a column for each field"));
        }
        let whole = chunk.valid(chunk.offset, rows as usize)?;
        if whole.is_some_and(|valid| !(0..rows as usize).all(|row| valid.get(row))) {
            return Err(bad("a batch that is NULL in some rows as a whole"));
        }
        for (at, column) in self.columns.iter_mut().enumerate() {
            let Column::Read {
                leaf,
                layout,
                facts,
            } = column
            else {
                continue;
            };
            let known = chunk
                .column(at, *layout)
                .and_then(|column| facts_of(&column, rows as usize));
            // Planning proves from the schema that a column has no NULL, and what runs relies on it.
            let known = known.and_then(|known| match known.nulls && leaf.max_def == 0 {
                true => Err(bad("NULLs in a column that its schema says has none")),
                false => Ok(known),
            });
            let known = known.map_err(|why| why.context(format!("column {}", leaf.name)))?;
            *facts = Facts {
                nulls: facts.nulls | known.nulls,
                bytes: facts.bytes.saturating_add(known.bytes),
                longest: facts.longest.max(known.longest),
                copied: facts.copied | known.copied,
            };
        }
        if rows > 0 {
            self.chunks.push(chunk);
        }
        Ok(())
    }

    pub fn rows(&self) -> u64 {
        self.chunks.iter().map(|chunk| chunk.length as u64).sum()
    }

    /// What planning reads of it, and what its scans do.
    pub(crate) fn into_parts(self) -> (HeldFile, Held) {
        let columns = self.columns.into_iter().map(|column| match column {
            Column::Read {
                leaf,
                layout,
                facts,
            } => ((leaf, Known::Read(facts)), Some(layout)),
            Column::Unread { name, ty } => {
                let leaf = Leaf::flat(&name, Physical::ByteArray, true);
                ((leaf, Known::Unread(ty)), None)
            }
        });
        let (columns, layouts) = columns.unzip();
        // Seen to fit as each was added.
        let rows = self.chunks.iter().map(|chunk| chunk.length as u32);
        let file = HeldFile::new(columns, rows.collect());
        let chunks = self.chunks;
        (file, Held { layouts, chunks })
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

/// What `field` is as a column.
fn column(field: &ArrowSchema) -> WcolResult<Column> {
    let name = field.text(field.name)?;
    let format = field.text(field.format)?;
    let read = match field.dictionary() {
        None => plain(field, format),
        Some(entries) => {
            let entries = texts(entries, entries.text(entries.format)?);
            ints(format).zip(entries).map(|(keys, entries)| {
                let (entries, physical, logical) = entries;
                let keys = keys.0;
                (Layout::Keyed { keys, entries }, physical, logical)
            })
        }
    };
    let Some((layout, physical, logical)) = read else {
        return Ok(Column::Unread {
            name: name.into(),
            ty: type_name(field, format),
        });
    };
    let nullable = field.flags & NULLABLE != 0;
    let leaf = Leaf {
        logical,
        ..Leaf::flat(name, physical, nullable)
    };
    Ok(Column::Read {
        leaf,
        layout,
        facts: Facts::default(),
    })
}

/// What people call the type of `field`, of `format`, which WCOL does not read.
fn type_name(field: &ArrowSchema, format: &str) -> String {
    if field.dictionary().is_some() {
        return "an Arrow dictionary of other than text or bytes".into();
    }
    let (of, parameters) = format.split_once(':').unwrap_or((format, ""));
    let name = match of {
        "n" => "Null",
        "e" => "Float16",
        "d" => match other_width(parameters) {
            Some(width) => return format!("a decimal of {width} bits in Arrow"),
            None => "a decimal of more than 18 digits or of a scale outside them",
        },
        "tdm" => "Date64",
        "tts" => "Time32 in seconds",
        "tDs" | "tDm" | "tDu" | "tDn" => "Duration",
        "tiM" | "tiD" | "tin" => "Interval",
        "+l" | "+L" | "+vl" | "+vL" | "+w" => "a list",
        "+s" => "a struct",
        "+m" => "a map",
        "+ud" | "+us" => "a union",
        "+r" => "run-end encoded",
        _ => return format!("of Arrow's format {format:?}"),
    };
    format!("{name} in Arrow")
}

/// An integer that is only that.
fn ints(format: &str) -> Option<Typed<IntKind>> {
    use Physical::{Int32, Int64};
    let int = |bits, signed| Logical::Integer { bits, signed };
    Some(match format {
        "c" => (IntKind::I8, Int32, int(8, true)),
        "C" => (IntKind::U8, Int32, int(8, false)),
        "s" => (IntKind::I16, Int32, int(16, true)),
        "S" => (IntKind::U16, Int32, int(16, false)),
        "i" => (IntKind::I32, Int32, Logical::None),
        // Widened, as WCOL has no unsigned numbers.
        "I" => (IntKind::U32, Int64, Logical::None),
        "l" => (IntKind::I64, Int64, Logical::None),
        "L" => (IntKind::U64, Int64, Logical::None),
        _ => return None,
    })
}

/// Text or bytes, of `field`'s `format`.
fn texts(field: &ArrowSchema, format: &str) -> Option<Typed<TextKind>> {
    use Physical::{ByteArray, FixedLenByteArray};
    Some(match format {
        "u" => (TextKind::Short, ByteArray, Logical::String),
        "U" => (TextKind::Long, ByteArray, Logical::String),
        "vu" => (TextKind::View, ByteArray, Logical::String),
        "z" => (TextKind::Short, ByteArray, Logical::None),
        "Z" => (TextKind::Long, ByteArray, Logical::None),
        "vz" => (TextKind::View, ByteArray, Logical::None),
        _ => {
            let width: usize = format.strip_prefix("w:")?.parse().ok()?;
            let logical = match width {
                16 if field.is_uuid() => Logical::Uuid,
                1..=0x10_0000 => Logical::None,
                _ => return None,
            };
            (TextKind::Fixed(width), FixedLenByteArray(width), logical)
        }
    })
}

/// A column of `field`, of `format`, which is no dictionary.
fn plain(field: &ArrowSchema, format: &str) -> Option<Typed<Layout>> {
    use Physical::{Boolean, Double, Float, Int32};
    if let Some((kind, physical, logical)) = ints(format) {
        return Some((Layout::Int(kind), physical, logical));
    }
    if let Some((kind, physical, logical)) = texts(field, format) {
        return Some((Layout::Text(kind), physical, logical));
    }
    Some(match format {
        "b" => (Layout::Bool, Boolean, Logical::None),
        "f" => (Layout::F32, Float, Logical::None),
        "g" => (Layout::F64, Double, Logical::None),
        "tdD" => (Layout::Int(IntKind::I32), Int32, Logical::Date),
        _ => return parameterised(format),
    })
}

/// The width that a decimal's `parameters` give, as they say it, if it is another than 128 bits,
/// which is also what Arrow means by none.
fn other_width(parameters: &str) -> Option<&str> {
    let width = parameters.splitn(3, ',').nth(2);
    width.filter(|width| *width != "128")
}

fn parameterised(format: &str) -> Option<Typed<Layout>> {
    use Physical::{Int32, Int64};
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
    let (narrow, wide) = (Layout::Int(IntKind::I32), Layout::Int(IntKind::I64));
    Some(match of {
        "ttm" | "ttu" | "ttn" => {
            let (unit, utc) = (unit(of)?, false);
            let (layout, physical) = match unit {
                TimeUnit::Seconds | TimeUnit::Millis => (narrow, Int32),
                TimeUnit::Micros | TimeUnit::Nanos => (wide, Int64),
            };
            (layout, physical, Logical::Time { unit, utc })
        }
        // A zone says how to show an instant, which its value counts from UTC.
        "tss" | "tsm" | "tsu" | "tsn" => {
            let (unit, utc) = (unit(of)?, !parameters.is_empty());
            (wide, Int64, Logical::Timestamp { unit, utc })
        }
        "d" => {
            if other_width(parameters).is_some() {
                return None;
            }
            let mut digits = parameters.split(',');
            let mut next = || digits.next()?.parse::<u8>().ok();
            // The most digits that 64 bits always hold.
            let precision = next().filter(|precision| *precision <= 18)?;
            let scale = next().filter(|scale| *scale <= precision)?;
            (Layout::I128, Int64, Logical::Decimal { precision, scale })
        }
        _ => return None,
    })
}

const OFFSETS: &str = "offsets out of order";

/// Refuse `texts` unless what scans rely on holds: offsets that never fall, and views within their
/// buffers where `valid` says there is a value.
fn check_texts(texts: Texts<'_>, valid: Option<Bits<'_>>) -> WcolResult<()> {
    let (sound, why) = match texts {
        // The last is the end of `bytes`.
        Texts::Short { offsets, .. } => (offsets.is_sorted(), OFFSETS),
        Texts::Long { offsets, .. } => (offsets.is_sorted(), OFFSETS),
        Texts::Views { views, .. } => {
            let mut held = (0..views.len()).filter(|&at| valid.is_none_or(|valid| valid.get(at)));
            (
                held.all(|at| texts.text(at).is_some()),
                "views past their buffers",
            )
        }
        Texts::Fixed { .. } => return Ok(()),
    };
    sound.then_some(()).ok_or_else(|| bad(why))
}

/// What planning is told of `column`'s `rows` rows, once what its scans rely on is seen to hold.
fn facts_of(column: &HeldColumn<'_>, rows: usize) -> WcolResult<Facts> {
    let mut nulls = column
        .valid
        .is_some_and(|valid| !(0..rows).all(|row| valid.get(row)));
    let width = match column.values {
        HeldValues::Bools(_) | HeldValues::Ints(Ints::I8(_) | Ints::U8(_)) => 1,
        HeldValues::Ints(Ints::I16(_) | Ints::U16(_)) => 2,
        HeldValues::Ints(Ints::I32(_) | Ints::U32(_)) | HeldValues::F32(_) => 4,
        HeldValues::Ints(Ints::I64(_) | Ints::U64(_)) | HeldValues::F64(_) => 8,
        HeldValues::I128(_) => 16,
        HeldValues::Texts(texts) => {
            check_texts(texts, column.valid)?;
            match texts {
                Texts::Short { .. } | Texts::Long { .. } => 4,
                Texts::Views { .. } => 16,
                Texts::Fixed { .. } => 0,
            }
        }
        HeldValues::Keyed {
            keys,
            entries,
            valid,
        } => {
            check_texts(entries, valid)?;
            let count = entries.count();
            for row in (0..rows).filter(|&row| column.is_valid(row)) {
                let key = keys.key(row).filter(|&key| key < count);
                let key = key.ok_or_else(|| bad("keys past their dictionary"))?;
                nulls |= valid.is_some_and(|valid| !valid.get(key));
            }
            4
        }
    };
    let (mut bytes, mut longest) = (0, 0);
    if let Some(texts) = column.texts() {
        for text in (0..rows).filter_map(|row| column.text_of(row)) {
            let length = texts.len_of(text) as u64;
            bytes += length;
            longest = longest.max(length);
        }
    }
    Ok(Facts {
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
        let why = why.and_then(|why| unsafe { c_text(why) });
        let why = why.map_or("it says nothing of why".into(), CStr::to_string_lossy);
        let class = match failed {
            super::EINVAL => ErrorClass::BadInput,
            _ => ErrorClass::Retryable,
        };
        Err(WcolError::new(class, why).context("an Arrow stream failed"))
    }
}

/// The C string at `at`: `None` if it is null.
///
/// # Safety
/// `at` is null or a C string that outlives `'a`.
unsafe fn c_text<'a>(at: *const c_char) -> Option<&'a CStr> {
    // SAFETY: the caller's.
    (!at.is_null()).then(|| unsafe { CStr::from_ptr(at) })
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

    /// One of this schema's own C strings, which the interface has in UTF-8: empty if it is null,
    /// as a name may be.
    fn text(&self, own: *const c_char) -> WcolResult<&str> {
        // SAFETY: its strings live as long as it does.
        let text = unsafe { c_text(own) }.unwrap_or_default();
        text.to_str()
            .map_err(|_| bad("a name or a type that is not UTF-8"))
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
        let (first, rows) = ((first + child.offset) as usize, rows as usize);
        let values = match layout {
            Layout::Bool => HeldValues::Bools(Bits {
                bytes: child.buffer(1, 0, (first + rows).div_ceil(8))?,
                offset: first,
            }),
            Layout::Int(kind) => HeldValues::Ints(child.ints(first, rows, kind)?),
            Layout::I128 => HeldValues::I128(child.buffer(1, first, rows)?),
            Layout::F32 => HeldValues::F32(child.buffer(1, first, rows)?),
            Layout::F64 => HeldValues::F64(child.buffer(1, first, rows)?),
            Layout::Text(kind) => HeldValues::Texts(child.texts(first, rows, kind)?),
            Layout::Keyed { keys, entries } => {
                // SAFETY: null, or an array that lives as long as this one.
                let dictionary = unsafe { child.dictionary.as_ref() };
                let dictionary = dictionary.ok_or_else(|| bad("keys without their dictionary"))?;
                let (start, count) = (dictionary.offset, dictionary.length);
                if start < 0 || count < 0 {
                    return Err(bad("a dictionary of fewer than no entries"));
                }
                HeldValues::Keyed {
                    keys: child.ints(first, rows, keys)?,
                    entries: dictionary.texts(start as usize, count as usize, entries)?,
                    valid: dictionary.valid(start, count as usize)?,
                }
            }
        };
        let valid = child.valid(first as i64, rows)?;
        Ok(HeldColumn { values, valid })
    }

    /// `rows` integers from place `first` of its buffer.
    fn ints(&self, first: usize, rows: usize, kind: IntKind) -> WcolResult<Ints<'_>> {
        Ok(match kind {
            IntKind::I8 => Ints::I8(self.buffer(1, first, rows)?),
            IntKind::U8 => Ints::U8(self.buffer(1, first, rows)?),
            IntKind::I16 => Ints::I16(self.buffer(1, first, rows)?),
            IntKind::U16 => Ints::U16(self.buffer(1, first, rows)?),
            IntKind::I32 => Ints::I32(self.buffer(1, first, rows)?),
            IntKind::U32 => Ints::U32(self.buffer(1, first, rows)?),
            IntKind::I64 => Ints::I64(self.buffer(1, first, rows)?),
            IntKind::U64 => Ints::U64(self.buffer(1, first, rows)?),
        })
    }

    /// `rows` texts from place `first` of its buffers.
    fn texts(&self, first: usize, rows: usize, kind: TextKind) -> WcolResult<Texts<'_>> {
        Ok(match kind {
            TextKind::View => Texts::Views {
                views: self.buffer(1, first, rows)?,
                buffers: self,
            },
            TextKind::Fixed(width) => Texts::Fixed {
                width,
                bytes: self.buffer(1, first * width, rows * width)?,
            },
            // An array of no rows may have no offsets.
            TextKind::Short if rows == 0 => Texts::Short {
                offsets: &[0],
                bytes: &[],
            },
            TextKind::Long if rows == 0 => Texts::Long {
                offsets: &[0],
                bytes: &[],
            },
            TextKind::Short => {
                // Signed: if the last is not below 0, one that is is out of order as unsigned.
                let offsets: &[u32] = self.buffer(1, first, rows + 1)?;
                let end = i32::try_from(offsets[rows]).map_err(|_| bad(OFFSETS))? as usize;
                Texts::Short {
                    offsets,
                    bytes: self.buffer(2, 0, end)?,
                }
            }
            TextKind::Long => {
                let offsets: &[u64] = self.buffer(1, first, rows + 1)?;
                let end = i64::try_from(offsets[rows]).map_err(|_| bad(OFFSETS))? as usize;
                Texts::Long {
                    offsets,
                    bytes: self.buffer(2, 0, end)?,
                }
            }
        })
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

#[cfg(test)]
mod tests;
