//! Reading the interface's structs, whichever library made them: the `unsafe` that a table in
//! memory needs is here. It rests on what the interface has a struct's maker promise, for which
//! whoever hands one over answers (`from_raw`):
//!
//! - One whose `release` is set is live. Until that is called, all that it points to stays where it
//!   is, and as it is.
//! - `children` is to `n_children` pointers and `buffers` to `n_buffers`. Each child is a struct as
//!   live as its parent, and so is a dictionary.
//! - A buffer holds at least the values that the array's offset and length ask for.
//! - Strings end with a zero byte, and metadata is as long as the counts and lengths in it say.
//!
//! What a maker may get wrong without breaking those is checked: a pointer that is null, a count
//! below 0, a buffer that is not aligned.

use std::ffi::{c_char, CStr};
use std::mem::{align_of, size_of};
use std::slice::from_raw_parts;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::tasks::scan::held::{Bits, HeldColumn, HeldValues, Ints, TextBuffers, Texts};

use super::types::{IntKind, Layout, TextKind};
use super::{ArrowArray, ArrowArrayStream, ArrowSchema};

pub(super) fn bad(why: &str) -> WcolError {
    WcolError::new(ErrorClass::BadInput, format!("an Arrow table with {why}"))
}

pub(super) const OFFSETS: &str = "offsets out of order";

impl ArrowArrayStream {
    pub(super) fn schema(&mut self) -> WcolResult<ArrowSchema> {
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
    pub(super) fn next_array(&mut self) -> WcolResult<Option<ArrowArray>> {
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

/// `text`, which the interface has in UTF-8: empty if there is none.
fn utf8(text: Option<&CStr>) -> WcolResult<&str> {
    let text = text.unwrap_or_default().to_str();
    text.map_err(|_| bad("a name or a type that is not UTF-8"))
}

impl ArrowSchema {
    /// Its name: empty if it has none.
    pub(super) fn name(&self) -> WcolResult<&str> {
        // SAFETY: the interface's: null, or a C string that lives as long as this schema.
        utf8(unsafe { c_text(self.name) })
    }

    /// Its type, as the interface writes one.
    pub(super) fn format(&self) -> WcolResult<&str> {
        // SAFETY: as in `name`.
        utf8(unsafe { c_text(self.format) })
    }

    pub(super) fn children(&self) -> WcolResult<Vec<&ArrowSchema>> {
        if self.n_children > 0 && self.children.is_null() {
            return Err(bad("fields it does not have"));
        }
        // SAFETY: `children` is to `n_children` pointers, each to a schema that lives as long as
        // this one.
        let child = |at| unsafe { &**self.children.add(at) };
        Ok((0..self.n_children.max(0) as usize).map(child).collect())
    }

    pub(super) fn dictionary(&self) -> Option<&ArrowSchema> {
        // SAFETY: null, or a schema that lives as long as this one.
        unsafe { self.dictionary.as_ref() }
    }

    /// Whether its metadata names it Arrow's UUID.
    pub(super) fn is_uuid(&self) -> bool {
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
    /// Whether some of its rows are NULL as a whole, where it is a batch.
    pub(super) fn has_null_rows(&self) -> WcolResult<bool> {
        let first = usize::try_from(self.offset).map_err(|_| bad("an offset below 0"))?;
        let rows = usize::try_from(self.length).map_err(|_| bad("a length below 0"))?;
        // SAFETY: they are all its rows.
        let valid = unsafe { self.valid(first, rows)? };
        Ok(valid.is_some_and(|valid| !(0..rows).all(|row| valid.get(row))))
    }

    /// Column `at` of this batch, which lies as `layout` says, over all the batch's rows.
    ///
    /// # Safety
    /// `layout` is that of the column's type: it says how wide the values are, and so how much of
    /// each buffer is read.
    pub(super) unsafe fn column(&self, at: usize, layout: Layout) -> WcolResult<HeldColumn<'_>> {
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
        // SAFETY: the column has the rows from `first`, as was just checked, and they lie as
        // `layout` says, by the caller. A bitmap has a byte for each eight of them.
        let (values, valid) = unsafe {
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
                    // Null, or an array that lives as long as this one.
                    let dictionary = child.dictionary.as_ref();
                    let dictionary =
                        dictionary.ok_or_else(|| bad("keys without their dictionary"))?;
                    let (start, count) = (dictionary.offset, dictionary.length);
                    if start < 0 || count < 0 {
                        return Err(bad("a dictionary of fewer than no entries"));
                    }
                    let (start, count) = (start as usize, count as usize);
                    HeldValues::Keyed {
                        keys: child.ints(first, rows, keys)?,
                        entries: dictionary.texts(start, count, entries)?,
                        valid: dictionary.valid(start, count)?,
                    }
                }
            };
            (values, child.valid(first, rows)?)
        };
        Ok(HeldColumn { values, valid })
    }

    /// `rows` integers from place `first` of its buffer.
    ///
    /// # Safety
    /// They are of its rows, counted from its buffer's start, and of its type.
    unsafe fn ints(&self, first: usize, rows: usize, kind: IntKind) -> WcolResult<Ints<'_>> {
        // SAFETY: the caller's.
        Ok(unsafe {
            match kind {
                IntKind::I8 => Ints::I8(self.buffer(1, first, rows)?),
                IntKind::U8 => Ints::U8(self.buffer(1, first, rows)?),
                IntKind::I16 => Ints::I16(self.buffer(1, first, rows)?),
                IntKind::U16 => Ints::U16(self.buffer(1, first, rows)?),
                IntKind::I32 => Ints::I32(self.buffer(1, first, rows)?),
                IntKind::U32 => Ints::U32(self.buffer(1, first, rows)?),
                IntKind::I64 => Ints::I64(self.buffer(1, first, rows)?),
                IntKind::U64 => Ints::U64(self.buffer(1, first, rows)?),
            }
        })
    }

    /// `rows` texts from place `first` of its buffers.
    ///
    /// # Safety
    /// As for [`Self::ints`].
    unsafe fn texts(&self, first: usize, rows: usize, kind: TextKind) -> WcolResult<Texts<'_>> {
        // SAFETY: the caller's. There is one offset more than there are rows, and the bytes are
        // as many as the last says.
        Ok(unsafe {
            match kind {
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
            }
        })
    }

    /// Which of `rows` rows from place `first` of its buffers have a value: `None` if all do, and
    /// maybe where its maker did not count them.
    ///
    /// # Safety
    /// They are of its rows, counted from its buffers' start.
    unsafe fn valid(&self, first: usize, rows: usize) -> WcolResult<Option<Bits<'_>>> {
        if self.null_count == 0 || self.pointer(0).is_null() {
            return Ok(None);
        }
        // SAFETY: a byte for each eight of the rows, which are the caller's.
        let bytes = unsafe { self.buffer(0, 0, (first + rows).div_ceil(8))? };
        Ok(Some(Bits {
            bytes,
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
    ///
    /// # Safety
    /// The buffer is of `T`s, and the array's type, offset and length ask it for that many.
    unsafe fn buffer<T: Plain>(&self, at: usize, first: usize, len: usize) -> WcolResult<&[T]> {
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
        // SAFETY: the interface gives the buffer at least those values, which are the caller's,
        // unchanged for as long as the array lives; and any bits are a `T`.
        Ok(unsafe { from_raw_parts(values.add(first), len) })
    }
}

/// The buffers of an array of views: those between its views and, in the last, their lengths.
impl TextBuffers for ArrowArray {
    fn buffer(&self, at: usize) -> Option<&[u8]> {
        let last = usize::try_from(self.n_buffers - 1).ok()?;
        let place = at.checked_add(2).filter(|&place| place < last)?;
        // SAFETY: of the arrays that have a fourth buffer all are of views, whose last holds the
        // length of each between.
        unsafe {
            let lengths: &[i64] = self.buffer(last, 0, last - 2).ok()?;
            let length = usize::try_from(lengths[at]).ok()?;
            self.buffer(place, 0, length).ok()
        }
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
