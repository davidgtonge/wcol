//! An answer, or a table a query reads ([`ArrowTable`]), through [Arrow's C interface](https://arrow.apache.org/docs/format/CDataInterface.html),
//! which every version of every Arrow library reads (`docs/arrow.md`). It is five structs of plain
//! fields, so it takes no Arrow crate. The types follow from the columns' ([`ResultType`]), never
//! from the rows. Vectors that are already as Arrow has them are lent as they are: 64-bit numbers,
//! and text with its offsets. NULLs, a byte a row, are packed to bits.
//!
//! Who frees what is the interface's rule: a struct whose `release` is set is live, and whoever
//! holds it calls that once. Dropping one of these does.

#![expect(
    unsafe_code,
    reason = "structs that another library reads and frees through pointers"
)]

use std::ffi::{c_char, c_int, c_void, CString};
use std::ptr::{null, null_mut};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use wcol_data::catalog::TimeUnit;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{holds_null, FloatVec, IntVec, OwnedColumn, OwnedData};
use wcol_plan::plan::ResultType;

use crate::answer::Answer;
use crate::query::{Batch, Column, Query};
use wcol_host::run_native::Threads;

mod reader;
mod table;
mod types;

pub use table::ArrowTable;

/// `ARROW_FLAG_NULLABLE`.
const NULLABLE: i64 = 2;
/// The `errno` values a stream's reader is given: the message says the rest.
const EINVAL: c_int = 22;
const EIO: c_int = 5;

/// Arrow's `ArrowSchema`: a type, its name and its children's.
#[repr(C)]
pub struct ArrowSchema {
    format: *const c_char,
    name: *const c_char,
    metadata: *const c_char,
    flags: i64,
    n_children: i64,
    children: *mut *mut ArrowSchema,
    dictionary: *mut ArrowSchema,
    release: Option<unsafe extern "C" fn(*mut ArrowSchema)>,
    private_data: *mut c_void,
}

/// Arrow's `ArrowArray`: a column's buffers, or the columns of a batch.
#[repr(C)]
pub struct ArrowArray {
    length: i64,
    null_count: i64,
    offset: i64,
    n_buffers: i64,
    n_children: i64,
    buffers: *mut *const c_void,
    children: *mut *mut ArrowArray,
    dictionary: *mut ArrowArray,
    release: Option<unsafe extern "C" fn(*mut ArrowArray)>,
    private_data: *mut c_void,
}

/// Arrow's `ArrowArrayStream`: an answer's schema, then its batches. To read one, give a pointer to
/// it to any Arrow library, which takes it over.
#[repr(C)]
pub struct ArrowArrayStream {
    get_schema: Option<unsafe extern "C" fn(*mut ArrowArrayStream, *mut ArrowSchema) -> c_int>,
    get_next: Option<unsafe extern "C" fn(*mut ArrowArrayStream, *mut ArrowArray) -> c_int>,
    get_last_error: Option<unsafe extern "C" fn(*mut ArrowArrayStream) -> *const c_char>,
    release: Option<unsafe extern "C" fn(*mut ArrowArrayStream)>,
    private_data: *mut c_void,
}

// SAFETY: what each points to is its own: made by this module of vectors and an `Answer`, which may
// all move between threads, or taken over by `from_raw`, whose caller says as much of it.
unsafe impl Send for ArrowSchema {}
// SAFETY: as above.
unsafe impl Send for ArrowArray {}
// SAFETY: as above.
unsafe impl Send for ArrowArrayStream {}
// SAFETY: the interface has what an array points to never change until it is released, which takes
// it whole, so threads that share one only read.
unsafe impl Sync for ArrowArray {}

/// Drop `$struct` by its own `release`, if it is still live.
macro_rules! released_once {
    ($struct:ty) => {
        impl Drop for $struct {
            fn drop(&mut self) {
                if let Some(release) = self.release {
                    // SAFETY: it is live, so `release` has not run, and it is this struct's.
                    unsafe { release(self) }
                }
            }
        }
    };
}
released_once!(ArrowSchema);
released_once!(ArrowArray);
released_once!(ArrowArrayStream);

/// Take `$struct` over from any library's of the same name.
macro_rules! taken_over {
    ($struct:ty) => {
        impl $struct {
            /// Take over what `from`, any library's struct of this name, holds: it is left as one
            /// that was released.
            ///
            /// # Safety
            /// `from` points to one that is live, or released, and that keeps to Arrow's C
            /// interface, as does all it gives; it may be used and released on another thread;
            /// and nothing else uses it.
            pub unsafe fn from_raw(from: *mut c_void) -> Self {
                // SAFETY: the caller's. The interface lets a struct move if its old place is
                // marked released, as this does.
                let taken = unsafe { from.cast::<Self>().replace(Self::NONE) };
                match taken.release {
                    Some(_) => taken,
                    // What else a released one holds may be anything.
                    None => Self::NONE,
                }
            }
        }
    };
}
taken_over!(ArrowSchema);
taken_over!(ArrowArray);
taken_over!(ArrowArrayStream);

impl Query {
    /// Its answer as an Arrow stream, otherwise as [`Query::answer`]'s.
    pub fn arrow_stream(
        self,
        threads: Threads,
        stop: Arc<AtomicBool>,
    ) -> WcolResult<ArrowArrayStream> {
        let answer = self.answer(threads, stop, ArrowArray::of_batch)?;
        // Now, so that a column Arrow cannot name is refused before the answer is read.
        ArrowSchema::of(answer.columns())?;
        let owner = StreamOwner {
            answer,
            failure: None,
        };
        Ok(ArrowArrayStream {
            get_schema: Some(stream_schema),
            get_next: Some(stream_next),
            get_last_error: Some(stream_failure),
            release: Some(release_stream),
            private_data: Box::into_raw(Box::new(owner)).cast(),
        })
    }
}

impl ArrowArrayStream {
    /// One that is not live.
    const NONE: Self = Self {
        get_schema: None,
        get_next: None,
        get_last_error: None,
        release: None,
        private_data: null_mut(),
    };
}

/// What a stream's `private_data` is.
struct StreamOwner {
    answer: Answer<ArrowArray>,
    /// What the last call failed of.
    failure: Option<CString>,
}

impl StreamOwner {
    /// Put what `made` is in `out`, or keep why there is none for `get_last_error`.
    ///
    /// # Safety
    /// `out` is a place for a `T`, with nothing live in it.
    unsafe fn give<T>(&mut self, made: WcolResult<T>, out: *mut T) -> c_int {
        match made {
            Ok(made) => {
                self.failure = None;
                // SAFETY: the caller's. What was there is not live, so it is not dropped.
                unsafe { out.write(made) };
                0
            }
            Err(why) => {
                self.failure = CString::new(why.as_str().replace('\0', " ")).ok();
                match why.class() {
                    ErrorClass::Refused | ErrorClass::BadInput => EINVAL,
                    ErrorClass::Retryable | ErrorClass::Bug => EIO,
                }
            }
        }
    }
}

/// # Safety
/// `stream` is live and of [`Query::arrow_stream`], and nothing else uses it during the call.
unsafe fn owner<'a>(stream: *mut ArrowArrayStream) -> &'a mut StreamOwner {
    // SAFETY: the caller's: `private_data` is then the box it made.
    unsafe { &mut *(*stream).private_data.cast::<StreamOwner>() }
}

unsafe extern "C" fn stream_schema(stream: *mut ArrowArrayStream, out: *mut ArrowSchema) -> c_int {
    // SAFETY: the interface's: `stream` is live and used by one caller, and `out` a free place.
    unsafe {
        let owner = owner(stream);
        let schema = ArrowSchema::of(owner.answer.columns());
        owner.give(schema, out)
    }
}

unsafe extern "C" fn stream_next(stream: *mut ArrowArrayStream, out: *mut ArrowArray) -> c_int {
    // SAFETY: as for `stream_schema`.
    unsafe {
        let owner = owner(stream);
        // One that is not live is the answer's end.
        let next = owner.answer.next().transpose();
        owner.give(next.map(|next| next.unwrap_or(ArrowArray::NONE)), out)
    }
}

unsafe extern "C" fn stream_failure(stream: *mut ArrowArrayStream) -> *const c_char {
    // SAFETY: as for `stream_schema`. The text stays until the stream's next call, as it is to.
    let failure = unsafe { &owner(stream).failure };
    failure.as_ref().map_or(null(), |why| why.as_ptr())
}

unsafe extern "C" fn release_stream(stream: *mut ArrowArrayStream) {
    // SAFETY: the interface's: `stream` is live, so its box is still there, and no one uses it.
    unsafe {
        drop(Box::from_raw((*stream).private_data.cast::<StreamOwner>()));
        (*stream).release = None;
    }
}

/// The children of a struct, each in a box of its own, which their pointers are to.
struct Children<T>(Vec<*mut T>);

impl<T> Children<T> {
    fn new(children: Vec<T>) -> Self {
        let boxed = children
            .into_iter()
            .map(|child| Box::into_raw(Box::new(child)));
        Self(boxed.collect())
    }
}

impl<T> Drop for Children<T> {
    fn drop(&mut self) {
        for child in &self.0 {
            // SAFETY: `new` made it of a box, and this is the one place that frees it. If its
            // reader took it, it left one that is not live, which drops as nothing.
            drop(unsafe { Box::from_raw(*child) });
        }
    }
}

/// What a schema's `private_data` is: what its pointers are to.
struct SchemaOwner {
    format: CString,
    name: CString,
    metadata: Option<Vec<u8>>,
    children: Children<ArrowSchema>,
}

impl ArrowSchema {
    /// A batch of `columns`, as Arrow has one: a struct with a field for each.
    pub fn of(columns: &[Column]) -> WcolResult<Self> {
        let fields = columns.iter().map(Self::field);
        let children = Children::new(fields.collect::<WcolResult<_>>()?);
        Ok(Self::new(
            0,
            SchemaOwner {
                format: c"+s".into(),
                name: c"".into(),
                metadata: None,
                children,
            },
        ))
    }

    /// Any column may hold NULL.
    fn field(column: &Column) -> WcolResult<Self> {
        let name = CString::new(column.name.as_str()).map_err(|_| {
            let why = "Arrow's C interface has no name with a zero byte in it";
            WcolError::new(ErrorClass::Refused, why)
        })?;
        let uuid = matches!(column.ty, ResultType::Uuid);
        Ok(Self::new(
            NULLABLE,
            SchemaOwner {
                format: format(column.ty),
                name,
                metadata: uuid.then(|| metadata("ARROW:extension:name", "arrow.uuid")),
                children: Children::new(Vec::new()),
            },
        ))
    }

    fn new(flags: i64, owner: SchemaOwner) -> Self {
        let owner = Box::into_raw(Box::new(owner));
        // SAFETY: the box just made, which stays where it is until `release_schema`.
        let held = unsafe { &mut *owner };
        let metadata = held.metadata.as_ref();
        Self {
            format: held.format.as_ptr(),
            name: held.name.as_ptr(),
            metadata: metadata.map_or(null(), |metadata| metadata.as_ptr().cast()),
            flags,
            n_children: held.children.0.len() as i64,
            children: held.children.0.as_mut_ptr(),
            dictionary: null_mut(),
            release: Some(release_schema),
            private_data: owner.cast(),
        }
    }
}

unsafe extern "C" fn release_schema(schema: *mut ArrowSchema) {
    // SAFETY: the interface's: `schema` is live, so its box is still there.
    unsafe {
        drop(Box::from_raw((*schema).private_data.cast::<SchemaOwner>()));
        (*schema).release = None;
    }
}

/// The interface's name for the type a column of `ty` has.
fn format(ty: ResultType) -> CString {
    let unit = |unit| match unit {
        TimeUnit::Seconds => 's',
        TimeUnit::Millis => 'm',
        TimeUnit::Micros => 'u',
        TimeUnit::Nanos => 'n',
    };
    let made = match ty {
        ResultType::Boolean => "b".into(),
        ResultType::Int32 => "i".into(),
        ResultType::Int53 | ResultType::Int64 => "l".into(),
        ResultType::IntegerSum => "d:38,0".into(),
        ResultType::Float32 => "f".into(),
        ResultType::Float64 => "g".into(),
        ResultType::Decimal { precision, scale } => format!("d:{precision},{scale}"),
        ResultType::Text => "u".into(),
        ResultType::Bytes => "z".into(),
        ResultType::Uuid => "w:16".into(),
        ResultType::Date => "tdD".into(),
        ResultType::Time { unit: of, .. } => format!("tt{}", unit(of)),
        ResultType::Timestamp { unit: of, utc } => {
            format!("ts{}:{}", unit(of), if utc { "UTC" } else { "" })
        }
    };
    CString::new(made).unwrap_or_default()
}

/// Metadata of one key, as the interface lays it out: counts and lengths of 32 bits before each.
fn metadata(key: &str, value: &str) -> Vec<u8> {
    let text = |text: &str| [&(text.len() as i32).to_ne_bytes(), text.as_bytes()].concat();
    [1i32.to_ne_bytes().into(), text(key), text(value)].concat()
}

/// A buffer of an array, in the vector that made it.
enum Values {
    Bytes(Vec<u8>),
    I32(Vec<i32>),
    /// Offsets, which Arrow has signed: the same bits, as none is past 2 GiB.
    U32(Vec<u32>),
    I64(Vec<i64>),
    I128(Vec<i128>),
    F32(Vec<f32>),
    F64(Vec<f64>),
}

impl Values {
    fn pointer(&self) -> *const c_void {
        match self {
            Self::Bytes(values) => values.as_ptr().cast(),
            Self::I32(values) => values.as_ptr().cast(),
            Self::U32(values) => values.as_ptr().cast(),
            Self::I64(values) => values.as_ptr().cast(),
            Self::I128(values) => values.as_ptr().cast(),
            Self::F32(values) => values.as_ptr().cast(),
            Self::F64(values) => values.as_ptr().cast(),
        }
    }
}

/// What an array's `private_data` is: what its pointers are to.
struct ArrayOwner {
    /// Held for `pointers`, which are into them.
    _buffers: Vec<Values>,
    /// The first is to the bits that say which rows are not NULL: null if all are not.
    pointers: Vec<*const c_void>,
    children: Children<ArrowArray>,
}

impl ArrowArray {
    /// One that is not live: a stream's end.
    const NONE: Self = Self {
        length: 0,
        null_count: 0,
        offset: 0,
        n_buffers: 0,
        n_children: 0,
        buffers: null_mut(),
        children: null_mut(),
        dictionary: null_mut(),
        release: None,
        private_data: null_mut(),
    };

    /// `batch`, whose columns are `columns`: a struct with a child for each.
    pub fn of_batch(columns: &[Column], batch: Batch) -> WcolResult<Self> {
        let arrays = batch.columns.into_iter().zip(columns).map(|(values, of)| {
            let named = |why: WcolError| why.context(format!("column {}", of.name));
            Self::of_column(values, of.ty).map_err(named)
        });
        let children = Children::new(arrays.collect::<WcolResult<_>>()?);
        Ok(Self::new(batch.rows, None, Vec::new(), children))
    }

    fn of_column(column: OwnedColumn, ty: ResultType) -> WcolResult<Self> {
        let nulls = column.nulls;
        let rows = nulls.len();
        let buffers = match column.data {
            // Whatever its type, if no row has a value.
            OwnedData::I64(_) if nulls.iter().all(|valid| *valid == 0) => zeros(ty, rows),
            OwnedData::I64(values) => vec![integers(values, &nulls, ty)?],
            OwnedData::F64(values) => vec![floats(values, ty)?],
            OwnedData::Utf8 { offsets, bytes } => match ty {
                ResultType::Text | ResultType::Bytes => strings(offsets, bytes, ty)?,
                ResultType::Uuid => vec![uuids(&offsets, &bytes)],
                ResultType::IntegerSum | ResultType::Decimal { .. } => {
                    vec![sums(&offsets, &bytes)?]
                }
                ResultType::Boolean
                | ResultType::Int32
                | ResultType::Int53
                | ResultType::Int64
                | ResultType::Float32
                | ResultType::Float64
                | ResultType::Date
                | ResultType::Time { .. }
                | ResultType::Timestamp { .. } => return Err(odd("text", ty)),
            },
            OwnedData::DictId { .. } => return Err("a dictionary's ids".into()),
        };
        let nulls = holds_null(&nulls).then_some(&nulls[..]);
        Ok(Self::new(rows, nulls, buffers, Children::new(Vec::new())))
    }

    /// `rows` rows of `buffers`, NULL where `nulls` holds 0.
    fn new(
        rows: usize,
        nulls: Option<&[u8]>,
        mut buffers: Vec<Values>,
        children: Children<ArrowArray>,
    ) -> Self {
        let valid = nulls.map(|nulls| bits(nulls, |valid| *valid != 0));
        let mut pointers = vec![valid.as_ref().map_or(null(), Values::pointer)];
        pointers.extend(buffers.iter().map(Values::pointer));
        // A vector that moves leaves what it holds, and so what the pointers are to, in place.
        buffers.extend(valid);
        let owner = Box::into_raw(Box::new(ArrayOwner {
            _buffers: buffers,
            pointers,
            children,
        }));
        // SAFETY: the box just made, which stays where it is until `release_array`.
        let held = unsafe { &mut *owner };
        let null_count = nulls.map_or(0, |nulls| nulls.iter().filter(|valid| **valid == 0).count());
        Self {
            length: rows as i64,
            null_count: null_count as i64,
            n_buffers: held.pointers.len() as i64,
            n_children: held.children.0.len() as i64,
            buffers: held.pointers.as_mut_ptr(),
            children: held.children.0.as_mut_ptr(),
            release: Some(release_array),
            private_data: owner.cast(),
            ..Self::NONE
        }
    }
}

unsafe extern "C" fn release_array(array: *mut ArrowArray) {
    // SAFETY: the interface's: `array` is live, so its box is still there.
    unsafe {
        drop(Box::from_raw((*array).private_data.cast::<ArrayOwner>()));
        (*array).release = None;
    }
}

/// An array made wrong: the engine's mistake.
fn odd(what: &str, ty: ResultType) -> WcolError {
    format!("{what} in a column of {ty:?}").into()
}

/// `rows` rows without a value, as a column of `ty` has them.
fn zeros(ty: ResultType, rows: usize) -> Vec<Values> {
    let values = match ty {
        ResultType::Boolean => Values::Bytes(vec![0; rows.div_ceil(8)]),
        ResultType::Text | ResultType::Bytes => {
            return vec![Values::U32(vec![0; rows + 1]), Values::Bytes(Vec::new())]
        }
        ResultType::Uuid => Values::Bytes(vec![0; rows * 16]),
        ResultType::IntegerSum | ResultType::Decimal { .. } => Values::I128(vec![0; rows]),
        ResultType::Float32 => Values::F32(vec![0.0; rows]),
        ResultType::Float64 => Values::F64(vec![0.0; rows]),
        ResultType::Int32
        | ResultType::Int53
        | ResultType::Int64
        | ResultType::Date
        | ResultType::Time { .. }
        | ResultType::Timestamp { .. } => match narrow(ty) {
            true => Values::I32(vec![0; rows]),
            false => Values::I64(vec![0; rows]),
        },
    };
    vec![values]
}

/// Whether Arrow holds `ty`'s integers in 32 bits.
fn narrow(ty: ResultType) -> bool {
    match ty {
        ResultType::Int32 | ResultType::Date => true,
        ResultType::Time { unit, .. } => matches!(unit, TimeUnit::Seconds | TimeUnit::Millis),
        ResultType::Boolean
        | ResultType::Int53
        | ResultType::Int64
        | ResultType::IntegerSum
        | ResultType::Float32
        | ResultType::Float64
        | ResultType::Decimal { .. }
        | ResultType::Text
        | ResultType::Bytes
        | ResultType::Uuid
        | ResultType::Timestamp { .. } => false,
    }
}

/// Integers at the width of `ty`. They come 64 bits wide, as row frames have them.
fn integers(values: IntVec, nulls: &[u8], ty: ResultType) -> WcolResult<Values> {
    let values = match values {
        // As wide as they are to be: moved, not copied.
        IntVec::I32(values) if narrow(ty) => return Ok(Values::I32(values)),
        IntVec::I64(values) => values,
        narrower => narrower.view().iter().collect(),
    };
    Ok(match ty {
        ResultType::Boolean => bits(&values, |value| *value != 0),
        ResultType::Int53 | ResultType::Int64 | ResultType::Timestamp { .. } => Values::I64(values),
        ResultType::IntegerSum | ResultType::Decimal { .. } => {
            Values::I128(values.into_iter().map(i128::from).collect())
        }
        _ if narrow(ty) => {
            let narrow: Vec<i32> = values.iter().map(|value| *value as i32).collect();
            let kept = narrow.iter().zip(&values).zip(nulls);
            // Every row, with no early end, so that it runs many at a time.
            let lost = kept.fold(false, |lost, ((narrow, value), valid)| {
                lost | ((i64::from(*narrow) != *value) & (*valid != 0))
            });
            if lost {
                return Err(odd("integers past 32 bits", ty));
            }
            Values::I32(narrow)
        }
        ResultType::Int32 | ResultType::Date | ResultType::Time { .. } => Values::I64(values),
        ResultType::Float32
        | ResultType::Float64
        | ResultType::Text
        | ResultType::Bytes
        | ResultType::Uuid => return Err(odd("integers", ty)),
    })
}

/// Floats at the width of `ty`. They come as the integers do.
fn floats(values: FloatVec, ty: ResultType) -> WcolResult<Values> {
    let values = match values {
        FloatVec::F64(values) => values,
        narrower => narrower.view().iter().collect(),
    };
    Ok(match ty {
        ResultType::Float32 => Values::F32(values.into_iter().map(|value| value as f32).collect()),
        ResultType::Float64 => Values::F64(values),
        ResultType::Boolean
        | ResultType::Int32
        | ResultType::Int53
        | ResultType::Int64
        | ResultType::IntegerSum
        | ResultType::Decimal { .. }
        | ResultType::Text
        | ResultType::Bytes
        | ResultType::Uuid
        | ResultType::Date
        | ResultType::Time { .. }
        | ResultType::Timestamp { .. } => return Err(odd("floats", ty)),
    })
}

/// A bit for each of `values`, the first the lowest of its byte, set where `is_set` says.
fn bits<T>(values: &[T], is_set: impl Fn(&T) -> bool) -> Values {
    let byte = |eight: &[T]| {
        let bits = eight.iter().rev();
        bits.fold(0, |byte, value| byte << 1 | u8::from(is_set(value)))
    };
    Values::Bytes(values.chunks(8).map(byte).collect())
}

/// The values of `bytes` between each two of `offsets`.
fn spans<'a>(offsets: &'a [u32], bytes: &'a [u8]) -> impl Iterator<Item = &'a [u8]> {
    (offsets.windows(2)).map(|span| &bytes[span[0] as usize..span[1] as usize])
}

/// UUIDs one after another, a NULL one as zeros.
fn uuids(offsets: &[u32], bytes: &[u8]) -> Values {
    let mut values = vec![0; (offsets.len() - 1) * 16];
    for (value, uuid) in values.chunks_exact_mut(16).zip(spans(offsets, bytes)) {
        value[..uuid.len()].copy_from_slice(uuid);
    }
    Values::Bytes(values)
}

/// Sums that came as their digits, as one of them is past 64 bits. A NULL one has none.
fn sums(offsets: &[u32], bytes: &[u8]) -> WcolResult<Values> {
    let sum = |digits: &[u8]| {
        if digits.is_empty() {
            return Ok(0);
        }
        let digits = std::str::from_utf8(digits).ok();
        let sum = digits.and_then(|digits| digits.parse::<i128>().ok());
        sum.ok_or_else(|| WcolError::from("a sum that is no integer"))
    };
    let sums = spans(offsets, bytes).map(sum);
    sums.collect::<WcolResult<_>>().map(Values::I128)
}

/// Text or bytes, in the vectors they came in. Their reader trusts what this checks: that each
/// value lies within the bytes, and that text is UTF-8.
fn strings(offsets: Vec<u32>, bytes: Vec<u8>, ty: ResultType) -> WcolResult<Vec<Values>> {
    if i32::try_from(bytes.len()).is_err() {
        let why = "a batch of its text is past Arrow's 2 GiB";
        return Err(WcolError::new(ErrorClass::Refused, why));
    }
    let last = offsets.last().copied().unwrap_or(0) as usize;
    if !offsets.is_sorted() || last > bytes.len() {
        return Err(odd("offsets out of order", ty));
    }
    if ty == ResultType::Text {
        let first = offsets.first().copied().unwrap_or(0) as usize;
        // The standard library's check takes most of an answer's conversion where text is not
        // ASCII. Only what the offsets reach is text.
        let text = simdutf8::basic::from_utf8(&bytes[first..last]);
        // Each value is UTF-8 if all are, one after another, and each starts between characters.
        let whole = |text: &str| {
            let mut ends = offsets.iter();
            ends.all(|end| text.is_char_boundary(*end as usize - first))
        };
        if !text.is_ok_and(whole) {
            let why = "it holds text that is not UTF-8";
            return Err(WcolError::new(ErrorClass::BadInput, why));
        }
    }
    Ok(vec![Values::U32(offsets), Values::Bytes(bytes)])
}
