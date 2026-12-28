//! Making the interface's structs of an answer: the `unsafe` that this needs is here. What a struct
//! points to is in the box of its `private_data`, which its `release` frees. Whoever is given one
//! keeps the interface's rules: it calls a struct's functions only while that is live, one call at
//! a time.

use std::ffi::{c_char, c_int, c_void, CString};
use std::ptr::{null, null_mut};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use wcol_data::catalog::TimeUnit;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{holds_null, OwnedColumn, OwnedData};
use wcol_plan::plan::ResultType;

use super::values::{bits, floats, integers, odd, strings, sums, uuids, zeros, Values};
use super::{ArrowArray, ArrowArrayStream, ArrowSchema, EINVAL, EIO, NULLABLE};
use crate::answer::Answer;
use crate::query::{Batch, Column, Query};
use wcol_host::run_native::Threads;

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

/// What an array's `private_data` is: what its pointers are to.
struct ArrayOwner {
    /// Held for `pointers`, which are into them.
    _buffers: Vec<Values>,
    /// The first is to the bits that say which rows are not NULL: null if all are not.
    pointers: Vec<*const c_void>,
    children: Children<ArrowArray>,
}

impl ArrowArray {
    /// `batch`, whose columns are `columns`: a struct with a child for each. Whoever reads it takes
    /// its lengths on trust, so one whose own do not agree is refused.
    pub fn of_batch(columns: &[Column], batch: Batch) -> WcolResult<Self> {
        if batch.columns.len() != columns.len() {
            return Err("a batch with more or fewer columns than its answer".into());
        }
        let arrays = batch.columns.into_iter().zip(columns).map(|(values, of)| {
            let named = |why: WcolError| why.context(format!("column {}", of.name));
            Self::of_column(values, of.ty, batch.rows).map_err(named)
        });
        let children = Children::new(arrays.collect::<WcolResult<_>>()?);
        Ok(Self::new(batch.rows, None, Vec::new(), children))
    }

    fn of_column(column: OwnedColumn, ty: ResultType, rows: usize) -> WcolResult<Self> {
        let present = column.present;
        let fits = match &column.data {
            OwnedData::I64(values) => values.view().len() == rows,
            OwnedData::F64(values) => values.view().len() == rows,
            OwnedData::Utf8 { offsets, .. } => offsets.len() == rows + 1,
            OwnedData::DictId { ids, .. } => ids.len() == rows,
        };
        if !fits || present.len() != rows {
            return Err("a column that is not as long as its batch".into());
        }
        let buffers = match column.data {
            // Whatever its type, if no row has a value.
            OwnedData::I64(_) if present.iter().all(|valid| *valid == 0) => zeros(ty, rows),
            OwnedData::I64(values) => vec![integers(values, &present, ty)?],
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
        let present = holds_null(&present).then_some(&present[..]);
        Ok(Self::new(rows, present, buffers, Children::new(Vec::new())))
    }

    /// `rows` rows of `buffers`, NULL where `present` holds 0.
    fn new(
        rows: usize,
        present: Option<&[u8]>,
        mut buffers: Vec<Values>,
        children: Children<ArrowArray>,
    ) -> Self {
        let valid = present.map(|present| bits(present, |valid| *valid != 0));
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
        let null_count = present.map_or(0, |present| {
            present.iter().filter(|valid| **valid == 0).count()
        });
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

#[cfg(test)]
mod tests;
