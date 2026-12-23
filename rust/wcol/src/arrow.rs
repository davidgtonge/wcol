//! An answer as Arrow record batches (`docs/arrow.md`), one reader of [`Query::rows`]. The schema
//! follows from the columns' types ([`ResultType`]), so never from the rows, and each array from
//! its field. Vectors that are already as Arrow has them become its buffers uncopied: 64-bit
//! numbers, and text with its offsets. NULLs, a byte a row, are packed to bits.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError};
use std::sync::Arc;
use std::task::Poll;
use std::thread::{Builder, JoinHandle};
use std::time::Duration;

use arrow_array::{
    make_array, new_null_array, ArrayRef, BinaryArray, RecordBatch, RecordBatchReader, StringArray,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_data::ArrayData;
use arrow_schema::extension::EXTENSION_TYPE_NAME_KEY;
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit as ArrowUnit};
use wcol_data::catalog::TimeUnit;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{holds_null, FloatVec, IntVec, OwnedColumn};
use wcol_plan::plan::ResultType;

use crate::alloc_track;
use crate::query::{Answer, Batch, Column, Query};
use crate::run_native::Threads;

/// Record batches that wait for their reader. With one more in the query's hands, two are made
/// ahead of it.
const WAITING: usize = 1;

impl Query {
    /// Run it on `threads` as its answer is read, and one more that hands the batches over. The
    /// answer is here once its columns are known: the steps before the last graph, such as a
    /// subquery's, have then run. `stop` is this query's alone: set, from any thread, it ends the
    /// answer with an error.
    pub fn record_batches(
        self,
        threads: Threads,
        stop: Arc<AtomicBool>,
    ) -> WcolResult<RecordBatches> {
        let (to, batches) = sync_channel(WAITING);
        let stopped = Arc::clone(&stop);
        let run = move || {
            alloc_track::init_thread();
            let mut schema = Arc::new(Schema::empty());
            self.rows(threads, &stopped, |answer| {
                let batch = match answer {
                    // The first batch has no rows, and tells the schema.
                    Answer::Columns(columns) => {
                        let fields: Vec<Field> = columns.iter().map(field).collect();
                        schema = Arc::new(Schema::new(fields));
                        RecordBatch::new_empty(Arc::clone(&schema))
                    }
                    Answer::Rows(batch) => record_batch(&schema, batch)?,
                };
                let gone = |_| WcolError::from("an answer's reader is gone");
                to.send(batch).map_err(gone)
            })
        };
        let thread = Builder::new().name("wcol query".into()).spawn(run);
        let query = thread.map_err(|err| WcolError::new(ErrorClass::Retryable, err.to_string()))?;
        let mut answer = RecordBatches {
            schema: Arc::new(Schema::empty()),
            running: Some(Running {
                batches,
                query,
                stop,
            }),
        };
        let first = answer.receive().ok_or("an answer without columns")?;
        answer.schema = first?.schema();
        Ok(answer)
    }
}

/// A query's answer, in order, each batch made at most two ahead of its reader. Its schema is
/// known before its first batch. An error is its last item, and has the [`WcolError`] as its
/// source. Dropped early, it stops the query, and waits until its threads and files are gone.
pub struct RecordBatches {
    schema: SchemaRef,
    /// `None` once the query has ended.
    running: Option<Running>,
}

struct Running {
    batches: Receiver<RecordBatch>,
    query: JoinHandle<WcolResult<()>>,
    stop: Arc<AtomicBool>,
}

impl RecordBatches {
    /// As `next`, but `Pending` once `time` has passed with nothing to give: for a reader that has
    /// something else to look at while it waits.
    pub fn next_within(&mut self, time: Duration) -> Poll<Option<<Self as Iterator>::Item>> {
        let running = self.running.as_ref();
        match running.map(|running| running.batches.recv_timeout(time)) {
            Some(Ok(batch)) => Poll::Ready(Some(Ok(batch))),
            Some(Err(RecvTimeoutError::Timeout)) => Poll::Pending,
            // The query has ended, and `next` says how.
            Some(Err(RecvTimeoutError::Disconnected)) | None => Poll::Ready(self.next()),
        }
    }

    fn receive(&mut self) -> Option<WcolResult<RecordBatch>> {
        if let Ok(batch) = self.running.as_ref()?.batches.recv() {
            return Some(Ok(batch));
        }
        match self.running.take()?.query.join() {
            Ok(ended) => ended.err().map(Err),
            Err(_) => Some(Err("a panic, whose message is on stderr".into())),
        }
    }
}

impl Iterator for RecordBatches {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = self.receive()?;
        Some(batch.map_err(|why| ArrowError::ExternalError(Box::new(why))))
    }
}

impl RecordBatchReader for RecordBatches {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl Drop for RecordBatches {
    fn drop(&mut self) {
        if let Some(running) = self.running.take() {
            running.stop.store(true, Ordering::Relaxed);
            // A query that waits to hand over a batch then fails to.
            drop(running.batches);
            let _ = running.query.join();
        }
    }
}

/// `column`'s field. Any column may hold NULL.
fn field(column: &Column) -> Field {
    let field = Field::new(&column.name, data_type(column.ty), true);
    match column.ty {
        ResultType::Uuid => {
            let name = [EXTENSION_TYPE_NAME_KEY, "arrow.uuid"].map(String::from);
            field.with_metadata(HashMap::from([name.into()]))
        }
        _ => field,
    }
}

fn data_type(ty: ResultType) -> DataType {
    let unit = |unit| match unit {
        TimeUnit::Seconds => ArrowUnit::Second,
        TimeUnit::Millis => ArrowUnit::Millisecond,
        TimeUnit::Micros => ArrowUnit::Microsecond,
        TimeUnit::Nanos => ArrowUnit::Nanosecond,
    };
    match ty {
        ResultType::Boolean => DataType::Boolean,
        ResultType::Int32 => DataType::Int32,
        ResultType::Int53 | ResultType::Int64 => DataType::Int64,
        ResultType::IntegerSum => DataType::Decimal128(38, 0),
        ResultType::Float32 => DataType::Float32,
        ResultType::Float64 => DataType::Float64,
        ResultType::Decimal { precision, scale } => DataType::Decimal128(precision, scale as i8),
        ResultType::Text => DataType::Utf8,
        ResultType::Bytes => DataType::Binary,
        ResultType::Uuid => DataType::FixedSizeBinary(16),
        ResultType::Date => DataType::Date32,
        ResultType::Time { unit: of, .. } => match of {
            TimeUnit::Seconds | TimeUnit::Millis => DataType::Time32(unit(of)),
            TimeUnit::Micros | TimeUnit::Nanos => DataType::Time64(unit(of)),
        },
        ResultType::Timestamp { unit: of, utc } => {
            DataType::Timestamp(unit(of), utc.then(|| "UTC".into()))
        }
    }
}

fn record_batch(schema: &SchemaRef, batch: Batch) -> WcolResult<RecordBatch> {
    let array = |(column, field): (OwnedColumn, &Arc<Field>)| {
        let named = |why: WcolError| why.context(format!("column {}", field.name()));
        array(column, field.data_type()).map_err(named)
    };
    let arrays = batch.columns.into_iter().zip(schema.fields()).map(array);
    let arrays = arrays.collect::<WcolResult<_>>()?;
    RecordBatch::try_new(Arc::clone(schema), arrays).map_err(bug)
}

/// An array WCOL made wrong.
fn bug(why: ArrowError) -> WcolError {
    why.to_string().into()
}

fn array(column: OwnedColumn, to: &DataType) -> WcolResult<ArrayRef> {
    let (values, nulls) = match column {
        // Whatever its type, if no row has a value.
        OwnedColumn::I64 { nulls, .. } if nulls.iter().all(|valid| *valid == 0) => {
            return Ok(new_null_array(to, nulls.len()))
        }
        OwnedColumn::I64 { values, nulls, .. } => (integers(values, &nulls, to)?, nulls),
        OwnedColumn::F64 { values, nulls, .. } => (floats(values, to)?, nulls),
        OwnedColumn::Utf8 {
            offsets,
            bytes,
            nulls,
            ..
        } => match to {
            DataType::Utf8 | DataType::Binary => return strings(offsets, bytes, &nulls, to),
            DataType::FixedSizeBinary(_) => (uuids(&offsets, &bytes), nulls),
            DataType::Decimal128(..) => (sums(&offsets, &bytes)?, nulls),
            _ => return Err(format!("text in a column of {to}").into()),
        },
        OwnedColumn::DictId { .. } => return Err("a dictionary's ids".into()),
    };
    let array = ArrayData::builder(to.clone())
        .len(nulls.len())
        .add_buffer(values);
    let array = array.nulls(null_bits(&nulls)).build().map_err(bug)?;
    Ok(make_array(array))
}

/// Integers at the width of `to`. They come 64 bits wide, as row frames have them.
fn integers(values: IntVec, nulls: &[u8], to: &DataType) -> WcolResult<Buffer> {
    let values = match (values, to) {
        // As wide as they are to be: moved, not copied.
        (IntVec::I32(values), DataType::Int32 | DataType::Date32 | DataType::Time32(_)) => {
            return Ok(values.into())
        }
        (IntVec::I64(values), _) => values,
        (narrower, _) => narrower.view().iter().collect(),
    };
    Ok(match to {
        DataType::Boolean => {
            BooleanBuffer::collect_bool(values.len(), |row| values[row] != 0).into_inner()
        }
        DataType::Int32 | DataType::Date32 | DataType::Time32(_) => {
            let narrow: Vec<i32> = values.iter().map(|value| *value as i32).collect();
            let kept = narrow.iter().zip(&values).zip(nulls);
            // Every row, with no early end, so that it runs many at a time.
            let lost = kept.fold(false, |lost, ((narrow, value), valid)| {
                lost | ((i64::from(*narrow) != *value) & (*valid != 0))
            });
            match lost {
                true => return Err(format!("integers past 32 bits in a column of {to}").into()),
                false => narrow.into(),
            }
        }
        DataType::Int64 | DataType::Time64(_) | DataType::Timestamp(..) => values.into(),
        DataType::Decimal128(..) => values.into_iter().map(i128::from).collect(),
        _ => return Err(format!("integers in a column of {to}").into()),
    })
}

/// Floats at the width of `to`. They come as the integers do.
fn floats(values: FloatVec, to: &DataType) -> WcolResult<Buffer> {
    let values = match values {
        FloatVec::F64(values) => values,
        narrower => narrower.view().iter().collect(),
    };
    Ok(match to {
        DataType::Float32 => values.into_iter().map(|value| value as f32).collect(),
        DataType::Float64 => values.into(),
        _ => return Err(format!("floats in a column of {to}").into()),
    })
}

/// `nulls`, a byte a row that is 0 where the row is NULL, as Arrow's bits: `None` if no row is.
fn null_bits(nulls: &[u8]) -> Option<NullBuffer> {
    let bits = || BooleanBuffer::collect_bool(nulls.len(), |row| nulls[row] != 0);
    holds_null(nulls).then(|| bits().into())
}

/// The values of `bytes` between each two of `offsets`.
fn spans<'a>(offsets: &'a [u32], bytes: &'a [u8]) -> impl Iterator<Item = &'a [u8]> {
    (offsets.windows(2)).map(|span| &bytes[span[0] as usize..span[1] as usize])
}

/// UUIDs one after another, a NULL one as zeros.
fn uuids(offsets: &[u32], bytes: &[u8]) -> Buffer {
    let mut values = vec![0; (offsets.len() - 1) * 16];
    for (value, uuid) in values.chunks_exact_mut(16).zip(spans(offsets, bytes)) {
        value[..uuid.len()].copy_from_slice(uuid);
    }
    values.into()
}

/// Sums that came as their digits, as one of them is past 64 bits. A NULL one has none.
fn sums(offsets: &[u32], bytes: &[u8]) -> WcolResult<Buffer> {
    let sum = |digits| match std::str::from_utf8(digits).map(str::parse::<i128>) {
        Ok(Ok(sum)) => Ok(sum),
        _ if digits.is_empty() => Ok(0),
        _ => Err(WcolError::from("a sum that is no integer")),
    };
    spans(offsets, bytes).map(sum).collect()
}

/// Text or bytes, in the vectors they came in.
fn strings(offsets: Vec<u32>, bytes: Vec<u8>, nulls: &[u8], to: &DataType) -> WcolResult<ArrayRef> {
    if i32::try_from(bytes.len()).is_err() {
        let why = "a batch of its text is past Arrow's 2 GiB";
        return Err(WcolError::new(ErrorClass::Refused, why));
    }
    let ends = offsets.len();
    // Arrow's are signed: the same bits, as none is past the bytes' length.
    let offsets = OffsetBuffer::new(ScalarBuffer::<i32>::new(offsets.into(), 0, ends));
    let array = BinaryArray::try_new(offsets, bytes.into(), null_bits(nulls)).map_err(bug)?;
    if *to == DataType::Binary {
        return Ok(Arc::new(array));
    }
    // The standard library's check takes most of an answer's conversion where text is not ASCII.
    let text = simdutf8::basic::from_utf8(array.value_data());
    let whole = |text: &str| {
        let mut ends = array.value_offsets().iter();
        ends.all(|end| text.is_char_boundary(*end as usize))
    };
    if !text.is_ok_and(whole) {
        let why = "it holds text that is not UTF-8";
        return Err(WcolError::new(ErrorClass::BadInput, why));
    }
    let (offsets, bytes, nulls) = array.into_parts();
    // SAFETY: `BinaryArray` has checked them all but that each value is UTF-8, and each is: the
    // bytes are, whole, and every offset is between two characters.
    Ok(Arc::new(unsafe {
        StringArray::new_unchecked(offsets, bytes, nulls)
    }))
}
