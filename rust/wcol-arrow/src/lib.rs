//! Record batches of the `arrow` crates as tables, and answers as record batches
//! (`docs/arrow.md`), for a program that has those crates already. Both go through
//! [`wcol::arrow_c`], without a copy.

#![warn(clippy::unwrap_used)]
#![deny(unsafe_code)] // Allowed where Arrow's C structs change hands.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use arrow_array::ffi::{from_ffi_and_data_type, FFI_ArrowArray};
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchReader, StructArray};
use arrow_schema::ffi::FFI_ArrowSchema;
use arrow_schema::{ArrowError, DataType, Schema, SchemaRef};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use wcol::answer::Answer;
use wcol::arrow_c::{ArrowArray, ArrowSchema, ArrowTable};
use wcol::query::{Column, Planned, Query};
use wcol::Threads;

/// `query`'s answer as record batches, otherwise as [`Query::answer`]'s.
pub fn record_batches(
    query: Query,
    threads: Threads,
    stop: Arc<AtomicBool>,
) -> WcolResult<RecordBatches> {
    of_answer(query.answer(threads, stop, ArrowArray::of_batch)?)
}

/// As [`record_batches`], from `planned`'s plan.
pub fn planned_batches(
    planned: Arc<Planned>,
    threads: Threads,
    stop: Arc<AtomicBool>,
) -> WcolResult<RecordBatches> {
    of_answer(planned.answer(threads, stop, ArrowArray::of_batch)?)
}

fn of_answer(answer: Answer<ArrowArray>) -> WcolResult<RecordBatches> {
    Ok(RecordBatches {
        schema: Arc::new(schema(answer.columns())?),
        answer,
    })
}

/// The schema of `query`'s answer. It runs none of the query, but for a subquery that has to run
/// before the rest is planned: that on `threads`.
pub fn answer_schema(query: Query, threads: Threads) -> WcolResult<SchemaRef> {
    let planned = query.planned(threads)?;
    match planned.columns() {
        Some(columns) => Ok(Arc::new(schema(columns)?)),
        // Its columns are known before its rows are made, and dropped it makes no more.
        None => Ok(planned_batches(Arc::new(planned), threads, Arc::default())?.schema()),
    }
}

/// `batches` as a table that queries read where it lies
/// ([`Tables::with_arrow`](wcol::query::Tables::with_arrow)).
pub fn table(batches: impl RecordBatchReader) -> WcolResult<ArrowTable> {
    let schema = batches.schema();
    let fields = FFI_ArrowSchema::try_from(&*schema).map_err(failed)?;
    let chunks = batches.map(|batch| exported(batch.map_err(failed)?, &schema));
    of_batches(fields, chunks)
}

/// `batch`, if its columns are of the types that `schema` says: a reader need not keep to it.
fn exported(batch: RecordBatch, schema: &Schema) -> WcolResult<FFI_ArrowArray> {
    let types = schema.fields().iter().map(|field| field.data_type());
    let same = |(column, ty): (&ArrayRef, &DataType)| column.data_type().equals_datatype(ty);
    if batch.num_columns() != types.len() || !batch.columns().iter().zip(types).all(same) {
        let why = "a reader gave a batch of other columns than its schema has";
        return Err(WcolError::new(ErrorClass::BadInput, why));
    }
    Ok(FFI_ArrowArray::new(&StructArray::from(batch).to_data()))
}

/// Why a reader failed, of the class it has if it is WCOL's own.
fn failed(why: ArrowError) -> WcolError {
    let why = match why {
        ArrowError::ExternalError(why) => match why.downcast::<WcolError>() {
            Ok(why) => *why,
            Err(why) => WcolError::new(ErrorClass::BadInput, why.to_string()),
        },
        ArrowError::IoError(..) => WcolError::new(ErrorClass::Retryable, why.to_string()),
        why => WcolError::new(ErrorClass::BadInput, why.to_string()),
    };
    why.context("a reader of record batches failed")
}

#[expect(unsafe_code, reason = "as for `schema`")]
fn of_batches(
    mut fields: FFI_ArrowSchema,
    chunks: impl Iterator<Item = WcolResult<FFI_ArrowArray>>,
) -> WcolResult<ArrowTable> {
    let taken = |chunk: WcolResult<FFI_ArrowArray>| {
        let mut chunk = chunk?;
        // SAFETY: both are the interface's `ArrowArray`. It is live and moved out, and the `arrow`
        // crates' arrays are shared between threads.
        Ok(unsafe { ArrowArray::from_raw((&raw mut chunk).cast()) })
    };
    // SAFETY: both are the interface's `ArrowSchema`, moved out as the arrays are; and `exported`
    // saw that each batch is of its types.
    unsafe {
        let fields = ArrowSchema::from_raw((&raw mut fields).cast());
        ArrowTable::of_batches(&fields, chunks.map(taken))
    }
}

/// A query's answer, as an [`Answer`] is one. An error has the [`WcolError`] as its source.
pub struct RecordBatches {
    schema: SchemaRef,
    answer: Answer<ArrowArray>,
}

impl RecordBatches {
    /// As `next`, but `Pending` once `time` has passed with nothing to give: for a reader that has
    /// something else to look at while it waits.
    pub fn next_within(&mut self, time: Duration) -> Poll<Option<<Self as Iterator>::Item>> {
        self.answer
            .next_within(time)
            .map(|next| next.map(|batch| self.record_batch(batch)))
    }

    fn record_batch(&self, batch: WcolResult<ArrowArray>) -> Result<RecordBatch, ArrowError> {
        let batch = batch.map_err(|why| ArrowError::ExternalError(Box::new(why)))?;
        taken(batch, &self.schema)
    }
}

impl Iterator for RecordBatches {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = self.answer.next()?;
        Some(self.record_batch(batch))
    }
}

impl RecordBatchReader for RecordBatches {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[expect(
    unsafe_code,
    reason = "Arrow's C structs, which `arrow_c` and these crates both lay out as C does"
)]
fn schema(columns: &[Column]) -> WcolResult<Schema> {
    let mut made = ArrowSchema::of(columns)?;
    // SAFETY: both are the interface's `ArrowSchema`. It is moved out, leaving one not live.
    let taken = unsafe { FFI_ArrowSchema::from_raw((&raw mut made).cast()) };
    Schema::try_from(&taken).map_err(|why| WcolError::from(why.to_string()))
}

#[expect(unsafe_code, reason = "as for `schema`")]
fn taken(mut batch: ArrowArray, schema: &SchemaRef) -> Result<RecordBatch, ArrowError> {
    let ty = DataType::Struct(schema.fields().clone());
    // SAFETY: both are the interface's `ArrowArray`, moved out as the schema is. Its buffers are
    // as long as its type has them, its text checked, as `arrow_c` makes both of the same columns.
    let columns = unsafe {
        let taken = FFI_ArrowArray::from_raw((&raw mut batch).cast());
        StructArray::from(from_ffi_and_data_type(taken, ty)?)
    };
    RecordBatch::try_new(Arc::clone(schema), columns.into_parts().1)
}

/// The examples of its document, compiled as tests.
#[cfg(doctest)]
#[doc = include_str!("../../../docs/arrow.md")]
struct Examples;
