//! A query as its reader has it.

use std::sync::{Mutex, PoisonError};

use arrow_array::ffi::FFI_ArrowSchema;
use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, SchemaRef};
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyList};
use wcol::arrow::RecordBatches;

use crate::connection::Turn;
use crate::failure::Failure;
use crate::values::values;
use crate::wait::wait;

/// A query's record batches. The query has ended, and with it its turn, once they have, or once
/// this is dropped.
pub struct Answer {
    schema: SchemaRef,
    /// The first batch, until it is read.
    first: Option<RecordBatch>,
    /// `None` once the query has ended. It is dropped before its turn is.
    query: Option<(RecordBatches, Turn)>,
}

impl Answer {
    /// `batches`, of which `first` was read: `None` if there are none.
    pub fn new(first: Option<RecordBatch>, batches: RecordBatches, turn: Turn) -> Self {
        Self {
            schema: batches.schema(),
            query: first.is_some().then_some((batches, turn)),
            first,
        }
    }

    /// What is left of it to read, leaving an answer that has ended.
    fn take(&mut self) -> Self {
        Self {
            schema: SchemaRef::clone(&self.schema),
            first: self.first.take(),
            query: self.query.take(),
        }
    }

    /// The next batch. Any thread may ask, with the GIL or without it. The one that asked for the
    /// answer looks for signals as it waits. Another must not touch the GIL: a library may hold it
    /// on the first thread while its own threads read.
    fn next_batch(&mut self) -> Option<Result<RecordBatch, Failure>> {
        if let Some(first) = self.first.take() {
            return Some(Ok(first));
        }
        let (batches, turn) = self.query.as_mut()?;
        let next = match turn.is_mine() {
            true => Python::attach(|py| wait(py, |time| batches.next_within(time))),
            false => Ok(batches.next()),
        };
        if !matches!(next, Ok(Some(Ok(_)))) {
            self.query = None;
        }
        match next {
            Ok(next) => next.map(|batch| batch.map_err(Failure::of)),
            Err(raised) => Some(Err(Failure::Signal(raised))),
        }
    }
}

impl Iterator for Answer {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = self.next_batch()?;
        Some(batch.map_err(|why| ArrowError::ExternalError(why.told().into())))
    }
}

impl RecordBatchReader for Answer {
    fn schema(&self) -> SchemaRef {
        SchemaRef::clone(&self.schema)
    }
}

/// An answer for Python: its schema and its batches as Arrow's C structs, or, as an iterator, each
/// batch as a list of its columns' values. Python shares its objects between threads, and an
/// answer is for one at a time.
#[pyclass(module = "wcol._native")]
pub struct Reading(Mutex<Answer>);

impl Reading {
    pub fn new(answer: Answer) -> Self {
        Self(Mutex::new(answer))
    }

    fn answer(&mut self) -> &mut Answer {
        self.0.get_mut().unwrap_or_else(PoisonError::into_inner)
    }
}

#[pymethods]
impl Reading {
    /// The answer's columns as an `ArrowSchema`.
    fn schema<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        let schema = FFI_ArrowSchema::try_from(self.answer().schema.as_ref());
        let schema = schema.map_err(|why| PyErr::from(Failure::of(why)))?;
        PyCapsule::new_with_value(py, schema, c"arrow_schema")
    }

    /// The answer as an `ArrowArrayStream`, which leaves nothing here to read.
    fn stream<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        let stream = FFI_ArrowArrayStream::new(Box::new(self.answer().take()));
        PyCapsule::new_with_value(py, stream, c"arrow_array_stream")
    }

    /// The columns' names, in order.
    #[getter]
    fn names(&mut self) -> Vec<String> {
        let fields = self.answer().schema.fields();
        fields.iter().map(|field| field.name().clone()).collect()
    }

    fn __iter__(reading: PyRef<'_, Self>) -> PyRef<'_, Self> {
        reading
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Vec<Bound<'py, PyList>>>> {
        let answer = self.answer();
        let Some(batch) = py.detach(|| answer.next_batch()).transpose()? else {
            return Ok(None);
        };
        let columns = answer.schema.fields().iter().zip(batch.columns());
        let columns = columns.map(|(field, column)| values(py, field.name(), column));
        columns.collect::<PyResult<_>>().map(Some)
    }
}
