//! An answer as an Arrow IPC stream, which readers of Arrow take as it is.

use std::mem::take;

use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::ArrowError;
use wcol::query::Query;
use wcol::Threads;
use wcol_data::error::{WcolError, WcolResult};

use crate::gate::Gate;
use crate::napi::{Callback, Js, Numbers};
use crate::run::stopped;

/// Run `query` on `threads`, telling `to` its answer as far as `gate` lets it: a `"batch"` for
/// each, its one value the stream's next bytes. The first has the schema too, and one more, of
/// no rows, ends the stream. A batch is let go once it is written.
pub fn stream(query: Query, threads: Threads, gate: &Gate, to: &Callback) -> WcolResult<()> {
    let batches = wcol_arrow::record_batches(query, threads, gate.stopped())?;
    let mut writer = StreamWriter::try_new(Vec::new(), &batches.schema()).map_err(failed)?;
    for batch in batches {
        let batch = batch.map_err(failed)?;
        writer.get_mut().reserve(room(&batch));
        writer.write(&batch).map_err(failed)?;
        let rows = batch.num_rows();
        drop(batch);
        tell(rows, take(writer.get_mut()), gate, to)?;
    }
    writer.finish().map_err(failed)?;
    tell(0, take(writer.get_mut()), gate, to)
}

/// Bytes that hold `batch` in the stream, where each of its buffers is described and padded. Too few,
/// and the vector grows for the last ones: it is copied, and takes twice the room from then on.
fn room(batch: &RecordBatch) -> usize {
    batch.get_array_memory_size() + 1024 + 512 * batch.num_columns()
}

fn tell(rows: usize, bytes: Vec<u8>, gate: &Gate, to: &Callback) -> WcolResult<()> {
    if !gate.pass() {
        return Err(stopped());
    }
    let bytes = Js::Numbers(Numbers::U8(bytes));
    gate.put(vec![Js::Number(rows as f64), bytes]);
    to.call(vec!["batch".into()]);
    Ok(())
}

/// Why a batch was not made or not written: WCOL's own error, where it is one.
fn failed(why: ArrowError) -> WcolError {
    match why {
        ArrowError::ExternalError(why) => match why.downcast::<WcolError>() {
            Ok(why) => *why,
            Err(why) => why.to_string().into(),
        },
        why => why.to_string().into(),
    }
}

#[cfg(test)]
mod tests {
    use wcol_data::error::ErrorClass;

    use super::*;

    #[test]
    fn a_failure_of_wcols_own_keeps_its_class() {
        let own = WcolError::new(ErrorClass::Refused, "why");
        let why = failed(ArrowError::ExternalError(own.into()));
        assert_eq!((why.class(), why.as_str()), (ErrorClass::Refused, "why"));
        let why = failed(ArrowError::IpcError("why".into()));
        assert_eq!(why.class(), ErrorClass::Bug);
    }
}
