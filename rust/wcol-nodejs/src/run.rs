//! A query on its own thread. It tells the JavaScript side what happens as calls of one function,
//! the first argument saying which:
//!
//! - `"columns"`, their names and types as JSON ([`values::describe`]): once, before any batch;
//! - `"batch"`: one more is there for its reader to take ([`Gate::take`]);
//! - `"failed"`, a code and a message, or `"ended"`: last. A query that its reader stopped fails as
//!   one cancelled, which nobody is left to read.

use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};

use serde::Deserialize;
use wcol::package::{code, part_of_memory, Connection, PANICKED};
use wcol::query::{Batch, Column};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::Until;
use wcol_host::run_native::NativeError;

use crate::arrow;
use crate::gate::{Gate, Values};
use crate::napi::{Callback, Js};
use crate::params::{values, Param};
use crate::values::{column, describe, Form};

/// What `index.js` asks of a connection.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    sql: String,
    /// What its parameters stand for, by their names: a `?`'s or `$1`'s is its number.
    params: BTreeMap<String, Param>,
    /// Threads that run it: a core each, if not said.
    threads: Option<usize>,
    memory: Memory,
    form: Answer,
}

/// How an answer goes to JavaScript.
#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Answer {
    Rows,
    Columns,
    Arrow,
}

/// The least memory a query may have: a task of it runs in no less.
const LEAST_BYTES: u64 = 1 << 20;

/// The memory a query runs within.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum Memory {
    Bytes(u64),
    /// One of so many parts of what the process may use.
    Part(u64),
}

impl Memory {
    /// It in bytes. A query of many at once may have been left next to nothing, which is no fault
    /// of the query's own.
    fn bytes(&self) -> WcolResult<u64> {
        let bytes = match *self {
            Self::Bytes(bytes) => bytes,
            Self::Part(of) => part_of_memory(of)?,
        };
        if bytes < LEAST_BYTES {
            let why = format!(
                "each query has {bytes} bytes of memory, and needs {} MiB at the least: \
                 raise `memory`, or lower the connection's `concurrency`",
                LEAST_BYTES >> 20
            );
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        Ok(bytes)
    }
}

/// Run `request`'s query of `connection`, telling `to` its events, as far as `gate` lets it.
pub fn run(connection: &Connection, request: Request, gate: &Gate, to: &Callback) {
    let ran = catch_unwind(AssertUnwindSafe(|| answer(connection, request, gate, to)));
    let ran = ran.unwrap_or_else(|_| Err(PANICKED.into()));
    to.call(last(ran));
}

/// A query's last event: that it ended, or the code and the message of why it failed.
fn last(ran: WcolResult<()>) -> Vec<Js> {
    match ran {
        Ok(()) => vec![Js::from("ended")],
        Err(why) => vec![
            "failed".into(),
            code(why.class()).into(),
            why.as_str().into(),
        ],
    }
}

fn answer(connection: &Connection, request: Request, gate: &Gate, to: &Callback) -> WcolResult<()> {
    let memory = request.memory.bytes();
    let until = Until::from(gate.stopped());
    let asked = connection.query(request.sql, request.threads, memory, &until);
    let (mut query, threads) = asked?;
    query.params = Some(values(request.params)?);
    let form = match request.form {
        Answer::Rows => Form::Rows,
        Answer::Columns => Form::Columns,
        Answer::Arrow => return arrow::stream(query, threads, gate, to),
    };
    query.rows(threads, until.flag(), |columns| {
        to.call(vec!["columns".into(), Js::Text(describe(&columns))]);
        Ok(move |batch: Batch| {
            if !gate.pass() {
                return Err(stopped());
            }
            gate.put(batch_values(batch, &columns, form)?);
            to.call(vec!["batch".into()]);
            Ok(())
        })
    })
}

/// How a query ends once its reader has stopped it: as the run does when it sees that first
/// ([`NativeError::Cancelled`]), so that one stop has one failure, whichever thread meets it. It
/// is no fault of WCOL's, and the same query may be run again.
pub fn stopped() -> WcolError {
    NativeError::Cancelled.into()
}

/// A batch's count of rows, then each of `columns`' values in `form`.
fn batch_values(batch: Batch, columns: &[Column], form: Form) -> WcolResult<Values> {
    let mut made = vec![Js::Number(batch.rows as f64)];
    for (values, named) in batch.columns.into_iter().zip(columns) {
        let values = column(values, named.ty, form);
        made.extend(values.map_err(|why| why.context(format!("column {}", named.name)))?);
    }
    Ok(made)
}

#[cfg(test)]
mod tests {
    use wcol_data::{IntVec, OwnedColumn, OwnedData};
    use wcol_plan::plan::ResultType;

    use super::*;

    fn request(json: &str) -> Result<Request, String> {
        serde_json::from_str(json).map_err(|err| err.to_string())
    }

    #[test]
    fn a_request_is_what_index_js_sends() {
        let asked =
            r#"{"sql":"SELECT 1","params":{},"threads":2,"memory":{"bytes":4096},"form":"rows"}"#;
        let asked = request(asked).unwrap();
        assert_eq!((asked.sql.as_str(), asked.threads), ("SELECT 1", Some(2)));
        assert!(matches!(asked.memory, Memory::Bytes(4096)));
        assert_eq!(asked.form, Answer::Rows);

        // `JSON.stringify` leaves out `threads` that is undefined.
        let asked =
            request(r#"{"sql":"","params":{},"memory":{"part":4},"form":"columns"}"#).unwrap();
        assert_eq!(asked.threads, None);
        assert!(matches!(asked.memory, Memory::Part(4)));
        assert_eq!(asked.form, Answer::Columns);
    }

    #[test]
    fn a_request_of_anything_else_is_refused() {
        let unknown = r#"{"sql":"","params":{},"memory":{"part":4},"form":"rows","limit":1}"#;
        assert!(request(unknown)
            .err()
            .unwrap()
            .contains("unknown field `limit`"));
        let form = r#"{"sql":"","params":{},"memory":{"part":4},"form":"json"}"#;
        assert!(request(form)
            .err()
            .unwrap()
            .contains("unknown variant `json`"));
        let memory = r#"{"sql":"","params":{},"memory":4096,"form":"rows"}"#;
        assert!(request(memory).is_err());
        let negative = r#"{"sql":"","params":{},"memory":{"bytes":-1},"form":"rows"}"#;
        assert!(request(negative).is_err());
        assert!(request(r#"{"params":{},"memory":{"part":4},"form":"rows"}"#).is_err());
    }

    #[test]
    fn the_last_event_says_that_it_ended_or_the_code_and_message_of_why_not() {
        let texts = |event: Vec<Js>| event.iter().map(|arg| arg.text().to_string()).collect();
        let event: Vec<String> = texts(last(Ok(())));
        assert_eq!(event, ["ended"]);
        let classes = [
            (ErrorClass::Refused, "WCOL_REFUSED"),
            (ErrorClass::BadInput, "WCOL_BAD_INPUT"),
            (ErrorClass::Retryable, "WCOL_RETRYABLE"),
            (ErrorClass::Bug, "WCOL_BUG"),
        ];
        for (class, code) in classes {
            let event: Vec<String> = texts(last(Err(WcolError::new(class, "why"))));
            assert_eq!(event, ["failed", code, "why"]);
        }
        // A failure that says no more than its message is WCOL's own.
        let event: Vec<String> = texts(last(Err("why".into())));
        assert_eq!(event, ["failed", "WCOL_BUG", "why"]);
        // A reader that stops its query is no fault of WCOL's.
        let event: Vec<String> = texts(last(Err(stopped())));
        assert_eq!(event, ["failed", "WCOL_RETRYABLE", "cancelled"]);
    }

    fn integers(values: Vec<i64>) -> OwnedColumn {
        OwnedColumn {
            column: 0,
            present: vec![1; values.len()],
            data: OwnedData::I64(IntVec::I64(values)),
        }
    }

    fn named(name: &str, ty: ResultType) -> Column {
        Column::new(name, ty)
    }

    #[test]
    fn a_batch_is_its_count_of_rows_and_three_values_a_column() {
        let columns = [named("n", ResultType::Int64), named("d", ResultType::Date)];
        let batch = || Batch::new(2, vec![integers(vec![7, 8]), integers(vec![0, 393])]);
        let made = batch_values(batch(), &columns, Form::Rows).unwrap();
        assert_eq!((made.len(), made[0].number()), (1 + 3 * 2, 2.0));
        assert_eq!(made[2].numbers::<i64>(), [7, 8]);
        assert_eq!(made[5].text(), "1970-01-011971-01-29");

        let made = batch_values(batch(), &columns, Form::Columns).unwrap();
        assert_eq!(made[5].numbers::<i32>(), [0, 393]);
    }

    #[test]
    fn a_column_that_cannot_be_told_is_named_and_keeps_its_class() {
        let columns = [
            named("n", ResultType::Int64),
            named("s", ResultType::IntegerSum),
        ];
        let digits = b"170141183460469231731687303715884105727".to_vec();
        let past = OwnedColumn {
            column: 1,
            present: vec![1],
            data: OwnedData::Utf8 {
                offsets: vec![0, digits.len() as u32],
                bytes: digits,
            },
        };
        let batch = Batch::new(1, vec![integers(vec![1]), past]);
        let why = batch_values(batch, &columns, Form::Columns).err().unwrap();
        assert_eq!(why.class(), ErrorClass::Refused);
        assert!(why
            .as_str()
            .starts_with("column s: a sum is past 64 bits: read this answer's rows"));
    }
}
