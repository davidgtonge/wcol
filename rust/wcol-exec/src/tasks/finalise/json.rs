//! Client JSON: the finaliser's other output, beside Parquet (`tail.rs`). The coordinator
//! build alone links it. A root on the coordinator's slot writes it as its sink, as its rows
//! arrive ([`JsonSink`]). A root on a node sends row frames instead, and the coordinator prints
//! them through the same writer ([`rows_json`]), decoding them as every row-frame reader does
//! ([`RowBatchWcsIngress`]). The planner names the columns ([`ResultColumn`]); the graph has
//! already sorted and limited the rows.

use std::collections::VecDeque;
use std::fmt::Write;

use wcol_data::{utf8_span, Entry, OwnedWcolBatch, RowBatchWcsIngress, WcolColumn};

use crate::program::codec::{
    push_str, push_u32, read_list, read_str, read_u32, read_u8, LogicalWireError,
};

/// One result column: its name, the row column id that holds it, and what its values are.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResultColumn {
    pub name: String,
    pub column: u32,
    pub kind: ResultKind,
}

/// What a result column's values mean to a client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResultKind {
    /// As printed.
    Value,
    /// A timestamp, printed as its seconds since the epoch, UTC.
    Seconds,
}

pub fn encode_result_columns(columns: &[ResultColumn]) -> Vec<u8> {
    let mut out = Vec::new();
    push_result_columns(&mut out, columns);
    out
}

pub(crate) fn push_result_columns(out: &mut Vec<u8>, columns: &[ResultColumn]) {
    push_u32(out, columns.len() as u32);
    for column in columns {
        push_str(out, &column.name);
        push_u32(out, column.column);
        out.push(match column.kind {
            ResultKind::Value => 0,
            ResultKind::Seconds => 1,
        });
    }
}

pub fn decode_result_columns(mut bytes: &[u8]) -> Result<Vec<ResultColumn>, LogicalWireError> {
    let columns = read_result_columns(&mut bytes)?;
    if !bytes.is_empty() {
        return Err(LogicalWireError::UnknownTag);
    }
    Ok(columns)
}

pub(crate) fn read_result_columns(
    bytes: &mut &[u8],
) -> Result<Vec<ResultColumn>, LogicalWireError> {
    read_list(bytes, |bytes| {
        Ok(ResultColumn {
            name: read_str(bytes)?,
            column: read_u32(bytes)?,
            kind: match read_u8(bytes)? {
                0 => ResultKind::Value,
                1 => ResultKind::Seconds,
                _ => return Err(LogicalWireError::UnknownTag),
            },
        })
    })
}

/// `{"columns":[..],"rows":[[..],..]}`, written as rows arrive, with `"seconds":[..]` after
/// the columns naming, by index, those that hold timestamps as seconds since the epoch, UTC,
/// when any does. With a row cap above zero, at
/// most that many rows print, and a body with rows past it ends `"truncated":true`.
struct JsonRows {
    columns: Vec<ResultColumn>,
    /// Rows still to print.
    left: usize,
    first: bool,
    /// A row arrived past the cap: nothing more prints.
    truncated: bool,
}

impl JsonRows {
    /// The writer of `columns`' rows, its header written to `out`.
    fn open(columns: Vec<ResultColumn>, row_cap: u32, out: &mut String) -> Self {
        out.push_str("{\"columns\":[");
        for (index, column) in columns.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            write_json_string(out, column.name.as_bytes());
        }
        let seconds = columns
            .iter()
            .enumerate()
            .filter(|(_, column)| column.kind == ResultKind::Seconds);
        for (written, (index, _)) in seconds.enumerate() {
            out.push_str(if written == 0 { "],\"seconds\":[" } else { "," });
            out.push_str(&index.to_string());
        }
        out.push_str("],\"rows\":[");
        let left = match row_cap {
            0 => usize::MAX,
            cap => cap as usize,
        };
        Self {
            columns,
            left,
            first: true,
            truncated: false,
        }
    }

    /// Write `batch`'s selected rows from row `from` to `out`, up to the cap, until `out` holds
    /// `budget` bytes: the row to resume at, or the batch's row count once it is done.
    fn write(
        &mut self,
        batch: &OwnedWcolBatch,
        from: usize,
        out: &mut String,
        budget: usize,
    ) -> Result<usize, String> {
        let mut storage = Vec::new();
        let view = batch.view_with(&mut storage);
        if self.truncated {
            return Ok(view.row_count);
        }
        let cells = self
            .columns
            .iter()
            .map(|result| {
                view.columns
                    .iter()
                    .find(|column| column.column() == result.column)
                    .ok_or_else(|| format!("rows have no column {}", result.column))
            })
            .collect::<Result<Vec<_>, String>>()?;
        let mask = batch.effective_selection_mask();
        for row in (from..view.row_count).filter(|&row| mask.is_selected(row)) {
            if self.left == 0 {
                self.truncated = true;
                return Ok(view.row_count);
            }
            if out.len() >= budget {
                return Ok(row);
            }
            self.left -= 1;
            if !self.first {
                out.push(',');
            }
            self.first = false;
            out.push('[');
            for (index, column) in cells.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_cell(out, column, row)?;
            }
            out.push(']');
        }
        Ok(view.row_count)
    }

    /// The rows have all arrived: close the body in `out`.
    fn end(&self, out: &mut String) {
        out.push(']');
        if self.truncated {
            out.push_str(",\"truncated\":true");
        }
        out.push('}');
    }
}

/// A root's client JSON, printed as the host drains it: each write prints the staged rows that
/// fill the room it is given, as the row-frame egress encodes a frame per write, so neither the
/// whole body nor its frames are ever held.
pub(crate) struct JsonSink {
    rows: JsonRows,
    /// Batches pushed and not yet printed, each with the row to resume at.
    staged: VecDeque<(OwnedWcolBatch, usize)>,
    /// Printed, and sent up to `sent`.
    text: String,
    sent: usize,
    ended: bool,
    closed: bool,
}

impl JsonSink {
    /// The JSON of `columns`, at most `row_cap` rows (0: no cap).
    pub(crate) fn new(columns: Vec<ResultColumn>, row_cap: u32) -> Self {
        let mut text = String::new();
        let rows = JsonRows::open(columns, row_cap, &mut text);
        Self {
            rows,
            staged: VecDeque::new(),
            text,
            sent: 0,
            ended: false,
            closed: false,
        }
    }

    pub(crate) fn push(&mut self, batch: OwnedWcolBatch) {
        if !self.rows.truncated {
            self.staged.push_back((batch, 0));
        }
    }

    pub(crate) fn end(&mut self) {
        self.ended = true;
    }

    /// Whether bytes are still to go, the body's close among them.
    pub(crate) fn pending(&self) -> bool {
        self.sent < self.text.len() || !self.staged.is_empty() || (self.ended && !self.closed)
    }

    /// Send what fits in `out`, printing more once what was printed has gone: how many bytes.
    pub(crate) fn write(&mut self, out: &mut [u8]) -> Result<usize, String> {
        if self.sent == self.text.len() {
            self.text.clear();
            self.sent = 0;
            self.print(out.len())?;
        }
        let n = (self.text.len() - self.sent).min(out.len());
        out[..n].copy_from_slice(&self.text.as_bytes()[self.sent..self.sent + n]);
        self.sent += n;
        Ok(n)
    }

    /// Print staged rows until `text` holds `budget` bytes, then the body's close once the
    /// rows have all arrived and printed.
    fn print(&mut self, budget: usize) -> Result<(), String> {
        while self.text.len() < budget {
            let Some((batch, from)) = self.staged.front_mut() else {
                if self.ended && !self.closed {
                    self.rows.end(&mut self.text);
                    self.closed = true;
                }
                return Ok(());
            };
            *from = self.rows.write(batch, *from, &mut self.text, budget)?;
            if *from == batch.row_count() {
                self.staged.pop_front();
            }
        }
        Ok(())
    }
}

/// Row frames decode this many bytes at a time, so only the batches one chunk completes are
/// held, however many rows the root sent.
const FEED_BYTES: usize = 64 * 1024;

/// The client JSON of `wcs`, a root's WCS1 row frames, which must end: a root on a node, or a
/// footer answer.
pub fn rows_json(columns: &[ResultColumn], wcs: &[u8], row_cap: u32) -> Result<String, String> {
    let mut out = String::new();
    let mut json = JsonRows::open(columns.to_vec(), row_cap, &mut out);
    let mut ingress = RowBatchWcsIngress::new();
    for chunk in wcs.chunks(FEED_BYTES) {
        ingress.feed(chunk).map_err(|err| err.to_string())?;
        for batch in ingress.take_batches() {
            json.write(&batch, 0, &mut out, usize::MAX)?;
        }
        if json.truncated {
            break;
        }
    }
    if !json.truncated {
        ingress.finish_feed().map_err(|err| err.to_string())?;
    }
    json.end(&mut out);
    Ok(out)
}

fn write_cell(out: &mut String, column: &WcolColumn<'_>, row: usize) -> Result<(), String> {
    match column {
        WcolColumn::I64 { values, nulls, .. } => {
            if nulls[row] == 0 {
                out.push_str("null");
            } else {
                write_i64(out, values.get(row));
            }
        }
        WcolColumn::F64 { values, nulls, .. } => {
            if nulls[row] == 0 {
                out.push_str("null");
            } else {
                write_f64(out, values.get(row));
            }
        }
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            nulls,
            ..
        } => {
            if nulls[row] == 0 {
                out.push_str("null");
            } else {
                write_json_string(out, utf8_span(offsets, *lengths, bytes, row));
            }
        }
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => {
            if nulls[row] == 0 {
                out.push_str("null");
                return Ok(());
            }
            let id = ids[row] as usize;
            let entry = dictionary.as_entries().get(id);
            match entry.ok_or_else(|| format!("dictionary id {id} is out of range"))? {
                Entry::Int(value) => write_i64(out, value),
                Entry::Float(value) => write_f64(out, value),
                Entry::Bytes(bytes) => write_json_string(out, bytes),
            }
        }
    }
    Ok(())
}

/// Largest integer a JSON client reading numbers as doubles (every JavaScript client) keeps exact.
const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;

/// Integers outside ±(2^53 − 1) are strings: as numbers, `JSON.parse` would round them.
fn write_i64(out: &mut String, value: i64) {
    // Writing to a String cannot fail.
    let _ = if (-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&value) {
        write!(out, "{value}")
    } else {
        write!(out, "\"{value}\"")
    };
}

/// Non-finite floats are strings, since JSON numbers cannot carry them.
fn write_f64(out: &mut String, value: f64) {
    if value.is_nan() {
        out.push_str("\"NaN\"");
    } else if value.is_infinite() {
        out.push_str(if value > 0.0 {
            "\"Infinity\""
        } else {
            "\"-Infinity\""
        });
    } else if value == 0.0 {
        out.push('0');
    } else {
        let _ = write!(out, "{value}");
    }
}

fn write_json_string(out: &mut String, bytes: &[u8]) {
    out.push('"');
    for ch in String::from_utf8_lossy(bytes).chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_data::RowBatchWcsEgress;

    #[test]
    fn result_columns_round_trip() {
        let columns = vec![ResultColumn {
            kind: ResultKind::Value,
            name: "count_star()".into(),
            column: 3,
        }];
        assert_eq!(
            decode_result_columns(&encode_result_columns(&columns)).unwrap(),
            columns
        );
    }

    fn frames(batch: &OwnedWcolBatch) -> Vec<u8> {
        let mut egress = RowBatchWcsEgress::new();
        egress.push_batch(batch.clone()).unwrap();
        egress.push_end().unwrap();
        egress.drain_to_vec().unwrap()
    }

    #[test]
    fn row_frames_print_in_result_column_order() {
        let mut batch = OwnedWcolBatch::empty();
        batch.push_i64_column(0, vec![1 << 53, 0], vec![1, 0]);
        batch.push_utf8_column(1, vec![0, 3, 6], b"a\"bc\nd".to_vec(), vec![1, 1]);
        batch.push_f64_column(2, vec![f64::NAN, 1.5], vec![1, 1]);
        batch.set_row_count(2).unwrap();
        let columns = vec![
            ResultColumn {
                kind: ResultKind::Value,
                name: "f".into(),
                column: 2,
            },
            ResultColumn {
                kind: ResultKind::Value,
                name: "k".into(),
                column: 0,
            },
            ResultColumn {
                kind: ResultKind::Value,
                name: "s".into(),
                column: 1,
            },
            ResultColumn {
                kind: ResultKind::Value,
                name: "k2".into(),
                column: 0,
            },
        ];
        let json = rows_json(&columns, &frames(&batch), 0).unwrap();
        let capped = rows_json(&columns[1..2], &frames(&batch), 1).unwrap();
        assert_eq!(
            capped,
            r#"{"columns":["k"],"rows":[["9007199254740992"]],"truncated":true}"#
        );
        assert_eq!(
            json,
            r#"{"columns":["f","k","s","k2"],"rows":[["NaN","9007199254740992","a\"b","9007199254740992"],[1.5,null,"c\nd",null]]}"#
        );
    }

    #[test]
    fn row_frames_cut_short_are_refused() {
        let mut batch = OwnedWcolBatch::empty();
        batch.push_i64_column(0, vec![7], vec![1]);
        batch.set_row_count(1).unwrap();
        let columns = [ResultColumn {
            kind: ResultKind::Value,
            name: "k".into(),
            column: 0,
        }];
        let whole = frames(&batch);
        assert!(rows_json(&columns, &whole[..whole.len() - 1], 0).is_err());
        assert!(rows_json(&columns, &[], 0).is_err());
    }

    /// `rows` rows of a key and a name, in batches of `batch_rows`.
    fn batches(rows: i64, batch_rows: i64) -> Vec<OwnedWcolBatch> {
        (0..rows)
            .step_by(batch_rows as usize)
            .map(|start| {
                let keys: Vec<i64> = (start..rows.min(start + batch_rows)).collect();
                let mut names = Vec::new();
                let mut offsets = vec![0];
                for key in &keys {
                    names.extend_from_slice(format!("name \"{key}\"").as_bytes());
                    offsets.push(names.len() as u32);
                }
                let mut batch = OwnedWcolBatch::empty();
                batch.push_i64_column(0, keys.clone(), vec![1; keys.len()]);
                batch.push_utf8_column(1, offsets, names, vec![1; keys.len()]);
                batch.set_row_count(keys.len()).unwrap();
                batch
            })
            .collect()
    }

    #[test]
    fn a_sink_drained_through_any_room_prints_what_row_frames_print() {
        let columns = vec![
            ResultColumn {
                kind: ResultKind::Value,
                name: "name".into(),
                column: 1,
            },
            ResultColumn {
                kind: ResultKind::Value,
                name: "key".into(),
                column: 0,
            },
        ];
        for row_cap in [0, 1, 250, 1000] {
            let mut egress = RowBatchWcsEgress::new();
            let mut sink = JsonSink::new(columns.clone(), row_cap);
            for batch in batches(1000, 300) {
                egress.push_batch(batch.clone()).unwrap();
                sink.push(batch);
            }
            egress.push_end().unwrap();
            sink.end();
            let printed = rows_json(&columns, &egress.drain_to_vec().unwrap(), row_cap).unwrap();
            // Rooms of 0 bytes, a byte, and odd sizes: rows split across writes, and none lost.
            let mut sent = Vec::new();
            let mut room = [0u8; 97];
            for write in 0.. {
                if !sink.pending() {
                    break;
                }
                let size = [0, 1, 97, 13][write % 4];
                let n = sink.write(&mut room[..size]).unwrap();
                sent.extend_from_slice(&room[..n]);
            }
            assert_eq!(String::from_utf8(sent).unwrap(), printed, "cap {row_cap}");
            assert!(printed.len() > 20_000 || (row_cap != 0 && row_cap < 1000));
            assert_eq!(
                printed.ends_with(",\"truncated\":true}"),
                row_cap == 1 || row_cap == 250
            );
        }
    }
}
