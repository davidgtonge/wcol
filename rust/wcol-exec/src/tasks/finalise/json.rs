//! Client JSON: the finaliser's other output, beside Parquet (`tail.rs`). The coordinator
//! build alone links it. A graph's finaliser may run on a node, so the coordinator writes the
//! JSON from the root's row frames, which it decodes as every row-frame reader does
//! ([`RowBatchWcsIngress`]). The planner names the columns ([`ResultColumn`]); the graph has
//! already sorted and limited the rows.

use wcol_data::{utf8_span, DictEntries, OwnedWcolBatch, RowBatchWcsIngress, WcolColumn};

use crate::program::codec::{push_str, push_u32, read_str, read_u32, LogicalWireError};

/// One result column: its name and the row-frame column id that holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResultColumn {
    pub name: String,
    pub column: u32,
}

pub fn encode_result_columns(columns: &[ResultColumn]) -> Vec<u8> {
    let mut out = Vec::new();
    push_u32(&mut out, columns.len() as u32);
    for column in columns {
        push_str(&mut out, &column.name);
        push_u32(&mut out, column.column);
    }
    out
}

pub fn decode_result_columns(mut bytes: &[u8]) -> Result<Vec<ResultColumn>, LogicalWireError> {
    let count = read_u32(&mut bytes)? as usize;
    let mut columns = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        let name = read_str(&mut bytes)?;
        let column = read_u32(&mut bytes)?;
        columns.push(ResultColumn { name, column });
    }
    if !bytes.is_empty() {
        return Err(LogicalWireError::UnknownTag);
    }
    Ok(columns)
}

/// Row frames decode this many bytes at a time, so only the batches one chunk completes are
/// held, however many rows the root sent.
const FEED_BYTES: usize = 64 * 1024;

/// `{"columns":[..],"rows":[[..],..]}` from the root task's WCS1 row frames, which must end.
/// With `row_cap` above zero, at most that many rows print and a capped body ends
/// `"truncated":true`.
pub fn rows_json(columns: &[ResultColumn], wcs: &[u8], row_cap: u32) -> Result<String, String> {
    let mut out = String::new();
    write_header(columns, &mut out);
    let mut first = true;
    let mut left = if row_cap == 0 {
        usize::MAX
    } else {
        row_cap as usize
    };
    let mut truncated = false;
    let mut ingress = RowBatchWcsIngress::new();
    'chunks: for chunk in wcs.chunks(FEED_BYTES) {
        ingress.feed(chunk).map_err(|err| err.to_string())?;
        for batch in ingress.take_batches() {
            truncated = write_batch_rows(columns, &batch, &mut first, &mut left, &mut out)?;
            if truncated {
                break 'chunks;
            }
        }
    }
    if !truncated {
        ingress.finish_feed().map_err(|err| err.to_string())?;
    }
    out.push(']');
    if truncated {
        out.push_str(",\"truncated\":true");
    }
    out.push('}');
    Ok(out)
}

fn write_header(columns: &[ResultColumn], out: &mut String) {
    out.push_str("{\"columns\":[");
    for (index, column) in columns.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        write_json_string(out, column.name.as_bytes());
    }
    out.push_str("],\"rows\":[");
}

/// Print `batch`'s selected rows, at most `left` of them. Returns whether rows were left out.
fn write_batch_rows(
    columns: &[ResultColumn],
    batch: &OwnedWcolBatch,
    first: &mut bool,
    left: &mut usize,
    out: &mut String,
) -> Result<bool, String> {
    let mut storage = Vec::new();
    let view = batch.view_with(&mut storage);
    let cells = columns
        .iter()
        .map(|result| {
            view.columns
                .iter()
                .find(|column| column.column() == result.column)
                .ok_or_else(|| format!("row frames have no column {}", result.column))
        })
        .collect::<Result<Vec<_>, String>>()?;
    let mask = batch.effective_selection_mask();
    for row in 0..view.row_count {
        if !mask.is_selected(row) {
            continue;
        }
        if *left == 0 {
            return Ok(true);
        }
        *left -= 1;
        if !*first {
            out.push(',');
        }
        *first = false;
        out.push('[');
        for (index, column) in cells.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            write_cell(out, column, row)?;
        }
        out.push(']');
    }
    Ok(false)
}

fn write_cell(out: &mut String, column: &WcolColumn<'_>, row: usize) -> Result<(), String> {
    match column {
        WcolColumn::I64 { values, nulls, .. } => {
            if nulls[row] == 0 {
                out.push_str("null");
            } else {
                write_i64(out, values[row]);
            }
        }
        WcolColumn::F64 { values, nulls, .. } => {
            if nulls[row] == 0 {
                out.push_str("null");
            } else {
                write_f64(out, values[row]);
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
            let missing = || format!("dictionary id {id} is out of range");
            match &dictionary.entries {
                DictEntries::Int(entries) => write_i64(out, *entries.get(id).ok_or_else(missing)?),
                DictEntries::Float(entries) => {
                    write_f64(out, *entries.get(id).ok_or_else(missing)?)
                }
                DictEntries::Bytes { offsets, bytes } => {
                    if id + 1 >= offsets.len() {
                        return Err(missing());
                    }
                    write_json_string(out, &bytes[offsets[id] as usize..offsets[id + 1] as usize]);
                }
            }
        }
    }
    Ok(())
}

/// Largest integer a JSON client reading numbers as doubles (every JavaScript client) keeps exact.
const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;

/// Integers outside ±(2^53 − 1) are strings: as numbers, `JSON.parse` would round them.
fn write_i64(out: &mut String, value: i64) {
    if (-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&value) {
        out.push_str(&value.to_string());
    } else {
        out.push('"');
        out.push_str(&value.to_string());
        out.push('"');
    }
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
        out.push_str(&value.to_string());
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
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_data::RowBatchWcsEgress;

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
                name: "f".into(),
                column: 2,
            },
            ResultColumn {
                name: "k".into(),
                column: 0,
            },
            ResultColumn {
                name: "s".into(),
                column: 1,
            },
            ResultColumn {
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
    fn result_columns_round_trip() {
        let columns = vec![ResultColumn {
            name: "count_star()".into(),
            column: 3,
        }];
        assert_eq!(
            decode_result_columns(&encode_result_columns(&columns)).unwrap(),
            columns
        );
    }

    #[test]
    fn row_frames_cut_short_are_refused() {
        let mut batch = OwnedWcolBatch::empty();
        batch.push_i64_column(0, vec![7], vec![1]);
        batch.set_row_count(1).unwrap();
        let columns = [ResultColumn {
            name: "k".into(),
            column: 0,
        }];
        let whole = frames(&batch);
        assert!(rows_json(&columns, &whole[..whole.len() - 1], 0).is_err());
        assert!(rows_json(&columns, &[], 0).is_err());
    }
}
