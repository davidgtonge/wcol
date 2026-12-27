//! Coordinator fragment wire format. The planner chooses the steps; this module encodes them.

//! Coordinator operators for a row query: sort, limit, and project after the exchange, then the
//! sink: Parquet, or client JSON on the coordinator's slot.
//!
//! The program carries no SQL. Node row frames are merged in node order on one ingress.

use crate::program::codec::{
    decode_sort_key, decode_window, encode_sort_key, encode_window, push_str, push_u32, push_u64,
};
use crate::program::cursor::Cursor;
use crate::program::error::{unknown, Malformed};
#[cfg(feature = "coordinator")]
use crate::program::result_columns::{push_result_columns, read_result_columns, ResultColumn};
use crate::program::stream_program::{decode_logical, encode_logical};
use crate::program::types::{SortKey, Window};
use wcol_data::catalog::{Logical, PhysicalType};
use wcol_parquet::codec::Codec;

const COORDINATOR_WIRE_VERSION: u8 = 11;

/// One column of a Parquet file a task writes, in output order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportColumn {
    pub name: String,
    pub optional: bool,
    pub physical: PhysicalType,
    pub type_length: i32,
    /// What its values mean: the file says so of a DATE and a TIMESTAMP.
    pub logical: Logical,
    /// The id the file gives it, for a table format to name it by.
    pub field_id: Option<i32>,
}

/// How a task writes a Parquet file: row groups of at most `row_group_rows` rows, their pages
/// compressed with `codec`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExportFormat {
    pub row_group_rows: u32,
    /// The encoded bytes a row group gathers before it ends short of its rows. At 0 it ends with
    /// the first rows encoded.
    pub row_group_bytes: u32,
    /// The bytes of rows held before they are encoded.
    pub held_bytes: u32,
    pub codec: Codec,
}

impl ExportFormat {
    /// Row groups of at most `row_group_rows` rows, a page a column, uncompressed. Rows past
    /// 16 MiB end one early.
    pub fn plain(row_group_rows: u32) -> Self {
        Self {
            row_group_rows,
            row_group_bytes: 0,
            held_bytes: 16 << 20,
            codec: Codec::Uncompressed,
        }
    }
}

/// The sink columns a task's Parquet file names, in order.
pub fn export_sink_columns(columns: &[ExportColumn]) -> Vec<wcol_parquet::ParquetSinkColumn> {
    columns
        .iter()
        .map(|column| wcol_parquet::ParquetSinkColumn {
            name: column.name.clone(),
            optional: column.optional,
            physical: column.physical,
            type_length: column.type_length,
            logical: column.logical,
            field_id: column.field_id,
        })
        .collect()
}

pub(crate) fn push_export_format(out: &mut Vec<u8>, format: ExportFormat) {
    push_u32(out, format.row_group_rows);
    push_u32(out, format.row_group_bytes);
    push_u32(out, format.held_bytes);
    push_u32(out, format.codec.code() as u32);
}

pub(crate) fn read_export_format(cur: &mut Cursor<'_>) -> Result<ExportFormat, Malformed> {
    Ok(ExportFormat {
        row_group_rows: cur.u32()?,
        row_group_bytes: cur.u32()?,
        held_bytes: cur.u32()?,
        codec: Codec::from_code(cur.i32()?).ok_or(Malformed::Invalid("codec is unknown"))?,
    })
}

pub(crate) fn push_export_columns(out: &mut Vec<u8>, columns: &[ExportColumn]) {
    push_u32(out, columns.len() as u32);
    for column in columns {
        push_str(out, &column.name);
        out.push(u8::from(column.optional));
        out.extend_from_slice(&column.physical.code().to_le_bytes());
        out.extend_from_slice(&column.type_length.to_le_bytes());
        encode_logical(out, column.logical);
        match column.field_id {
            None => out.push(0),
            Some(id) => {
                out.push(1);
                out.extend_from_slice(&id.to_le_bytes());
            }
        }
    }
}

pub(crate) fn read_export_columns(cur: &mut Cursor<'_>) -> Result<Vec<ExportColumn>, Malformed> {
    cur.list(|cur| {
        Ok(ExportColumn {
            name: cur.text()?,
            optional: cur.u8()? != 0,
            physical: PhysicalType::from_code(cur.i32()?)
                .ok_or(Malformed::Invalid("column physical type is invalid"))?,
            type_length: cur.i32()?,
            logical: decode_logical(cur)?,
            field_id: cur.option("field id's flag", Cursor::i32)?,
        })
    })
}

/// What a finaliser does with its rows: `steps` in order, then their one sink.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TailProgram {
    pub steps: Vec<CoordinatorStep>,
    pub sink: FinaliseSink,
}

impl TailProgram {
    /// `steps`, their rows sent on as row frames.
    pub fn rows(steps: Vec<CoordinatorStep>) -> Self {
        Self {
            steps,
            sink: FinaliseSink::Rows,
        }
    }
}

/// Where a finaliser's rows go.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum FinaliseSink {
    /// Row frames.
    #[default]
    Rows,
    /// One Parquet file of `columns`.
    Parquet {
        format: ExportFormat,
        columns: Vec<ExportColumn>,
    },
    /// Client JSON of `columns`, at most `row_cap` rows (0: no cap), from a root on the
    /// coordinator's slot (`finalise::json`). Only the coordinator build links the writer, so a
    /// node refuses it as an unknown tag.
    #[cfg(feature = "coordinator")]
    Json {
        columns: Vec<ResultColumn>,
        row_cap: u32,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoordinatorStep {
    Project(Vec<u32>),
    /// The groups whose truth in this column is true, as HAVING keeps them: the final values
    /// drop the rest as they land ([`GroupOrder`](super::values::GroupOrder)).
    Keep(u32),
    Sort(Vec<SortKey>),
    /// The columns of the rows that are integer sums a task before made: `i64`, or exact
    /// decimal text in a batch where one outgrew `i64`. A sort orders them as integers; any
    /// other text is a table's, and orders as bytes whatever it spells.
    IntegerSums(Vec<u32>),
    /// Each row with a column for each window, once every row is in (`kernels::window`).
    Window(Vec<Window>),
    Limit {
        skip: u64,
        fetch: Option<u64>,
    },
    /// The rows `ids` names, in that order, put back together from a late read's column
    /// groups by their `row_id` column (`ops::sort::rows_by_id`). `beside` is one more column
    /// group, which the planner holds already: row frames of those rows, with their row ids,
    /// or none.
    RowsById {
        row_id: u32,
        ids: Vec<i64>,
        beside: Vec<u8>,
    },
}

/// `tail` as one list: its steps, then its sink, unless that is row frames.
pub(crate) fn encode_tail(TailProgram { steps, sink }: &TailProgram) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(COORDINATOR_WIRE_VERSION);
    let listed = steps.len() + usize::from(*sink != FinaliseSink::Rows);
    push_u32(&mut out, listed as u32);
    for step in steps {
        match step {
            CoordinatorStep::Project(columns) => {
                out.push(1);
                push_u32(&mut out, columns.len() as u32);
                for column in columns {
                    push_u32(&mut out, *column);
                }
            }
            CoordinatorStep::Sort(keys) => {
                out.push(2);
                push_u32(&mut out, keys.len() as u32);
                for key in keys {
                    encode_sort_key(key, &mut out);
                }
            }
            CoordinatorStep::Window(windows) => {
                out.push(8);
                push_u32(&mut out, windows.len() as u32);
                for window in windows {
                    encode_window(window, &mut out);
                }
            }
            CoordinatorStep::Limit { skip, fetch } => {
                out.push(3);
                push_u64(&mut out, *skip);
                match fetch {
                    Some(fetch) => {
                        out.push(1);
                        push_u64(&mut out, *fetch);
                    }
                    None => out.push(0),
                }
            }
            CoordinatorStep::RowsById {
                row_id,
                ids,
                beside,
            } => {
                out.push(5);
                push_u32(&mut out, *row_id);
                push_u32(&mut out, ids.len() as u32);
                for id in ids {
                    push_u64(&mut out, *id as u64);
                }
                push_u32(&mut out, beside.len() as u32);
                out.extend_from_slice(beside);
            }
            CoordinatorStep::Keep(column) => {
                out.push(7);
                push_u32(&mut out, *column);
            }
            CoordinatorStep::IntegerSums(columns) => {
                out.push(9);
                push_u32(&mut out, columns.len() as u32);
                for column in columns {
                    push_u32(&mut out, *column);
                }
            }
        }
    }
    match sink {
        FinaliseSink::Rows => {}
        FinaliseSink::Parquet { format, columns } => {
            out.push(4);
            push_export_format(&mut out, *format);
            push_export_columns(&mut out, columns);
        }
        #[cfg(feature = "coordinator")]
        FinaliseSink::Json { columns, row_cap } => {
            out.push(6);
            push_result_columns(&mut out, columns);
            push_u32(&mut out, *row_cap);
        }
    }
    out
}

/// One of the list [`encode_tail`] writes.
enum Listed {
    Step(CoordinatorStep),
    Sink(FinaliseSink),
}

pub(crate) fn decode_tail(bytes: &[u8]) -> Result<TailProgram, Malformed> {
    let mut cur = Cursor::new(bytes);
    cur.version(COORDINATOR_WIRE_VERSION)?;
    let listed = cur.list(decode_listed)?;
    cur.end()?;
    let mut tail = TailProgram::default();
    for item in listed {
        if tail.sink != FinaliseSink::Rows {
            return Err(Malformed::Invalid("a finaliser's sink is not its last"));
        }
        match item {
            Listed::Step(step) => tail.steps.push(step),
            Listed::Sink(sink) => tail.sink = sink,
        }
    }
    Ok(tail)
}

fn decode_listed(cur: &mut Cursor<'_>) -> Result<Listed, Malformed> {
    Ok(Listed::Step(match cur.u8()? {
        1 => CoordinatorStep::Project(cur.list(Cursor::u32)?),
        2 => CoordinatorStep::Sort(cur.list(decode_sort_key)?),
        3 => {
            let skip = cur.u64()?;
            let fetch = match cur.u8()? {
                0 => None,
                _ => Some(cur.u64()?),
            };
            CoordinatorStep::Limit { skip, fetch }
        }
        4 => {
            return Ok(Listed::Sink(FinaliseSink::Parquet {
                format: read_export_format(cur)?,
                columns: read_export_columns(cur)?,
            }))
        }
        5 => CoordinatorStep::RowsById {
            row_id: cur.u32()?,
            ids: cur.list(Cursor::i64)?,
            beside: cur.list(Cursor::u8)?,
        },
        7 => CoordinatorStep::Keep(cur.u32()?),
        8 => CoordinatorStep::Window(cur.list(decode_window)?),
        9 => CoordinatorStep::IntegerSums(cur.list(Cursor::u32)?),
        #[cfg(feature = "coordinator")]
        6 => {
            return Ok(Listed::Sink(FinaliseSink::Json {
                columns: read_result_columns(cur)?,
                row_cap: cur.u32()?,
            }))
        }
        tag => return unknown("finaliser step", tag),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_step_count_beyond_the_input_is_rejected_before_allocating() {
        let mut steps = vec![COORDINATOR_WIRE_VERSION];
        steps.extend_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(decode_tail(&steps), Err(Malformed::CutShort));
    }

    /// A column's logical type cut short is the program's end, and a flag that is neither of
    /// its two says which it is: neither is an unknown tag.
    #[test]
    fn a_cut_or_invalid_logical_type_says_which() {
        let column = ExportColumn {
            name: "n".into(),
            optional: false,
            physical: PhysicalType::Int32,
            type_length: 0,
            logical: Logical::Integer {
                bits: 32,
                signed: true,
            },
            field_id: None,
        };
        let mut wire = Vec::new();
        push_export_columns(&mut wire, &[column]);
        // The last bytes are the type's flag and the field id's absence.
        let flag = wire.len() - 2;
        assert_eq!(
            read_export_columns(&mut Cursor::new(&wire[..flag])),
            Err(Malformed::CutShort)
        );
        wire[flag] = 2;
        assert_eq!(
            read_export_columns(&mut Cursor::new(&wire)),
            unknown("logical type's flag", 2)
        );
    }

    /// Each window function crosses the wire whole, a LEAD's offset and a LAG's negative one, a
    /// default, a row of a frame, and a rank's limit.
    #[test]
    fn a_window_step_round_trips() {
        use crate::program::types::{AggKind, Frame, KeyOrder, Pick, SortTarget, WindowFunction};
        let window = |column, function| Window {
            column,
            function,
            partition: vec![1],
            order: vec![SortKey {
                target: SortTarget::Column(2),
                order: KeyOrder::DESCENDING,
            }],
            at_most: None,
        };
        let tail = TailProgram::rows(vec![CoordinatorStep::Window(vec![
            Window {
                at_most: Some(3),
                ..window(6, WindowFunction::Rank)
            },
            window(
                7,
                WindowFunction::Shift {
                    column: 3,
                    by: -2,
                    default: None,
                },
            ),
            window(
                8,
                WindowFunction::Shift {
                    column: 4,
                    by: 1,
                    default: Some(0),
                },
            ),
            window(
                9,
                WindowFunction::Pick {
                    column: 5,
                    row: Pick::Greatest,
                    frame: Frame::Rows {
                        start: Some(-6),
                        end: None,
                    },
                },
            ),
            window(
                10,
                WindowFunction::Aggregate {
                    kind: AggKind::Sum,
                    column: Some(3),
                    frame: Frame::Rows {
                        start: None,
                        end: Some(0),
                    },
                },
            ),
            window(11, WindowFunction::PercentRank),
            window(12, WindowFunction::CumeDist),
            window(
                13,
                WindowFunction::Ntile {
                    buckets: std::num::NonZeroU64::MAX,
                },
            ),
        ])]);
        assert_eq!(decode_tail(&encode_tail(&tail)), Ok(tail));
    }

    #[cfg(feature = "coordinator")]
    #[test]
    fn a_json_sink_round_trips() {
        let columns = vec![ResultColumn {
            name: "count_star()".into(),
            column: 3,
            print: crate::program::result_columns::Print::Plain,
        }];
        let tail = TailProgram {
            steps: vec![CoordinatorStep::Limit {
                skip: 0,
                fetch: Some(11),
            }],
            sink: FinaliseSink::Json {
                columns,
                row_cap: 10,
            },
        };
        assert_eq!(decode_tail(&encode_tail(&tail)), Ok(tail));
    }

    /// A list with anything after a sink, a step or another sink, is no tail.
    #[test]
    fn nothing_follows_a_sink() {
        let file = TailProgram {
            steps: vec![CoordinatorStep::Project(vec![1])],
            sink: FinaliseSink::Parquet {
                format: ExportFormat::plain(8),
                columns: Vec::new(),
            },
        };
        let wire = encode_tail(&file);
        assert_eq!(decode_tail(&wire).as_ref(), Ok(&file));
        // Past the version and the count.
        let (head, listed) = wire.split_at(5);
        let step = encode_tail(&TailProgram::rows(file.steps.clone()));
        let sink = &listed[step.len() - head.len()..];
        for after in [&step[head.len()..], sink] {
            let mut wire = [head, listed, after].concat();
            wire[1] += 1;
            assert_eq!(
                decode_tail(&wire),
                Err(Malformed::Invalid("a finaliser's sink is not its last"))
            );
        }
    }
}
