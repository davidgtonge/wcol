//! Coordinator fragment wire format. The planner chooses the steps; this module encodes them.

//! Coordinator operators for a row query: sort, limit, and project after the exchange, then the
//! sink: Parquet, or client JSON on the coordinator's slot.
//!
//! The program carries no SQL. Node row frames are merged in node order on one ingress.

use crate::program::codec::{
    decode_sort_key, decode_window, encode_sort_key, encode_window, push_str, push_u32, push_u64,
    read_list, read_str, read_u32, read_u64, read_u8, LogicalWireError,
};
#[cfg(feature = "coordinator")]
use crate::program::result_columns::{push_result_columns, read_result_columns, ResultColumn};
use crate::program::stream_program::{encode_logical, read_logical};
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

pub(crate) fn read_export_format(bytes: &mut &[u8]) -> Result<ExportFormat, LogicalWireError> {
    Ok(ExportFormat {
        row_group_rows: read_u32(bytes)?,
        row_group_bytes: read_u32(bytes)?,
        held_bytes: read_u32(bytes)?,
        codec: Codec::from_code(read_i32(bytes)?).ok_or(LogicalWireError::UnknownTag)?,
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

pub(crate) fn read_export_columns(
    bytes: &mut &[u8],
) -> Result<Vec<ExportColumn>, LogicalWireError> {
    read_list(bytes, |bytes| {
        Ok(ExportColumn {
            name: read_str(bytes)?,
            optional: read_u8(bytes)? != 0,
            physical: PhysicalType::from_code(read_i32(bytes)?)
                .ok_or(LogicalWireError::UnknownTag)?,
            type_length: read_i32(bytes)?,
            logical: read_logical(bytes)?,
            field_id: match read_u8(bytes)? {
                0 => None,
                1 => Some(read_i32(bytes)?),
                _ => return Err(LogicalWireError::UnknownTag),
            },
        })
    })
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
    Parquet {
        format: ExportFormat,
        columns: Vec<ExportColumn>,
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
    /// Client JSON of `columns`, at most `row_cap` rows (0: no cap), from a root on the
    /// coordinator's slot (`finalise::json`). Only the coordinator build links the writer, so a
    /// node refuses the step as an unknown tag.
    #[cfg(feature = "coordinator")]
    Json {
        columns: Vec<ResultColumn>,
        row_cap: u32,
    },
}

pub fn encode_coordinator_steps(steps: &[CoordinatorStep]) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(COORDINATOR_WIRE_VERSION);
    push_u32(&mut out, steps.len() as u32);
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
            CoordinatorStep::Parquet { format, columns } => {
                out.push(4);
                push_export_format(&mut out, *format);
                push_export_columns(&mut out, columns);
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
            #[cfg(feature = "coordinator")]
            CoordinatorStep::Json { columns, row_cap } => {
                out.push(6);
                push_result_columns(&mut out, columns);
                push_u32(&mut out, *row_cap);
            }
        }
    }
    out
}

pub fn decode_coordinator_steps(
    mut bytes: &[u8],
) -> Result<Vec<CoordinatorStep>, LogicalWireError> {
    let version = *bytes.first().ok_or(LogicalWireError::UnexpectedEnd)?;
    bytes = &bytes[1..];
    if version != COORDINATOR_WIRE_VERSION {
        return Err(LogicalWireError::UnknownTag);
    }
    let steps = read_list(&mut bytes, decode_coordinator_step)?;
    if !bytes.is_empty() {
        return Err(LogicalWireError::UnknownTag);
    }
    Ok(steps)
}

fn read_i32(bytes: &mut &[u8]) -> Result<i32, LogicalWireError> {
    Ok(read_u32(bytes)? as i32)
}

fn decode_coordinator_step(bytes: &mut &[u8]) -> Result<CoordinatorStep, LogicalWireError> {
    Ok(match read_u8(bytes)? {
        1 => CoordinatorStep::Project(read_list(bytes, read_u32)?),
        2 => CoordinatorStep::Sort(read_list(bytes, decode_sort_key)?),
        3 => {
            let skip = read_u64(bytes)?;
            let fetch = match read_u8(bytes)? {
                0 => None,
                _ => Some(read_u64(bytes)?),
            };
            CoordinatorStep::Limit { skip, fetch }
        }
        4 => CoordinatorStep::Parquet {
            format: read_export_format(bytes)?,
            columns: read_export_columns(bytes)?,
        },
        5 => CoordinatorStep::RowsById {
            row_id: read_u32(bytes)?,
            ids: read_list(bytes, |bytes| Ok(read_u64(bytes)? as i64))?,
            beside: read_list(bytes, read_u8)?,
        },
        7 => CoordinatorStep::Keep(read_u32(bytes)?),
        8 => CoordinatorStep::Window(read_list(bytes, decode_window)?),
        9 => CoordinatorStep::IntegerSums(read_list(bytes, read_u32)?),
        #[cfg(feature = "coordinator")]
        6 => CoordinatorStep::Json {
            columns: read_result_columns(bytes)?,
            row_cap: read_u32(bytes)?,
        },
        _ => return Err(LogicalWireError::UnknownTag),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_step_count_beyond_the_input_is_rejected_before_allocating() {
        let mut steps = vec![COORDINATOR_WIRE_VERSION];
        steps.extend_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(
            decode_coordinator_steps(&steps),
            Err(LogicalWireError::UnexpectedEnd)
        );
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
            read_export_columns(&mut &wire[..flag]),
            Err(LogicalWireError::UnexpectedEnd)
        );
        wire[flag] = 2;
        assert_eq!(
            read_export_columns(&mut &wire[..]),
            Err(LogicalWireError::Invalid("logical type flag is invalid"))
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
        let steps = vec![CoordinatorStep::Window(vec![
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
        ])];
        assert_eq!(
            decode_coordinator_steps(&encode_coordinator_steps(&steps)).unwrap(),
            steps
        );
    }

    #[cfg(feature = "coordinator")]
    #[test]
    fn a_json_step_round_trips() {
        let columns = vec![ResultColumn {
            name: "count_star()".into(),
            column: 3,
            print: crate::program::result_columns::Print::Plain,
        }];
        let steps = vec![
            CoordinatorStep::Limit {
                skip: 0,
                fetch: Some(11),
            },
            CoordinatorStep::Json {
                columns,
                row_cap: 10,
            },
        ];
        assert_eq!(
            decode_coordinator_steps(&encode_coordinator_steps(&steps)).unwrap(),
            steps
        );
    }
}
