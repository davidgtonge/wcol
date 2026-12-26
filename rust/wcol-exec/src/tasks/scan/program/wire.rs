//! A scan program on the wire: its source, its computed columns, its filter and its output.

#[cfg(feature = "csv")]
use super::csv;
#[cfg(feature = "native")]
use super::held;
use super::{
    Combine, Keep, RowGroups, RowSend, Rows, ScanInput, ScanOutput, ScanProgram, ScanSource, TopK,
};
use crate::program::codec::{
    decode_agg, decode_literal_list, decode_predicate, decode_sort_key, encode_agg,
    encode_literal_list, encode_predicate, encode_sort_key, push_u32, push_u64, push_var,
    push_var_signed, read_list, read_u32, read_u64, read_u8, read_var, read_var_list,
    read_var_signed, read_var_u32, LogicalWireError,
};
use crate::program::compute::{decode_computed, encode_computed};
use crate::program::stream_program::{encode_catalog, plan_header, PlanCursor, OP_SCAN};
use crate::program::types::{ClaimUnit, SortKey};
use crate::tasks::finalise::coordinator::{
    push_export_columns, push_export_format, read_export_columns, read_export_format,
};
use crate::tasks::scan::program::ingest::{IngestGroup, IngestGroupChunk};
use crate::tasks::scan::program::scanner::{decode_scanner_settings, encode_scanner_settings};
use wcol_aggregate::combine::Route;
use wcol_data::error::{WcolError, WcolResult};

pub(super) const SCAN_WIRE_VERSION: u8 = 12;

pub fn encode_scan_program(program: &ScanProgram) -> Vec<u8> {
    let mut body = vec![SCAN_WIRE_VERSION];
    encode_source(&program.source, &mut body);
    push_u32(&mut body, program.computed.len() as u32);
    for computed in &program.computed {
        encode_computed(computed, &mut body);
    }
    push_u32(&mut body, program.filter.len() as u32);
    for predicate in &program.filter {
        encode_predicate(predicate, &mut body);
    }
    encode_output(&program.output, &mut body);
    let mut out = plan_header(OP_SCAN);
    out.extend_from_slice(&program.batch_rows.to_le_bytes());
    encode_catalog(&mut out, &program.catalog);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&body);
    out
}

/// The body of a scan program, after its opcode.
pub fn decode_scan_program(cur: &mut PlanCursor<'_>) -> WcolResult<ScanProgram> {
    let batch_rows = cur.u32()?;
    let catalog = cur.catalog()?;
    let len = cur.u32()? as usize;
    let mut body = cur.bytes(len)?;
    if !cur.exhausted() {
        return Err(WcolError::from("trailing bytes after scan program"));
    }
    let wire = |err: LogicalWireError| WcolError::from(format!("scan program: {err:?}"));
    if read_u8(&mut body).map_err(wire)? != SCAN_WIRE_VERSION {
        return Err(wire(LogicalWireError::BadVersion));
    }
    let source = decode_source(&mut body).map_err(wire)?;
    let computed = read_list(&mut body, decode_computed).map_err(wire)?;
    let filter = read_list(&mut body, decode_predicate).map_err(wire)?;
    let output = decode_output(&mut body).map_err(wire)?;
    if !body.is_empty() {
        return Err(wire(LogicalWireError::TrailingBytes));
    }
    Ok(ScanProgram {
        batch_rows,
        catalog,
        source,
        computed,
        filter,
        output,
    })
}

fn encode_source(source: &ScanSource, out: &mut Vec<u8>) {
    push_var(out, source.claim_units.len() as u64);
    for unit in &source.claim_units {
        push_var(out, u64::from(unit.id));
        push_var_ids(out, &unit.row_groups);
    }
    match &source.input {
        ScanInput::Parquet(parquet) => {
            out.push(0);
            encode_row_groups(parquet, out);
        }
        #[cfg(feature = "csv")]
        ScanInput::Csv(csv) => {
            out.push(1);
            csv.encode(out);
        }
        #[cfg(feature = "native")]
        ScanInput::Held(held) => {
            out.push(2);
            held.encode(out);
        }
    }
}

fn decode_source(cur: &mut &[u8]) -> Result<ScanSource, LogicalWireError> {
    let claim_units = read_var_list(cur, |cur| {
        Ok(ClaimUnit {
            id: read_var_u32(cur)?,
            row_groups: read_var_list(cur, read_var_u32)?,
        })
    })?;
    let input = match read_u8(cur)? {
        0 => ScanInput::Parquet(decode_row_groups(cur)?),
        #[cfg(feature = "csv")]
        1 => ScanInput::Csv(csv::CsvInput::decode(cur)?),
        #[cfg(feature = "native")]
        2 => ScanInput::Held(held::HeldInput::decode(cur)?),
        _ => return Err(LogicalWireError::UnknownTag),
    };
    Ok(ScanSource { input, claim_units })
}

pub(super) fn read_source(cur: &mut &[u8]) -> Result<u16, LogicalWireError> {
    u16::try_from(read_var(cur)?).map_err(|_| LogicalWireError::UnknownTag)
}

fn encode_row_groups(RowGroups { groups, scan }: &RowGroups, out: &mut Vec<u8>) {
    encode_scanner_settings(scan, out);
    push_var(out, groups.len() as u64);
    for group in groups {
        push_var(out, u64::from(group.source));
        push_var(out, u64::from(group.row_group));
        push_var(out, group.rows);
        push_var(out, group.chunks.len() as u64);
        for chunk in &group.chunks {
            push_var(out, u64::from(chunk.column));
            push_var(out, chunk.offset);
            push_var_signed(out, i64::from(chunk.codec));
            push_var(out, u64::from(chunk.length));
            out.push(u8::from(chunk.dict_encoded));
            push_var(out, chunk.uncompressed);
            push_option(out, chunk.encodings);
            push_option(out, chunk.dictionary_bytes);
            match chunk.int_range {
                None => out.push(0),
                Some((min, max)) => {
                    out.push(1);
                    push_var_signed(out, min);
                    push_var_signed(out, max);
                }
            }
        }
        push_var(out, group.deleted.len() as u64);
        let mut next = 0;
        for &row in group.deleted.iter() {
            push_var(out, u64::from(row - next));
            next = row + 1;
        }
    }
}

fn decode_row_groups(cur: &mut &[u8]) -> Result<RowGroups, LogicalWireError> {
    let scan = decode_scanner_settings(cur)?;
    let groups = read_var_list(cur, |cur| {
        Ok(IngestGroup {
            source: read_source(cur)?,
            row_group: read_var_u32(cur)?,
            rows: read_var(cur)?,
            chunks: read_var_list(cur, |cur| {
                Ok(IngestGroupChunk {
                    column: read_var_u32(cur)?,
                    offset: read_var(cur)?,
                    codec: i32::try_from(read_var_signed(cur)?)
                        .map_err(|_| LogicalWireError::UnknownTag)?,
                    length: read_var_u32(cur)?,
                    dict_encoded: read_bool(cur)?,
                    uncompressed: read_var(cur)?,
                    encodings: read_option(cur)?,
                    dictionary_bytes: read_option(cur)?,
                    int_range: match read_u8(cur)? {
                        0 => None,
                        1 => Some((read_var_signed(cur)?, read_var_signed(cur)?)),
                        _ => return Err(LogicalWireError::UnknownTag),
                    },
                })
            })?,
            deleted: {
                let mut next = Some(0u32);
                read_var_list(cur, |cur| {
                    let row = next.and_then(|next| next.checked_add(read_var_u32(cur).ok()?));
                    next = row.and_then(|row| row.checked_add(1));
                    row.ok_or(LogicalWireError::UnknownTag)
                })?
                .into()
            },
        })
    })?;
    Ok(RowGroups { groups, scan })
}

fn encode_combine(combine: &Combine, out: &mut Vec<u8>) {
    push_u32_list(out, &combine.group_by);
    push_u32(out, combine.aggregates.len() as u32);
    for agg in &combine.aggregates {
        encode_agg(agg, out);
    }
    push_u32(out, combine.partitions);
    out.push(match combine.route {
        Route::Key => 0,
        Route::Group => 1,
    });
    push_u64(out, combine.table_bytes);
    push_u64(out, combine.smallest.unwrap_or(0));
}

fn decode_combine(cur: &mut &[u8]) -> Result<Combine, LogicalWireError> {
    let group_by = read_list(cur, read_u32)?;
    let aggregates = read_list(cur, decode_agg)?;
    let partitions = read_u32(cur)?;
    if partitions == 0 {
        return Err(LogicalWireError::UnknownTag);
    }
    let route = match read_u8(cur)? {
        0 => Route::Key,
        1 => Route::Group,
        _ => return Err(LogicalWireError::UnknownTag),
    };
    Ok(Combine {
        group_by,
        aggregates,
        partitions,
        route,
        table_bytes: read_u64(cur)?,
        smallest: Some(read_u64(cur)?).filter(|&n| n > 0),
    })
}

pub(crate) fn encode_output(output: &ScanOutput, out: &mut Vec<u8>) {
    match output {
        ScanOutput::Combine(combines) if combines.len() == 1 => {
            out.push(0);
            encode_combine(&combines[0], out);
        }
        ScanOutput::Combine(combines) => {
            out.push(2);
            push_u32(out, combines.len() as u32);
            for combine in combines {
                encode_combine(combine, out);
            }
        }
        ScanOutput::Rows(rows) => {
            out.push(1);
            push_u32_list(out, &rows.columns);
            match &rows.keep {
                Keep::All => out.push(0),
                Keep::Top(top) => {
                    out.push(1);
                    push_u64(out, top.n);
                    push_sort_keys(out, &top.keys);
                }
                Keep::Any(n) => {
                    out.push(2);
                    push_u64(out, *n);
                }
            }
            match &rows.send {
                RowSend::Coordinator => out.push(0),
                RowSend::Ranges { keys, splits } => {
                    out.push(1);
                    push_sort_keys(out, keys);
                    push_u32(out, splits.len() as u32);
                    for split in splits {
                        encode_literal_list(split, out);
                    }
                }
                RowSend::Parquet {
                    format,
                    columns,
                    partition_columns,
                } => {
                    out.push(2);
                    push_export_format(out, *format);
                    push_export_columns(out, columns);
                    push_u32_list(out, partition_columns);
                }
                RowSend::Hash { keys, partitions } => {
                    out.push(4);
                    push_u32_list(out, keys);
                    push_u32(out, *partitions);
                }
                #[cfg(feature = "kmeans")]
                RowSend::Resident(config) => {
                    out.push(3);
                    push_u32(out, config.dimensions as u32);
                    push_u32(out, config.clusters as u32);
                    push_u32(out, config.max_iterations);
                    push_u64(out, config.tolerance.to_bits());
                }
            }
        }
    }
}

pub(crate) fn decode_output(cur: &mut &[u8]) -> Result<ScanOutput, LogicalWireError> {
    Ok(match read_u8(cur)? {
        0 => ScanOutput::Combine(vec![decode_combine(cur)?]),
        2 => {
            let n = read_u32(cur)? as usize;
            if n < 2 {
                return Err(LogicalWireError::UnknownTag);
            }
            let mut combines = Vec::with_capacity(n);
            for _ in 0..n {
                combines.push(decode_combine(cur)?);
            }
            ScanOutput::Combine(combines)
        }
        1 => {
            let columns = read_list(cur, read_u32)?;
            let keep = match read_u8(cur)? {
                0 => Keep::All,
                1 => Keep::Top(TopK {
                    n: read_u64(cur)?,
                    keys: read_list(cur, decode_sort_key)?,
                }),
                2 => Keep::Any(read_u64(cur)?),
                _ => return Err(LogicalWireError::UnknownTag),
            };
            let send = match read_u8(cur)? {
                0 => RowSend::Coordinator,
                1 => RowSend::Ranges {
                    keys: read_list(cur, decode_sort_key)?,
                    splits: read_list(cur, decode_literal_list)?,
                },
                2 => RowSend::Parquet {
                    format: read_export_format(cur)?,
                    columns: read_export_columns(cur)?,
                    partition_columns: read_list(cur, read_u32)?,
                },
                4 => RowSend::Hash {
                    keys: read_list(cur, read_u32)?,
                    partitions: read_u32(cur)?,
                },
                #[cfg(feature = "kmeans")]
                3 => RowSend::Resident(crate::kernels::kmeans::KMeansConfig {
                    dimensions: read_u32(cur)? as usize,
                    clusters: read_u32(cur)? as usize,
                    max_iterations: read_u32(cur)?,
                    tolerance: f64::from_bits(read_u64(cur)?),
                }),
                _ => return Err(LogicalWireError::UnknownTag),
            };
            ScanOutput::Rows(Rows {
                columns,
                keep,
                send,
            })
        }
        _ => return Err(LogicalWireError::UnknownTag),
    })
}

fn push_u32_list(out: &mut Vec<u8>, values: &[u32]) {
    push_u32(out, values.len() as u32);
    for value in values {
        push_u32(out, *value);
    }
}

fn push_sort_keys(out: &mut Vec<u8>, keys: &[SortKey]) {
    push_u32(out, keys.len() as u32);
    for key in keys {
        encode_sort_key(key, out);
    }
}

pub(super) fn push_var_ids(out: &mut Vec<u8>, ids: &[u32]) {
    push_var(out, ids.len() as u64);
    for id in ids {
        push_var(out, u64::from(*id));
    }
}

fn push_option(out: &mut Vec<u8>, value: Option<u64>) {
    match value {
        None => out.push(0),
        Some(value) => {
            out.push(1);
            push_var(out, value);
        }
    }
}

fn read_option(cur: &mut &[u8]) -> Result<Option<u64>, LogicalWireError> {
    match read_u8(cur)? {
        0 => Ok(None),
        1 => Ok(Some(read_var(cur)?)),
        _ => Err(LogicalWireError::UnknownTag),
    }
}

fn read_bool(cur: &mut &[u8]) -> Result<bool, LogicalWireError> {
    match read_u8(cur)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(LogicalWireError::UnknownTag),
    }
}
