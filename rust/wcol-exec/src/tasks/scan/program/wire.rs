//! A scan program on the wire: its source, its computed columns, its filter and its output.

use std::num::NonZeroU64;

#[cfg(feature = "csv")]
use super::csv;
#[cfg(feature = "native")]
use super::held;
#[cfg(feature = "vortex")]
use super::vortex;
use super::{
    BitsOf, Combine, Keep, RowGroups, RowSend, Rows, ScanInput, ScanOutput, ScanProgram,
    ScanSource, TopK,
};
use crate::program::codec::{
    decode_agg, decode_literal_list, decode_predicate, decode_sort_key, decode_window, encode_agg,
    encode_literal_list, encode_predicate, encode_sort_key, encode_window, push_u32, push_u64,
    push_var, push_var_signed,
};
use crate::program::compute::{decode_computed, encode_computed};
use crate::program::cursor::Cursor;
use crate::program::error::{unknown, Malformed, ProgramKind, WireError};
use crate::program::native::NativeHost;
use crate::program::stream_program::{decode_catalog, encode_catalog, plan_header, OP_SCAN};
use crate::program::types::{ClaimUnit, SortKey};
use crate::tasks::finalise::coordinator::{
    push_export_columns, push_export_format, read_export_columns, read_export_format,
};
use crate::tasks::scan::program::ingest::{IngestGroup, IngestGroupChunk};
use crate::tasks::scan::program::scanner::{decode_scanner_settings, encode_scanner_settings};
use wcol_aggregate::combine::Route;
use wcol_parquet::footer::PageRanges;

const SCAN_WIRE_VERSION: u8 = 22;

pub fn encode_scan_program(program: &ScanProgram) -> Vec<u8> {
    let mut body = Vec::new();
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
    let mut out = plan_header(OP_SCAN, SCAN_WIRE_VERSION);
    out.extend_from_slice(&program.batch_rows.to_le_bytes());
    encode_catalog(&mut out, &program.catalog);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&body);
    out
}

/// The body of a scan program, after its opcode.
pub fn decode_scan_program(cur: &mut Cursor<'_>) -> Result<ScanProgram, WireError> {
    read_program(cur).map_err(|why| ProgramKind::Scan.malformed(why))
}

fn read_program(cur: &mut Cursor<'_>) -> Result<ScanProgram, Malformed> {
    cur.version(SCAN_WIRE_VERSION)?;
    let batch_rows = cur.u32()?;
    let catalog = decode_catalog(cur)?;
    let mut body = Cursor::new(cur.bytes()?);
    cur.end()?;
    let source = decode_source(&mut body)?;
    let computed = body.list(decode_computed)?;
    let filter = body.list(decode_predicate)?;
    let output = decode_output(&mut body)?;
    body.end()?;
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
        push_var_ids(out, &unit.members);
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
        #[cfg(feature = "vortex")]
        ScanInput::Vortex(vortex) => {
            out.push(3);
            vortex.encode(out);
        }
    }
}

fn decode_source(cur: &mut Cursor<'_>) -> Result<ScanSource, Malformed> {
    let claim_units = cur.var_list(|cur| {
        Ok(ClaimUnit {
            id: cur.var_u32()?,
            members: cur.var_list(Cursor::var_u32)?,
        })
    })?;
    let input = match cur.u8()? {
        0 => ScanInput::Parquet(decode_row_groups(cur)?),
        #[cfg(feature = "csv")]
        1 => ScanInput::Csv(csv::CsvInput::decode(cur)?),
        #[cfg(feature = "native")]
        2 => ScanInput::Held(held::HeldInput::decode(cur)?),
        #[cfg(feature = "vortex")]
        3 => ScanInput::Vortex(vortex::VortexInput::decode(cur)?),
        tag => return unknown("scan input", tag),
    };
    Ok(ScanSource { input, claim_units })
}

pub(super) fn read_source(cur: &mut Cursor<'_>) -> Result<u16, Malformed> {
    u16::try_from(cur.var()?).map_err(|_| Malformed::Invalid("a source past 16 bits"))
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
            push_var(out, chunk.uncompressed.map_or(0, NonZeroU64::get));
            push_option(out, chunk.encodings);
            push_option(out, chunk.dictionary_bytes);
            out.push(match chunk.page_ranges {
                PageRanges::Believed => 0,
                PageRanges::Ignored => 1,
            });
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
        push_var(out, group.constants.len() as u64);
        for (column, value) in group.constants.iter() {
            push_var(out, u64::from(*column));
            out.push(u8::from(value.is_some()));
            if let Some(value) = value {
                push_u32(out, value.len() as u32);
                out.extend_from_slice(value);
            }
        }
    }
}

fn decode_row_groups(cur: &mut Cursor<'_>) -> Result<RowGroups, Malformed> {
    let scan = decode_scanner_settings(cur)?;
    let groups = cur.var_list(|cur| {
        Ok(IngestGroup {
            source: read_source(cur)?,
            row_group: cur.var_u32()?,
            rows: cur.var()?,
            chunks: cur.var_list(|cur| {
                Ok(IngestGroupChunk {
                    column: cur.var_u32()?,
                    offset: cur.var()?,
                    codec: i32::try_from(cur.var_signed()?)
                        .map_err(|_| Malformed::Invalid("a codec past 32 bits"))?,
                    length: cur.var_u32()?,
                    uncompressed: NonZeroU64::new(cur.var()?),
                    encodings: cur.option("option's flag", Cursor::var)?,
                    dictionary_bytes: cur.option("option's flag", Cursor::var)?,
                    page_ranges: cur.tag(
                        &[PageRanges::Believed, PageRanges::Ignored],
                        "belief in page ranges",
                    )?,
                    int_range: cur.option("integer range's flag", |cur| {
                        Ok((cur.var_signed()?, cur.var_signed()?))
                    })?,
                })
            })?,
            deleted: {
                let mut next = Some(0u32);
                cur.var_shared(|cur| {
                    let kept = cur.var_u32()?;
                    let row = next.and_then(|next| next.checked_add(kept));
                    next = row.and_then(|row| row.checked_add(1));
                    row.ok_or(Malformed::Invalid("a deleted row past 32 bits"))
                })?
            },
            constants: cur
                .var_list(|cur| {
                    let column = cur.var_u32()?;
                    let value = cur.option("constant's flag", |cur| Ok(cur.bytes()?.into()))?;
                    Ok((column, value))
                })?
                .into(),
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

fn decode_combine(cur: &mut Cursor<'_>) -> Result<Combine, Malformed> {
    let group_by = cur.list(Cursor::u32)?;
    let aggregates = cur.list(decode_agg)?;
    let partitions = cur.u32()?;
    if partitions == 0 {
        return Err(Malformed::Invalid("a combine into no partitions"));
    }
    let route = cur.tag(&[Route::Key, Route::Group], "route of a combine")?;
    Ok(Combine {
        group_by,
        aggregates,
        partitions,
        route,
        table_bytes: cur.u64()?,
        smallest: Some(cur.u64()?).filter(|&n| n > 0),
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
                Keep::First(window) => {
                    out.push(3);
                    encode_window(window, out);
                }
                Keep::Bits(of) => {
                    out.push(4);
                    push_u64(out, of.least as u64);
                    push_u64(out, of.span);
                    push_u64(out, of.most);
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
                RowSend::Hash {
                    keys, partitions, ..
                } => {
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

pub(crate) fn decode_output(cur: &mut Cursor<'_>) -> Result<ScanOutput, Malformed> {
    Ok(match cur.u8()? {
        0 => ScanOutput::Combine(vec![decode_combine(cur)?]),
        2 => {
            let combines = cur.list(decode_combine)?;
            if combines.len() < 2 {
                return Err(Malformed::Invalid("a list of fewer than two combines"));
            }
            ScanOutput::Combine(combines)
        }
        1 => {
            let columns = cur.list(Cursor::u32)?;
            let keep = match cur.u8()? {
                0 => Keep::All,
                1 => Keep::Top(TopK {
                    n: cur.u64()?,
                    keys: cur.list(decode_sort_key)?,
                }),
                2 => Keep::Any(cur.u64()?),
                3 => Keep::First(decode_window(cur)?),
                4 => Keep::Bits(BitsOf {
                    least: cur.u64()? as i64,
                    span: cur.u64()?,
                    most: cur.u64()?,
                    host: NativeHost::HERE.ok_or(Malformed::UnknownTag {
                        what: "choice of the rows to keep in Wasm",
                        tag: 4,
                    })?,
                }),
                tag => return unknown("choice of the rows to keep", tag),
            };
            let send = match cur.u8()? {
                0 => RowSend::Coordinator,
                1 => RowSend::Ranges {
                    keys: cur.list(decode_sort_key)?,
                    splits: cur.list(decode_literal_list)?,
                },
                2 => RowSend::Parquet {
                    format: read_export_format(cur)?,
                    columns: read_export_columns(cur)?,
                    partition_columns: cur.list(Cursor::u32)?,
                },
                4 => RowSend::Hash {
                    keys: cur.list(Cursor::u32)?,
                    partitions: cur.u32()?,
                    tells: None,
                },
                #[cfg(feature = "kmeans")]
                3 => RowSend::Resident(crate::kernels::kmeans::KMeansConfig {
                    dimensions: cur.u32()? as usize,
                    clusters: cur.u32()? as usize,
                    max_iterations: cur.u32()?,
                    tolerance: f64::from_bits(cur.u64()?),
                }),
                tag => return unknown("way to send rows", tag),
            };
            ScanOutput::Rows(Rows {
                columns,
                keep,
                send,
            })
        }
        tag => return unknown("scan output", tag),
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
