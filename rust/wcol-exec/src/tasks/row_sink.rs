//! Where a task's rows go: row frames for the coordinator, row frames by range or by key hash,
//! Parquet bytes, client JSON (a root on the coordinator's slot), or a resident k-means (the `kmeans`
//! feature). The scan task's row output and the finaliser's row tail both write through it,
//! so both write the same bytes for the same rows.

use crate::kernels::range::{split_owned_batch, split_rows, RangePartitionPlan};
use crate::tasks::finalise::coordinator::export_sink_columns;
#[cfg(feature = "coordinator")]
use crate::tasks::finalise::json::{JsonSink, ResultColumn};
use crate::tasks::row_sink::partitioned::PartitionedParquetEncode;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::WcolResult;
use wcol_data::OwnedWcolBatch;
use wcol_data::RowBatchWcsEgress;
use wcol_parquet::{ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};

use crate::tasks::scan::combine::{route, RowHashes};
use crate::tasks::scan::program::RowSend;

/// What a sink, and the task writing rows through it, keep besides the rows: the egress's
/// tables of dictionary entries and rows sent, its queue and its frame's layout, and the
/// task's projection, steps and decoded program.
pub(crate) const SINK_BYTES: usize = 32 << 10;

/// The rows a Parquet sink holds for its row groups before it writes the largest out, whatever
/// a row group's row count: across every file a partitioned sink has open, or its one file. A
/// held cell takes about 9 bytes, so a row group of the default 65,536 rows of 105 columns
/// would hold 60 MiB, and a client may ask for any `u32` of rows.
pub(crate) const PARQUET_HELD_BYTES: usize = 16 << 20;

/// What a Parquet sink keeps past [`SINK_BYTES`], given batches of at most `batch` bytes. It
/// writes its held rows out once a batch takes them past [`PARQUET_HELD_BYTES`], so they reach
/// that and one batch. Writing them holds their columns at up to twice their length, the
/// encoded row group, and that row group again as it moves to the port: five times the held
/// bytes, as measured for 105 BIGINT columns (`wcol/tests/runtime/export_memory.rs`).
pub(crate) fn parquet_sink_bytes(batch: usize) -> Option<usize> {
    PARQUET_HELD_BYTES.checked_add(batch)?.checked_mul(5)
}

/// Where rows go (`RowSend`), each holding what waits for its ports.
pub(crate) enum RowSink {
    /// Row frames on port 0.
    Coordinator(RowBatchWcsEgress),
    /// Row frames tagged with their range, one port per range. A range no row reaches sends
    /// nothing, not even its end: its port just finishes.
    Ranges {
        plan: RangePartitionPlan,
        ports: Vec<PartPort>,
    },
    /// Row frames tagged with their partition, one port per partition: a row goes to the one
    /// its key hashes to ([`route`]). A partition no row reaches sends nothing, as a range.
    Hash {
        hashes: Box<RowHashes>,
        ports: Vec<PartPort>,
    },
    /// Parquet bytes on port 0: one file, or `partitioned.rs`'s frames for several.
    Parquet {
        file: ParquetFile,
        bytes: Vec<u8>,
        sent: usize,
    },
    /// Client JSON on port 0, printed as the port drains. Only the coordinator build links the
    /// writer: a root on a node sends row frames.
    #[cfg(feature = "coordinator")]
    Json(JsonSink),
    /// A resident k-means, as the host loads it: the rows' features, then the
    /// moments once they end. It writes no port; the host sends it commands instead.
    #[cfg(feature = "kmeans")]
    Resident(Box<crate::tasks::iterative::ResidentExec>),
}

/// A port of rows split by range or hash: its egress, and whether a row has reached it.
pub(crate) struct PartPort {
    egress: RowBatchWcsEgress,
    opened: bool,
}

pub(crate) enum ParquetFile {
    One(ParquetEncode),
    Partitioned(PartitionedParquetEncode),
}

impl ParquetFile {
    /// Push `batch`'s rows, then write held rows out past [`PARQUET_HELD_BYTES`]: one file's
    /// whole row group, as a partitioned sink writes its largest file's.
    fn push_rows(&mut self, batch: &OwnedWcolBatch) -> WcolResult<()> {
        match self {
            Self::One(encode) => {
                encode.push_rows(batch)?;
                if encode.held_bytes() > PARQUET_HELD_BYTES {
                    encode.write_held_rows()?;
                }
                Ok(())
            }
            Self::Partitioned(encode) => encode.push_rows(batch),
        }
    }

    fn finish(&mut self) -> WcolResult<()> {
        match self {
            Self::One(encode) => Ok(encode.finish_file()?),
            Self::Partitioned(encode) => encode.finish(),
        }
    }

    fn take_output(&mut self, out: &mut Vec<u8>) {
        match self {
            Self::One(encode) => encode.take_output(out),
            Self::Partitioned(encode) => encode.take_output(out),
        }
    }
}

/// The most row groups one Parquet output holds; a task reaches it only past 8,192 row groups.
const MAX_ROW_GROUPS: usize = 8_192;

/// The encoder's config: row groups of at most `row_group_rows`.
fn config(row_group_rows: u32) -> ParquetEncodeConfig {
    ParquetEncodeConfig {
        max_row_group_rows: row_group_rows as usize,
        max_row_groups: MAX_ROW_GROUPS,
    }
}

impl RowSink {
    /// Row frames on port 0, for the coordinator, each at most a `slot_bytes` slot.
    pub(crate) fn rows(slot_bytes: usize) -> Self {
        Self::Coordinator(RowBatchWcsEgress::with_frame_bytes(slot_bytes))
    }

    /// One Parquet file of `columns` on port 0, its row groups at most `row_group_rows`.
    pub(crate) fn parquet(
        columns: Vec<ParquetSinkColumn>,
        row_group_rows: u32,
    ) -> Result<Self, String> {
        let file = ParquetFile::One(ParquetEncode::open_typed(columns, config(row_group_rows))?);
        Ok(Self::Parquet {
            file,
            bytes: Vec::new(),
            sent: 0,
        })
    }

    /// Client JSON of `columns` on port 0, at most `row_cap` rows (0: no cap).
    #[cfg(feature = "coordinator")]
    pub(crate) fn json(columns: Vec<ResultColumn>, row_cap: u32) -> Self {
        Self::Json(JsonSink::new(columns, row_cap))
    }

    /// The sink for `send`, writing catalog `columns`: the program's, in order, its row
    /// frames each at most a `slot_bytes` slot.
    pub(crate) fn open(
        send: &RowSend,
        columns: &[u32],
        catalog: &[CatalogColumn],
        slot_bytes: usize,
    ) -> Result<Self, String> {
        Ok(match send {
            RowSend::Coordinator => Self::rows(slot_bytes),
            RowSend::Ranges { keys, splits } => {
                let partitions = u32::try_from(splits.len() + 1)
                    .map_err(|_| format!("{} range splits do not fit", splits.len()))?;
                let splits = splits
                    .iter()
                    .map(|split| split.iter().cloned().map(Some).collect())
                    .collect();
                let plan = RangePartitionPlan::new(keys.clone(), partitions, splits)?;
                Self::Ranges {
                    plan,
                    ports: part_ports(partitions, slot_bytes),
                }
            }
            RowSend::Hash { keys, partitions } => Self::Hash {
                hashes: Box::new(RowHashes::new(keys, catalog)?),
                ports: part_ports(*partitions, slot_bytes),
            },
            RowSend::Parquet {
                row_group_rows,
                columns: file,
                partition_columns,
            } => {
                let sink = export_sink_columns(file);
                if partition_columns.is_empty() {
                    return Self::parquet(sink, *row_group_rows);
                }
                let file = ParquetFile::Partitioned(
                    PartitionedParquetEncode::open(
                        sink,
                        columns,
                        partition_columns,
                        config(*row_group_rows),
                    )
                    .map_err(|why| why.to_string())?,
                );
                Self::Parquet {
                    file,
                    bytes: Vec::new(),
                    sent: 0,
                }
            }
            #[cfg(feature = "kmeans")]
            RowSend::Resident(config) => Self::Resident(Box::new(
                crate::tasks::iterative::ResidentExec::new(config.clone())?,
            )),
        })
    }

    pub(crate) fn ports(&self) -> u32 {
        match self {
            Self::Ranges { ports, .. } | Self::Hash { ports, .. } => ports.len() as u32,
            Self::Coordinator(_) | Self::Parquet { .. } => 1,
            #[cfg(feature = "coordinator")]
            Self::Json(_) => 1,
            #[cfg(feature = "kmeans")]
            Self::Resident(_) => 0,
        }
    }

    /// How many times over a batch pushed may hold its text at once
    /// ([`OwnedWcolBatch::text_bytes`]): the batch, its dictionary ids sent as plain values
    /// or not; the batch and its ranges' parts as it splits; and the batch and its rows held
    /// for Parquet, five times over as they are written ([`parquet_sink_bytes`]).
    pub(crate) fn text_copies(&self) -> usize {
        match self {
            Self::Coordinator(_) => 1,
            #[cfg(feature = "kmeans")]
            Self::Resident(_) => 1,
            #[cfg(feature = "coordinator")]
            Self::Json(_) => 1,
            Self::Ranges { .. } => 2,
            // And its keys written to hash them.
            Self::Hash { .. } => 3,
            Self::Parquet { .. } => 6,
        }
    }

    pub(crate) fn push(&mut self, batch: OwnedWcolBatch) -> WcolResult<()> {
        match self {
            Self::Coordinator(egress) => egress.push_batch(batch),
            Self::Ranges { plan, ports } => push_parts(ports, split_owned_batch(plan, &batch)?),
            // A key's rows are spread over every scan's row groups, so a part's dictionary
            // ids are few of its entries: sent plain until the whole dictionary pays, as the
            // coordinator's rows are, not as each part's own chunk of entries.
            Self::Hash { hashes, ports } => {
                let parts = split_by_hash(hashes, ports.len(), &batch)?;
                for (rows, port) in parts.into_iter().zip(ports.iter_mut()) {
                    if rows.row_count() > 0 {
                        port.egress.push_batch(rows)?;
                        port.opened = true;
                    }
                }
                Ok(())
            }
            Self::Parquet { file, bytes, .. } => {
                file.push_rows(&batch)?;
                file.take_output(bytes);
                Ok(())
            }
            #[cfg(feature = "coordinator")]
            Self::Json(json) => {
                json.push(batch);
                Ok(())
            }
            #[cfg(feature = "kmeans")]
            Self::Resident(resident) => resident.load_batch(&batch),
        }
    }

    pub(crate) fn end(&mut self) -> WcolResult<()> {
        match self {
            Self::Coordinator(egress) => egress.push_end(),
            Self::Ranges { ports, .. } | Self::Hash { ports, .. } => {
                for (part, port) in ports.iter_mut().enumerate() {
                    if port.opened {
                        port.egress.push_end_partition(part as u32)?;
                    }
                }
                Ok(())
            }
            Self::Parquet { file, bytes, .. } => {
                file.finish()?;
                file.take_output(bytes);
                Ok(())
            }
            #[cfg(feature = "coordinator")]
            Self::Json(json) => {
                json.end();
                Ok(())
            }
            #[cfg(feature = "kmeans")]
            Self::Resident(resident) => resident.finish_load(),
        }
    }

    /// The first port with bytes waiting.
    pub(crate) fn pending_port(&self) -> Option<u32> {
        match self {
            Self::Coordinator(egress) => egress.has_pending_output().then_some(0),
            Self::Ranges { ports, .. } | Self::Hash { ports, .. } => ports
                .iter()
                .position(|port| port.egress.has_pending_output())
                .map(|port| port as u32),
            Self::Parquet { bytes, sent, .. } => (*sent < bytes.len()).then_some(0),
            #[cfg(feature = "coordinator")]
            Self::Json(json) => json.pending().then_some(0),
            #[cfg(feature = "kmeans")]
            Self::Resident(_) => None,
        }
    }

    pub(crate) fn write(&mut self, port: u32, out: &mut [u8]) -> WcolResult<usize> {
        match self {
            Self::Coordinator(egress) if port == 0 => egress.poll_write(out),
            Self::Ranges { ports, .. } | Self::Hash { ports, .. }
                if (port as usize) < ports.len() =>
            {
                ports[port as usize].egress.poll_write(out)
            }
            Self::Parquet { bytes, sent, .. } if port == 0 => {
                let n = (bytes.len() - *sent).min(out.len());
                out[..n].copy_from_slice(&bytes[*sent..*sent + n]);
                *sent += n;
                if *sent == bytes.len() {
                    bytes.clear();
                    *sent = 0;
                }
                Ok(n)
            }
            #[cfg(feature = "coordinator")]
            Self::Json(json) if port == 0 => json.write(out),
            _ => Err(format!("the scan sends no port {port}").into()),
        }
    }
}

/// `partitions` ports of row frames, each at most a `slot_bytes` slot, none reached yet.
fn part_ports(partitions: u32, slot_bytes: usize) -> Vec<PartPort> {
    (0..partitions)
        .map(|_| PartPort {
            egress: RowBatchWcsEgress::with_frame_bytes(slot_bytes),
            opened: false,
        })
        .collect()
}

/// Send each of `parts` on its port, tagged with its partition: none of an empty part.
fn push_parts(ports: &mut [PartPort], parts: Vec<OwnedWcolBatch>) -> WcolResult<()> {
    for (part, (rows, port)) in parts.into_iter().zip(ports.iter_mut()).enumerate() {
        if rows.row_count() == 0 {
            continue;
        }
        port.egress.push_batch_partition(rows, part as u32)?;
        port.opened = true;
    }
    Ok(())
}

/// `batch`'s selected rows split over `partitions` by their keys' hashes: one batch each.
fn split_by_hash(
    hashes: &mut RowHashes,
    partitions: usize,
    batch: &OwnedWcolBatch,
) -> WcolResult<Vec<OwnedWcolBatch>> {
    let mut staging = vec![Vec::new(); partitions];
    let mask = batch.effective_selection_mask();
    let rows: Vec<u32> = (0..batch.row_count())
        .filter(|&row| mask.is_selected(row))
        .map(|row| row as u32)
        .collect();
    if rows.is_empty() {
        return Ok(split_rows(batch, staging)?);
    }
    let mut columns = Vec::new();
    let view = batch.view_with(&mut columns);
    for (&row, &hash) in rows.iter().zip(hashes.hash(&view, &rows)?) {
        staging[route(hash, partitions as u32) as usize].push(row as usize);
    }
    Ok(split_rows(batch, staging)?)
}

#[cfg(feature = "kmeans")]
impl RowSink {
    /// The resident k-means the rows load into, if they stay here.
    pub(crate) fn resident(&self) -> Option<&crate::tasks::iterative::ResidentExec> {
        match self {
            Self::Resident(resident) => Some(resident),
            Self::Coordinator(_)
            | Self::Ranges { .. }
            | Self::Hash { .. }
            | Self::Parquet { .. } => None,
            #[cfg(feature = "coordinator")]
            Self::Json(_) => None,
        }
    }

    pub(crate) fn resident_mut(&mut self) -> Option<&mut crate::tasks::iterative::ResidentExec> {
        match self {
            Self::Resident(resident) => Some(resident),
            Self::Coordinator(_)
            | Self::Ranges { .. }
            | Self::Hash { .. }
            | Self::Parquet { .. } => None,
            #[cfg(feature = "coordinator")]
            Self::Json(_) => None,
        }
    }
}

pub mod partitioned;
#[cfg(test)]
mod tests;
