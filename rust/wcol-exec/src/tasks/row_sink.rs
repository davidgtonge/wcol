//! Where a task's rows go: row frames for the coordinator, row frames by range or by key hash,
//! Parquet bytes, client JSON (a root on the coordinator's slot, or on the native host), or a
//! resident k-means (the `kmeans` feature). The scan task's row output and the finaliser's row
//! tail both write through it, so both write the same bytes for the same rows.

use std::collections::VecDeque;

use crate::kernels::range::{split_owned_batch, split_rows, RangePartitionPlan};
#[cfg(feature = "coordinator")]
use crate::program::result_columns::ResultColumn;
use crate::tasks::finalise::coordinator::{export_sink_columns, ExportFormat};
#[cfg(feature = "coordinator")]
use crate::tasks::finalise::json::JsonSink;
use crate::tasks::row_sink::partitioned::PartitionedParquetEncode;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::WcolResult;
use wcol_data::{mask, OwnedWcolBatch, RowBatchWcsEgress, SendDictionaries, WcolBatch};
use wcol_parquet::{ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};

use crate::tasks::output::combine::{route, RowHashes};
use crate::tasks::scan::program::told::Told;
use crate::tasks::scan::program::RowSend;

/// What a sink, and the task writing rows through it, keep besides the rows: the egress's
/// tables of dictionary entries and rows sent, its queue and its frame's layout, and the
/// task's projection, steps and decoded program.
pub(crate) const SINK_BYTES: usize = 32 << 10;

/// What a Parquet sink writing `format` keeps past [`SINK_BYTES`], given batches of at most
/// `batch` bytes. It encodes its held rows once a batch takes them past the format's
/// `held_bytes`, across every file a partitioned sink has open, so they reach that and one batch.
/// Without that limit a row group of 65,536 rows of 105 columns would hold 60 MiB, at about 9
/// bytes a cell, and a client may ask for any `u32` of rows. Encoding them holds their columns at
/// up to twice their length, the encoded pages, and those again as they move to the port: five
/// times the held bytes, as measured for 105 BIGINT columns
/// (`wcol/tests/runtime/export_memory.rs`). A row group of several pages a column holds those up
/// to its own bytes, and dictionary ids as many until it ends.
pub(crate) fn parquet_sink_bytes(format: ExportFormat, batch: usize) -> Option<usize> {
    let held = (format.held_bytes as usize).checked_add(batch)?;
    let row_group = (format.row_group_bytes as usize).checked_mul(2)?;
    held.checked_mul(5)?.checked_add(row_group)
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
    /// Row frames, one port per partition: a row goes to the one
    /// its key hashes to ([`route`]). A partition no row reaches sends nothing, as a range.
    Hash {
        hashes: Box<RowHashes>,
        ports: Vec<PartPort>,
        tells: Option<Told>,
    },
    /// Parquet bytes on port 0: one file, or `partitioned.rs`'s frames for several.
    Parquet {
        file: ParquetFile,
        /// The bytes to send, none of them empty, and how many of the first have gone.
        pieces: VecDeque<Vec<u8>>,
        sent: usize,
    },
    /// Client JSON on port 0, printed as the port drains. Workers' node builds do not link the
    /// writer: a root there sends row frames.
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
    fn push_rows(&mut self, batch: &OwnedWcolBatch) -> WcolResult<()> {
        match self {
            Self::One(encode) => encode.push_rows(batch),
            Self::Partitioned(encode) => encode.push_rows(batch),
        }
    }

    fn finish(&mut self) -> WcolResult<()> {
        match self {
            Self::One(encode) => encode.finish_file(),
            Self::Partitioned(encode) => encode.finish(),
        }
    }

    /// The bytes not yet taken, in pieces that follow each other: none of them empty.
    fn take_pieces(&mut self) -> Vec<Vec<u8>> {
        match self {
            Self::One(encode) => encode.take_pieces(),
            Self::Partitioned(encode) => {
                let mut frames = Vec::new();
                encode.take_output(&mut frames);
                Vec::from_iter((!frames.is_empty()).then_some(frames))
            }
        }
    }
}

/// The most row groups one Parquet output holds; a task reaches it only past 8,192 row groups.
const MAX_ROW_GROUPS: usize = 8_192;

/// The encoder's config for a file of `format`.
fn config(format: ExportFormat) -> ParquetEncodeConfig {
    ParquetEncodeConfig {
        max_row_group_rows: format.row_group_rows as usize,
        max_row_groups: MAX_ROW_GROUPS,
        codec: format.codec,
        held_bytes: format.held_bytes as usize,
        row_group_bytes: format.row_group_bytes as usize,
    }
}

impl RowSink {
    /// Row frames on port 0, for the coordinator, each at most a `slot_bytes` slot.
    pub(crate) fn rows(slot_bytes: usize) -> Self {
        Self::Coordinator(RowBatchWcsEgress::with_frame_bytes(slot_bytes))
    }

    /// One Parquet file of `columns` on port 0.
    pub(crate) fn parquet(
        columns: Vec<ParquetSinkColumn>,
        format: ExportFormat,
    ) -> WcolResult<Self> {
        let file = ParquetFile::One(ParquetEncode::open_typed(columns, config(format))?);
        Ok(Self::Parquet {
            file,
            pieces: VecDeque::new(),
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
    ) -> WcolResult<Self> {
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
                    ports: part_ports(partitions, slot_bytes, SendDictionaries::Referenced),
                }
            }
            RowSend::Hash {
                keys,
                partitions,
                tells,
            } => Self::Hash {
                hashes: Box::new(RowHashes::new(keys, catalog)?),
                tells: tells.clone(),
                // A key's rows are spread over every scan's row groups, so a part's
                // dictionary ids are few of its entries: sent plain until the whole
                // dictionary pays, as the coordinator's rows are, not as each part's own
                // chunk of entries.
                ports: part_ports(*partitions, slot_bytes, SendDictionaries::Whole),
            },
            RowSend::Parquet {
                format,
                columns: file,
                partition_columns,
            } => {
                let sink = export_sink_columns(file);
                if partition_columns.is_empty() {
                    return Self::parquet(sink, *format);
                }
                let file = ParquetFile::Partitioned(PartitionedParquetEncode::open(
                    sink,
                    columns,
                    partition_columns,
                    config(*format),
                )?);
                Self::Parquet {
                    file,
                    pieces: VecDeque::new(),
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
    /// ([`wcol_data::WcolBatch::text_bytes`]): the batch, its dictionary ids sent as plain values
    /// or not, or its parts by hash; the batch and its ranges' parts as it splits; and the batch
    /// and its rows held for Parquet, five times over as they are written ([`parquet_sink_bytes`]).
    pub(crate) fn text_copies(&self) -> usize {
        match self {
            Self::Coordinator(_) => 1,
            #[cfg(feature = "kmeans")]
            Self::Resident(_) => 1,
            #[cfg(feature = "coordinator")]
            Self::Json(_) => 1,
            Self::Hash { .. } => 1,
            Self::Ranges { .. } => 2,
            Self::Parquet { .. } => 6,
        }
    }

    /// Push the rows of a lent `view` that `selected` keeps (mask words; all without), and say
    /// how many. Rows split by hash are copied once, each to its part's batch.
    pub(crate) fn push_selected(
        &mut self,
        view: &WcolBatch<'_>,
        selected: Option<&[u32]>,
    ) -> WcolResult<usize> {
        if let Self::Hash {
            hashes,
            ports,
            tells,
        } = self
        {
            tells
                .iter()
                .try_for_each(|tells| tells.add(view, selected))?;
            return push_by_hash(hashes, ports, view, selected);
        }
        let batch = OwnedWcolBatch::from_view(view, selected)?;
        let rows = batch.row_count();
        if rows > 0 {
            self.push(batch)?;
        }
        Ok(rows)
    }

    pub(crate) fn push(&mut self, batch: OwnedWcolBatch) -> WcolResult<()> {
        match self {
            Self::Coordinator(egress) => egress.push_batch(batch),
            Self::Ranges { plan, ports } => push_parts(ports, split_owned_batch(plan, batch)?),
            Self::Hash { .. } => {
                let mut columns = Vec::new();
                self.push_selected(&batch.view_with(&mut columns), None)
                    .map(drop)
            }
            Self::Parquet { file, pieces, .. } => {
                file.push_rows(&batch)?;
                pieces.extend(file.take_pieces());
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
                let mut opened = ports.iter_mut().filter(|port| port.opened);
                opened.try_for_each(|port| port.egress.push_end())
            }
            Self::Parquet { file, pieces, .. } => {
                file.finish()?;
                pieces.extend(file.take_pieces());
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
            Self::Parquet { pieces, .. } => (!pieces.is_empty()).then_some(0),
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
            Self::Parquet { pieces, sent, .. } if port == 0 => {
                let mut written = 0;
                while let Some(piece) = pieces.front() {
                    let n = (piece.len() - *sent).min(out.len() - written);
                    out[written..written + n].copy_from_slice(&piece[*sent..*sent + n]);
                    written += n;
                    *sent += n;
                    if *sent < piece.len() {
                        break;
                    }
                    pieces.pop_front();
                    *sent = 0;
                }
                Ok(written)
            }
            #[cfg(feature = "coordinator")]
            Self::Json(json) if port == 0 => json.write(out),
            _ => Err(format!("the scan sends no port {port}").into()),
        }
    }
}

/// `partitions` ports of row frames, each at most a `slot_bytes` slot, none reached yet.
fn part_ports(partitions: u32, slot_bytes: usize, send: SendDictionaries) -> Vec<PartPort> {
    (0..partitions)
        .map(|part| PartPort {
            egress: RowBatchWcsEgress::of_partition(part, slot_bytes, send),
            opened: false,
        })
        .collect()
}

/// Send each of `parts` on its port: none of an empty part.
fn push_parts(ports: &mut [PartPort], parts: Vec<OwnedWcolBatch>) -> WcolResult<()> {
    for (rows, port) in parts.into_iter().zip(ports) {
        if rows.row_count() == 0 {
            continue;
        }
        port.egress.push_batch(rows)?;
        port.opened = true;
    }
    Ok(())
}

/// Send the rows of `view` that `selected` keeps (mask words; all without), each on the port its
/// keys' hash routes to, and say how many they are. A call of its own: within its caller, whose
/// other loops then share its registers, it took 0.4 to 0.8% more of a join's instructions.
#[inline(never)]
fn push_by_hash(
    hashes: &mut RowHashes,
    ports: &mut [PartPort],
    view: &WcolBatch<'_>,
    selected: Option<&[u32]>,
) -> WcolResult<usize> {
    let rows: Vec<u32> = match selected {
        Some(words) => {
            let mut rows = Vec::with_capacity(mask::count(words) as usize);
            mask::for_each_set(words, |row| rows.push(row as u32));
            rows
        }
        None => (0..view.row_count as u32).collect(),
    };
    if rows.is_empty() {
        return Ok(0);
    }
    let hashes = hashes.hash(view, &rows)?;
    let partitions = ports.len() as u32;
    let part = |hash: u64| route(hash, partitions) as usize;
    // Each list has room for just its rows, as the task's floor counts them.
    let mut sizes = vec![0; ports.len()];
    for &hash in hashes {
        sizes[part(hash)] += 1;
    }
    let mut parts: Vec<Vec<usize>> = sizes.into_iter().map(Vec::with_capacity).collect();
    for (&row, &hash) in rows.iter().zip(hashes) {
        parts[part(hash)].push(row as usize);
    }
    push_parts(ports, split_rows(view, parts)?)?;
    Ok(rows.len())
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
