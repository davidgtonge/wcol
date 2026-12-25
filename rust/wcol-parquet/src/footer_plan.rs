//! The footer plan the planner reads: the scanner's checked footer, and what each column
//! chunk's footer entry says beside where its pages are.

use std::cmp::Ordering;
use std::sync::Arc;

use crate::footer;
pub use crate::footer::Leaf;
use compact_parquet_thrift::parquet::ColumnChunkInfo;
use wcol_data::catalog::PhysicalType;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Chunk {
    pub leaf: u32,
    pub row_group: u32,
    /// Where its pages are, as the scanner reads them.
    pub pages: footer::Chunk,
    /// Footer points at a column index, offset index or bloom filter. Readers ignore them;
    /// page-copy compaction rejects them because copied pages would make them stale.
    pub has_page_index: bool,
    /// Integer min from column chunk statistics, when the physical type is BOOLEAN/INT32/INT64.
    pub min_i64: Option<i64>,
    /// Integer max from column chunk statistics, when the physical type is BOOLEAN/INT32/INT64.
    pub max_i64: Option<i64>,
    /// Footer `distinct_count` for this chunk, when present and non-negative.
    pub distinct_count: Option<u64>,
    /// Footer `null_count` for this chunk, when present and non-negative.
    pub null_count: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct Plan {
    pub rows: u64,
    pub leaves: Vec<Leaf>,
    /// Each leaf's `field_id`, by which a table format names its column.
    pub field_ids: Vec<Option<i32>>,
    /// Each row group's rows.
    pub row_groups: Vec<u64>,
    /// The rows of each row group its table has deleted, by index, ascending; empty when it has
    /// deleted none of the file's. A footer knows of none.
    pub deleted: Vec<Arc<[u32]>>,
    /// In the footer's order: by row group, then by leaf.
    pub chunks: Vec<Chunk>,
    /// Each leaf's lexicographic min and max over its chunks' raw statistic bytes (FLOAT,
    /// DOUBLE, BYTE_ARRAY, …), where any chunk has them. Kept per leaf rather than per chunk,
    /// as only the leaf's bounds are read: a footer of many row groups would copy each chunk's.
    pub min_bytes: LeafByteBounds,
    pub max_bytes: LeafByteBounds,
}

/// The plan of the metadata of a file of `file_size` bytes, checked as the scanner reads it. The
/// metadata ends where the file's last 8 bytes, its length and magic, start.
pub fn plan_footer(metadata: &[u8], file_size: u64) -> Result<Plan, FooterPlanError> {
    let data_end = file_size
        .checked_sub(8)
        .and_then(|end| end.checked_sub(metadata.len() as u64))
        .ok_or(footer::FooterError::Trailer)?;
    let (mut min_bytes, mut max_bytes) = (Vec::new(), Vec::new());
    let footer = footer::map_chunks(metadata, data_end, |info, pages| {
        let leaf = info.index as usize;
        if leaf >= min_bytes.len() {
            min_bytes.resize(leaf + 1, None);
            max_bytes.resize(leaf + 1, None);
        }
        let (min, max) = stat_bytes(info);
        if let Some(min) = min.filter(|value| !value.is_empty()) {
            narrow(&mut min_bytes[leaf], min, Ordering::Less);
        }
        if let Some(max) = max.filter(|value| !value.is_empty()) {
            narrow(&mut max_bytes[leaf], max, Ordering::Greater);
        }
        chunk(info, pages)
    })?;
    min_bytes.resize(footer.leaves.len(), None);
    max_bytes.resize(footer.leaves.len(), None);
    Ok(Plan {
        rows: footer.rows,
        leaves: footer.leaves,
        field_ids: footer.field_ids,
        row_groups: footer.row_groups,
        deleted: Vec::new(),
        chunks: footer.chunks,
        min_bytes,
        max_bytes,
    })
}

/// Move `bound` to `value` when `value` sorts `past` it (before it for a min, after it for a
/// max), reusing the bound's buffer.
fn narrow(bound: &mut Option<Vec<u8>>, value: &[u8], past: Ordering) {
    match bound {
        Some(current) if value.cmp(current) == past => {
            current.clear();
            current.extend_from_slice(value);
        }
        Some(_) => {}
        None => *bound = Some(value.to_vec()),
    }
}

/// A chunk's raw min and max statistics: the current fields, else the deprecated ones.
fn stat_bytes<'a>(info: &ColumnChunkInfo<'a>) -> (Option<&'a [u8]>, Option<&'a [u8]>) {
    (info.min_value.or(info.min), info.max_value.or(info.max))
}

fn chunk(info: &ColumnChunkInfo<'_>, pages: footer::Chunk) -> Chunk {
    let (min, max) = stat_bytes(info);
    let physical = info.physical_type.and_then(PhysicalType::from_code);
    Chunk {
        leaf: info.index,
        row_group: info.row_group,
        pages,
        has_page_index: info.offset_index_offset.is_some()
            || info.column_index_offset.is_some()
            || info.bloom_filter_offset.is_some(),
        min_i64: int_stat(physical, min),
        max_i64: int_stat(physical, max),
        distinct_count: info
            .distinct_count
            .and_then(|count| u64::try_from(count).ok()),
        null_count: info.null_count.and_then(|count| u64::try_from(count).ok()),
    }
}

fn int_stat(physical: Option<PhysicalType>, bytes: Option<&[u8]>) -> Option<i64> {
    let bytes = bytes?;
    match physical? {
        PhysicalType::Boolean if bytes.len() == 1 => Some(i64::from(bytes[0])),
        PhysicalType::Int32 if bytes.len() == 4 => {
            Some(i32::from_le_bytes(bytes.try_into().ok()?) as i64)
        }
        PhysicalType::Int64 if bytes.len() == 8 => Some(i64::from_le_bytes(bytes.try_into().ok()?)),
        _ => None,
    }
}

/// Global integer min/max per leaf from footer chunk statistics, when present. These take
/// the chunks borrowed, as a table's span several footers.
pub fn leaf_int_bounds(leaves: &[Leaf], chunks: &[&Chunk]) -> (Vec<Option<i64>>, Vec<Option<i64>>) {
    let count = leaves.len();
    let mut mins = vec![None; count];
    let mut maxs = vec![None; count];
    for chunk in chunks {
        let index = chunk.leaf as usize;
        if index >= count {
            continue;
        }
        if let Some(value) = chunk.min_i64 {
            mins[index] = Some(mins[index].map_or(value, |current: i64| current.min(value)));
        }
        if let Some(value) = chunk.max_i64 {
            maxs[index] = Some(maxs[index].map_or(value, |current: i64| current.max(value)));
        }
    }
    (mins, maxs)
}

/// Whether each leaf's chunks all count no NULL in their statistics. These take the chunks
/// borrowed, as a table's span several footers.
pub fn leaf_null_free(leaves: &[Leaf], chunks: &[&Chunk]) -> Vec<bool> {
    let mut free = vec![true; leaves.len()];
    for chunk in chunks {
        if let Some(free) = free.get_mut(chunk.leaf as usize) {
            *free &= chunk.null_count == Some(0);
        }
    }
    free
}

/// One optional byte bound per leaf.
pub type LeafByteBounds = Vec<Option<Vec<u8>>>;

/// Global lexicographic min/max of each of `leaves` leaves over a table's footers. Each bound is
/// copied once per footer that moves it.
pub fn leaf_byte_bounds(leaves: usize, plans: &[&Plan]) -> (LeafByteBounds, LeafByteBounds) {
    let fold = |of: fn(&Plan) -> &LeafByteBounds, past| {
        (0..leaves)
            .map(|leaf| {
                let mut bound = None;
                for value in plans
                    .iter()
                    .filter_map(|plan| of(plan).get(leaf)?.as_deref())
                {
                    narrow(&mut bound, value, past);
                }
                bound
            })
            .collect()
    };
    (
        fold(|plan| &plan.min_bytes, Ordering::Less),
        fold(|plan| &plan.max_bytes, Ordering::Greater),
    )
}

/// Largest dictionary page of each leaf, header included, or `None` when a chunk has none. A
/// cardinality signal for keys without statistics: a few hundred distinct strings fit a small
/// page, millions fill the writer's dictionary limit.
pub fn leaf_dictionary_bytes(leaves: &[Leaf], chunks: &[&Chunk]) -> Vec<Option<u64>> {
    by_leaf(leaves, chunks)
        .into_iter()
        .map(|chunks| {
            let mut largest = None;
            for chunk in chunks {
                largest = Some(largest.unwrap_or(0).max(chunk.pages.dictionary?));
            }
            largest
        })
        .collect()
}

/// Each leaf's chunks, in footer order: one pass over a table's chunks, where a pass for each
/// leaf took most of a plan's time on a footer of many row groups.
fn by_leaf<'a>(leaves: &[Leaf], chunks: &[&'a Chunk]) -> Vec<Vec<&'a Chunk>> {
    let mut grouped = vec![Vec::new(); leaves.len()];
    for &chunk in chunks {
        if let Some(group) = grouped.get_mut(chunk.leaf as usize) {
            group.push(chunk);
        }
    }
    grouped
}

/// Tightest safe distinct-count upper bound per leaf, from footer statistics. `None` means
/// that leaf has no bound the planner should trust.
pub fn leaf_distinct_upper(leaves: &[Leaf], chunks: &[&Chunk]) -> Vec<Option<u64>> {
    leaves
        .iter()
        .zip(by_leaf(leaves, chunks))
        .map(|(leaf, chunks)| {
            if chunks.is_empty() {
                return None;
            }
            let mut bound: Option<u64> = None;
            if leaf.physical == PhysicalType::Boolean {
                bound = Some(2);
            }
            if chunks.iter().all(|chunk| chunk.distinct_count.is_some()) {
                let sum = chunks.iter().fold(0u64, |total, chunk| {
                    total.saturating_add(chunk.distinct_count.unwrap_or(0))
                });
                bound = Some(bound.map_or(sum, |known| known.min(sum)));
            }
            if matches!(leaf.physical, PhysicalType::Int32 | PhysicalType::Int64)
                && chunks
                    .iter()
                    .all(|chunk| chunk.min_i64.is_some() && chunk.max_i64.is_some())
            {
                let min = chunks.iter().filter_map(|chunk| chunk.min_i64).min();
                let max = chunks.iter().filter_map(|chunk| chunk.max_i64).max();
                if let (Some(min), Some(max)) = (min, max) {
                    if max >= min {
                        let domain = (i128::from(max) - i128::from(min) + 1)
                            .clamp(0, i128::from(u64::MAX))
                            as u64;
                        bound = Some(bound.map_or(domain, |known| known.min(domain)));
                    }
                }
            }
            bound
        })
        .collect()
}

/// Why a file has no footer plan.
#[derive(Debug)]
pub enum FooterPlanError {
    /// A footer whose length does not fit a `usize`.
    TooLarge,
    Footer(crate::footer::FooterError),
    Io(std::io::Error),
    Thrift(compact_parquet_thrift::Error),
}

impl std::fmt::Display for FooterPlanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooLarge => f.write_str("footer larger than address space"),
            Self::Footer(err) => write!(f, "parquet footer {err:?}"),
            Self::Io(err) => write!(f, "{err}"),
            Self::Thrift(err) => write!(f, "thrift {err:?}"),
        }
    }
}

impl std::error::Error for FooterPlanError {}

impl From<FooterPlanError> for wcol_data::error::WcolError {
    fn from(value: FooterPlanError) -> Self {
        use wcol_data::error::ErrorClass;
        let class = match value {
            FooterPlanError::Io(_) => ErrorClass::Retryable,
            // A valid file, which WCOL does not read.
            FooterPlanError::TooLarge
            | FooterPlanError::Footer(footer::FooterError::ExternalFile) => ErrorClass::Refused,
            FooterPlanError::Footer(_) | FooterPlanError::Thrift(_) => ErrorClass::BadInput,
        };
        Self::new(class, value.to_string())
    }
}

impl From<compact_parquet_thrift::Error> for FooterPlanError {
    fn from(err: compact_parquet_thrift::Error) -> Self {
        Self::Thrift(err)
    }
}

impl From<crate::footer::FooterError> for FooterPlanError {
    fn from(err: crate::footer::FooterError) -> Self {
        Self::Footer(err)
    }
}

impl From<std::io::Error> for FooterPlanError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

#[cfg(not(target_arch = "wasm32"))]
use std::fs::File;
#[cfg(not(target_arch = "wasm32"))]
use std::io::{Read, Seek, SeekFrom};

/// A file's footer plan, and the file.
#[cfg(not(target_arch = "wasm32"))]
pub fn open_plan(path: &std::path::Path) -> Result<(File, Plan), FooterPlanError> {
    let mut file = File::open(path)?;
    let size = file.metadata()?.len();
    let mut tail = [0u8; 8];
    file.seek(SeekFrom::End(-8))?;
    file.read_exact(&mut tail)?;
    let range = crate::footer::metadata_range(size, &tail)?;
    let len = usize::try_from(range.end - range.start).map_err(|_| FooterPlanError::TooLarge)?;
    let mut metadata = vec![0u8; len];
    file.seek(SeekFrom::Start(range.start))?;
    file.read_exact(&mut metadata)?;
    let plan = plan_footer(&metadata, size)?;
    Ok((file, plan))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::footer::FooterError;
    use wcol_data::error::{ErrorClass, WcolError};

    fn classed(error: FooterPlanError) -> (ErrorClass, String) {
        let error = WcolError::from(error);
        (error.class(), error.to_string())
    }

    #[test]
    fn chunks_in_another_file_are_refused() {
        assert_eq!(
            classed(FooterError::ExternalFile.into()),
            (ErrorClass::Refused, "parquet footer ExternalFile".into())
        );
    }

    #[test]
    fn a_footer_larger_than_the_address_space_is_refused() {
        assert_eq!(
            classed(FooterPlanError::TooLarge),
            (
                ErrorClass::Refused,
                "footer larger than address space".into()
            )
        );
    }

    #[test]
    fn a_damaged_footer_is_bad_input() {
        assert_eq!(
            classed(FooterError::Trailer.into()),
            (ErrorClass::BadInput, "parquet footer Trailer".into())
        );
    }

    /// As `footer::read` gives a physical type, and a chunk's codec, of a code the format does
    /// not define.
    #[test]
    fn a_code_the_format_does_not_define_is_bad_input() {
        assert_eq!(
            classed(FooterError::Schema.into()),
            (ErrorClass::BadInput, "parquet footer Schema".into())
        );
        let chunk = FooterError::Chunk {
            row_group: 1,
            column: 2,
        };
        let text = "parquet footer Chunk { row_group: 1, column: 2 }";
        assert_eq!(classed(chunk.into()), (ErrorClass::BadInput, text.into()));
    }
}
