//! The footer plan the planner reads: the scanner's checked footer, and what each column
//! chunk's footer entry says beside where its pages are.

use std::cmp::Ordering;
use std::sync::Arc;

pub use crate::footer::Leaf;
use crate::footer::{self, PageRanges};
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
    /// Integer min from column chunk statistics, when the physical type is BOOLEAN/INT32/INT64
    /// and the file's writer is to be believed ([`PageRanges`]).
    pub min_i64: Option<i64>,
    /// Integer max from column chunk statistics, as its min.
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

impl Plan {
    /// Whether `chunk`, one of its own, is known to hold NULLs alone, so that a lack of bounds
    /// leaves no value out.
    pub fn holds_no_value(&self, chunk: &Chunk) -> bool {
        match self.row_groups.get(chunk.row_group as usize) {
            Some(0) => true,
            rows => rows.is_some() && rows == chunk.null_count.as_ref(),
        }
    }
}

/// The plan of the metadata of a file of `file_size` bytes, checked as the scanner reads it. The
/// metadata ends where the file's last 8 bytes, its length and magic, start.
pub fn plan_footer(metadata: &[u8], file_size: u64) -> Result<Plan, FooterPlanError> {
    let data_end = file_size
        .checked_sub(8)
        .and_then(|end| end.checked_sub(metadata.len() as u64))
        .ok_or(footer::FooterError::Trailer)?;
    let (mut min_bytes, mut max_bytes) = (Vec::new(), Vec::new());
    let mut footer = footer::map_chunks(metadata, data_end, |info, pages| {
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
    for leaf in footer.misstated_leaves() {
        (min_bytes[leaf], max_bytes[leaf]) = (None, None);
        for chunk in footer.chunks_of(leaf) {
            (chunk.min_i64, chunk.max_i64) = (None, None);
            chunk.pages.page_ranges = PageRanges::Ignored;
        }
    }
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

/// The least and the greatest value of a leaf, each if its statistics say.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Bounds<T> {
    pub min: Option<T>,
    pub max: Option<T>,
}

/// The least and greatest integer of each of `leaves` leaves over a table's footers, as proof: no
/// row holds one outside them. So a leaf has both only where the statistics of every chunk do,
/// but for chunks of NULLs alone, and its greatest is not below its least in any.
pub fn leaf_int_bounds(leaves: usize, plans: &[&Plan]) -> Vec<Bounds<i64>> {
    let mut all = vec![Bounds::default(); leaves];
    let mut covered = vec![true; leaves];
    for plan in plans {
        for chunk in &plan.chunks {
            let leaf = chunk.leaf as usize;
            let Some(Bounds { min, max }) = all.get_mut(leaf) else {
                continue;
            };
            match (chunk.min_i64, chunk.max_i64) {
                (Some(least), Some(most)) if least <= most => {
                    *min = Some(min.map_or(least, |current: i64| current.min(least)));
                    *max = Some(max.map_or(most, |current: i64| current.max(most)));
                }
                _ => covered[leaf] &= plan.holds_no_value(chunk),
            }
        }
    }
    for (bounds, covered) in all.iter_mut().zip(covered) {
        if !covered {
            *bounds = Bounds::default();
        }
    }
    all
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

/// Global lexicographic bounds of each of `leaves` leaves over a table's footers. Each is copied
/// once per footer that moves it.
pub fn leaf_byte_bounds(leaves: usize, plans: &[&Plan]) -> Vec<Bounds<Vec<u8>>> {
    let fold = |leaf: usize, of: fn(&Plan) -> &LeafByteBounds, past| {
        let mut bound = None;
        for value in plans
            .iter()
            .filter_map(|plan| of(plan).get(leaf)?.as_deref())
        {
            narrow(&mut bound, value, past);
        }
        bound
    };
    (0..leaves)
        .map(|leaf| Bounds {
            min: fold(leaf, |plan| &plan.min_bytes, Ordering::Less),
            max: fold(leaf, |plan| &plan.max_bytes, Ordering::Greater),
        })
        .collect()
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
    Footer(crate::footer::FooterError),
}

impl std::fmt::Display for FooterPlanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Footer(err) => write!(f, "Parquet footer: {err}"),
        }
    }
}

impl std::error::Error for FooterPlanError {}

impl From<FooterPlanError> for wcol_data::error::WcolError {
    fn from(value: FooterPlanError) -> Self {
        use wcol_data::error::ErrorClass;
        let class = match value {
            // A valid file, which WCOL does not read.
            FooterPlanError::Footer(footer::FooterError::ExternalFile) => ErrorClass::Refused,
            FooterPlanError::Footer(_) => ErrorClass::BadInput,
        };
        Self::new(class, value.to_string())
    }
}

impl From<crate::footer::FooterError> for FooterPlanError {
    fn from(err: crate::footer::FooterError) -> Self {
        Self::Footer(err)
    }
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
            (
                ErrorClass::Refused,
                "Parquet footer: column chunks are stored in another file".into()
            )
        );
    }

    #[test]
    fn a_damaged_footer_is_bad_input() {
        assert_eq!(
            classed(FooterError::Trailer.into()),
            (
                ErrorClass::BadInput,
                "Parquet footer: the file does not end in PAR1 after a footer length that fits the file"
                    .into()
            )
        );
    }

    /// The words are for the file's sender: none is a Rust name of ours, as `Footer(Thrift(..))`.
    #[test]
    fn every_failure_says_what_is_wrong_in_words() {
        let thrift = compact_parquet_thrift::Error::EndOfInput;
        let told = [
            (
                FooterError::Thrift(thrift),
                "its Thrift is not well-formed: unexpected end of Thrift input",
            ),
            (
                FooterError::RowGroup(2),
                "row group 2 has a missing or negative row count, or not one chunk for each column",
            ),
            (
                FooterError::Chunk {
                    row_group: 1,
                    column: 3,
                },
                "the chunk of column 3 in row group 1 has an offset, size, codec or type that is \
                 missing or wrong, or lies outside the file's data",
            ),
            (
                FooterError::Rows,
                "the file's rows are not the sum of its row groups' rows",
            ),
        ];
        for (error, words) in told {
            let told = (ErrorClass::BadInput, format!("Parquet footer: {words}"));
            assert_eq!(classed(error.into()), told);
        }
    }

    /// As `footer::read` gives a physical type of a code the format does not define.
    #[test]
    fn a_physical_type_the_format_does_not_define_is_bad_input() {
        assert_eq!(
            classed(FooterError::Schema.into()),
            (
                ErrorClass::BadInput,
                "Parquet footer: the schema is missing or not one WCOL can read".into()
            )
        );
    }

    /// A row group of an INT32 leaf: its rows, and its footer's least, greatest and NULLs.
    type Group = (u64, Option<i64>, Option<i64>, Option<u64>);

    fn int_plan(groups: &[Group]) -> Plan {
        let chunk = |(row_group, &(_, min_i64, max_i64, null_count))| Chunk {
            leaf: 0,
            row_group,
            pages: footer::Chunk::ABSENT,
            has_page_index: false,
            min_i64,
            max_i64,
            distinct_count: None,
            null_count,
        };
        Plan {
            rows: groups.iter().map(|group| group.0).sum(),
            leaves: vec![Leaf::flat("x", crate::Physical::Int32, true)],
            field_ids: vec![None],
            row_groups: groups.iter().map(|group| group.0).collect(),
            deleted: Vec::new(),
            chunks: (0..).zip(groups).map(chunk).collect(),
            min_bytes: vec![None],
            max_bytes: vec![None],
        }
    }

    #[test]
    fn a_leaf_has_bounds_only_where_they_cover_every_value() {
        let known = (5, Some(1), Some(5), None);
        // Beside a row group of known bounds, in its file and in another.
        let beside = |group: Group| {
            let of_one = leaf_int_bounds(1, &[&int_plan(&[known, group])]);
            let files = [int_plan(&[known]), int_plan(&[group])];
            assert_eq!(leaf_int_bounds(1, &[&files[0], &files[1]]), of_one);
            (of_one[0].min, of_one[0].max)
        };
        let none = (None, None);
        assert_eq!(beside((3, Some(-2), Some(4), Some(1))), (Some(-2), Some(5)));
        assert_eq!(
            beside((3, None, None, Some(3))),
            (Some(1), Some(5)),
            "NULLs"
        );
        assert_eq!(beside((0, None, None, None)), (Some(1), Some(5)), "no rows");
        assert_eq!(beside((3, None, None, None)), none, "no statistics");
        assert_eq!(beside((3, None, None, Some(2))), none, "one value");
        assert_eq!(beside((3, Some(2), None, Some(0))), none, "no greatest");
        assert_eq!(beside((3, None, Some(2), Some(0))), none, "no least");
        assert_eq!(beside((3, Some(4), Some(2), Some(0))), none, "crossed");
        let nulls = int_plan(&[(3, None, None, Some(3))]);
        assert_eq!(leaf_int_bounds(1, &[&nulls]), [Bounds::default()]);
        assert_eq!(leaf_int_bounds(1, &[]), [Bounds::default()]);
    }
}
