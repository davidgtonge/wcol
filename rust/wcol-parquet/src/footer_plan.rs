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
    /// The least and greatest of its integers or booleans, by its statistics ([`int_range`]),
    /// where the file's writer is to be believed ([`PageRanges`]).
    pub int_range: Option<(i64, i64)>,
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
    /// Each leaf's. Kept per leaf rather than per chunk, as only the leaf's are read: a footer
    /// of many row groups would copy each chunk's texts.
    pub split_hints: Vec<SplitHint>,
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
    let mut split_hints = Vec::new();
    let mut footer = footer::map_chunks(metadata, data_end, |info, pages| {
        let leaf = info.index as usize;
        if leaf >= split_hints.len() {
            split_hints.resize(leaf + 1, SplitHint::Unknown);
        }
        let physical = info.physical_type.and_then(PhysicalType::from_code);
        let (min, max) = stat_bytes(info);
        split_hints[leaf].widen(physical, min, max);
        chunk(info, pages)
    })?;
    split_hints.resize(footer.leaves.len(), SplitHint::Unknown);
    // Of a TIMESTAMP, an integer, so its hint is unknown already.
    for leaf in footer.misstated_leaves() {
        for chunk in footer.chunks_of(leaf) {
            chunk.int_range = None;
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
        split_hints,
    })
}

/// Where to split a range sort by a leaf's values: between the least and the greatest that its
/// statistics name. Good for nothing else, as it proves nothing of the rows: a chunk without
/// statistics may hold others. An integer's bounds are proof, so of a type of their own
/// ([`leaf_int_ranges`]).
#[derive(Clone, Debug, Default, PartialEq)]
pub enum SplitHint {
    #[default]
    Unknown,
    /// Of a FLOAT or DOUBLE, ordered as numbers: never NaN, which has no place among them.
    Float(Bounds<f64>),
    /// Of a byte array, ordered by its bytes.
    Bytes(Bounds<Vec<u8>>),
}

/// A least and a greatest value, each if the statistics say.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bounds<T> {
    pub min: Option<T>,
    pub max: Option<T>,
}

impl<T> Bounds<T> {
    const UNKNOWN: Self = Self {
        min: None,
        max: None,
    };
}

impl SplitHint {
    /// Take in a chunk's raw least and greatest statistics, of its `physical` type. One that no
    /// value of the type is stored as says nothing, and nor does an empty byte array, which some
    /// writers give for one they left out.
    fn widen(&mut self, physical: Option<PhysicalType>, min: Option<&[u8]>, max: Option<&[u8]>) {
        match physical {
            Some(physical @ (PhysicalType::Float | PhysicalType::Double)) => {
                let [min, max] = [min, max].map(|bytes| float_stat(physical, bytes?));
                self.widen_floats(min, max);
            }
            Some(PhysicalType::ByteArray | PhysicalType::FixedLenByteArray) => {
                let [min, max] = [min, max].map(|bytes| bytes.filter(|bytes| !bytes.is_empty()));
                self.widen_bytes(min, max);
            }
            _ => {}
        }
    }

    /// Take in another file's of the same leaf.
    fn merge(&mut self, other: &Self) {
        match other {
            Self::Unknown => {}
            Self::Float(Bounds { min, max }) => self.widen_floats(*min, *max),
            Self::Bytes(Bounds { min, max }) => self.widen_bytes(min.as_deref(), max.as_deref()),
        }
    }

    fn widen_floats(&mut self, least: Option<f64>, most: Option<f64>) {
        if least.is_none() && most.is_none() {
            return;
        }
        if *self == Self::Unknown {
            *self = Self::Float(Bounds::UNKNOWN);
        }
        if let Self::Float(Bounds { min, max }) = self {
            let past = |held: Option<f64>, value: f64, order| {
                held.is_none_or(|held| value.partial_cmp(&held) == Some(order))
            };
            *min = least.filter(|&v| past(*min, v, Ordering::Less)).or(*min);
            *max = most.filter(|&v| past(*max, v, Ordering::Greater)).or(*max);
        }
    }

    fn widen_bytes(&mut self, least: Option<&[u8]>, most: Option<&[u8]>) {
        if least.is_none() && most.is_none() {
            return;
        }
        if *self == Self::Unknown {
            *self = Self::Bytes(Bounds::UNKNOWN);
        }
        if let Self::Bytes(Bounds { min, max }) = self {
            narrow(min, least, Ordering::Less);
            narrow(max, most, Ordering::Greater);
        }
    }
}

/// Move `bound` to `value` when `value` sorts `past` it (before it for a min, after it for a
/// max), reusing the bound's buffer.
fn narrow(bound: &mut Option<Vec<u8>>, value: Option<&[u8]>, past: Ordering) {
    let Some(value) = value else {
        return;
    };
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
        int_range: int_range(int_stat(physical, min), int_stat(physical, max)),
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

/// The number a FLOAT or DOUBLE statistic stores: `None` of one of another width, and of NaN.
fn float_stat(physical: PhysicalType, bytes: &[u8]) -> Option<f64> {
    let value = match physical {
        PhysicalType::Float => f64::from(f32::from_le_bytes(bytes.try_into().ok()?)),
        PhysicalType::Double => f64::from_le_bytes(bytes.try_into().ok()?),
        _ => return None,
    };
    (!value.is_nan()).then_some(value)
}

/// A chunk's integer bounds, read as signed, as the scanner widens INT32 and INT64: `None`
/// when the footer lacks one, or gives a max below the min.
pub fn int_range(min: Option<i64>, max: Option<i64>) -> Option<(i64, i64)> {
    min.zip(max).filter(|(min, max)| min <= max)
}

/// The least and greatest integer of each of `leaves` leaves over a table's footers, as proof: no
/// row holds one outside them. So a leaf has them only where every chunk does, but for chunks of
/// NULLs alone.
pub fn leaf_int_ranges(leaves: usize, plans: &[&Plan]) -> Vec<Option<(i64, i64)>> {
    let mut ranges: Vec<Option<(i64, i64)>> = vec![None; leaves];
    let mut covered = vec![true; leaves];
    for plan in plans {
        for chunk in &plan.chunks {
            let leaf = chunk.leaf as usize;
            let Some(range) = ranges.get_mut(leaf) else {
                continue;
            };
            match chunk.int_range {
                Some((least, most)) => {
                    let (min, max) = range.unwrap_or((least, most));
                    *range = Some((min.min(least), max.max(most)));
                }
                None => covered[leaf] &= plan.holds_no_value(chunk),
            }
        }
    }
    let known = ranges.into_iter().zip(covered);
    known
        .map(|(range, covered)| range.filter(|_| covered))
        .collect()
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

/// The split hint of each of `leaves` leaves over a table's footers.
pub fn leaf_split_hints(leaves: usize, plans: &[&Plan]) -> Vec<SplitHint> {
    let mut all = vec![SplitHint::Unknown; leaves];
    for plan in plans {
        for (hint, of_plan) in all.iter_mut().zip(&plan.split_hints) {
            hint.merge(of_plan);
        }
    }
    all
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
            if matches!(leaf.physical, PhysicalType::Int32 | PhysicalType::Int64) {
                let range = chunks
                    .iter()
                    .try_fold((i64::MAX, i64::MIN), |range, chunk| {
                        let (min, max) = chunk.int_range?;
                        Some((range.0.min(min), range.1.max(max)))
                    });
                if let Some((min, max)) = range {
                    let domain = max.abs_diff(min).saturating_add(1);
                    bound = Some(bound.map_or(domain, |known| known.min(domain)));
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
        let chunk = |(row_group, &(_, min, max, null_count))| Chunk {
            leaf: 0,
            row_group,
            pages: footer::Chunk::ABSENT,
            has_page_index: false,
            int_range: int_range(min, max),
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
            split_hints: vec![SplitHint::Unknown],
        }
    }

    #[test]
    fn a_leaf_has_a_range_only_where_it_covers_every_value() {
        let known = (5, Some(1), Some(5), None);
        // Beside a row group of known bounds, in its file and in another.
        let beside = |group: Group| {
            let of_one = leaf_int_ranges(1, &[&int_plan(&[known, group])]);
            let files = [int_plan(&[known]), int_plan(&[group])];
            assert_eq!(leaf_int_ranges(1, &[&files[0], &files[1]]), of_one);
            of_one[0]
        };
        assert_eq!(beside((3, Some(-2), Some(4), Some(1))), Some((-2, 5)));
        assert_eq!(beside((3, None, None, Some(3))), Some((1, 5)), "NULLs");
        assert_eq!(beside((0, None, None, None)), Some((1, 5)), "no rows");
        assert_eq!(beside((3, None, None, None)), None, "no statistics");
        assert_eq!(beside((3, None, None, Some(2))), None, "one value");
        assert_eq!(beside((3, Some(2), None, Some(0))), None, "no greatest");
        assert_eq!(beside((3, None, Some(2), Some(0))), None, "no least");
        assert_eq!(beside((3, Some(4), Some(2), Some(0))), None, "crossed");
        let nulls = int_plan(&[(3, None, None, Some(3))]);
        assert_eq!(leaf_int_ranges(1, &[&nulls]), [None]);
        assert_eq!(leaf_int_ranges(1, &[]), [None]);
    }

    #[test]
    fn bounds_across_the_sign_bit_are_not_trusted() {
        assert_eq!(int_range(Some(5), Some(-1)), None);
        assert_eq!(int_range(Some(-3), Some(7)), Some((-3, 7)));
    }

    /// Of chunks' least and greatest `stats`, in one file and in a file each.
    fn split_hint(physical: PhysicalType, stats: &[(&[u8], &[u8])]) -> SplitHint {
        let mut one = SplitHint::Unknown;
        let files: Vec<Plan> = (stats.iter())
            .map(|&(min, max)| {
                one.widen(Some(physical), Some(min), Some(max));
                let mut file = int_plan(&[]);
                file.split_hints[0].widen(Some(physical), Some(min), Some(max));
                file
            })
            .collect();
        let files: Vec<&Plan> = files.iter().collect();
        assert_eq!(leaf_split_hints(1, &files), [one.clone()]);
        one
    }

    fn doubles(stats: &[(f64, f64)]) -> SplitHint {
        let bytes: Vec<_> = (stats.iter())
            .map(|(min, max)| (min.to_le_bytes(), max.to_le_bytes()))
            .collect();
        let stats: Vec<(&[u8], &[u8])> = (bytes.iter())
            .map(|(min, max)| (min.as_slice(), max.as_slice()))
            .collect();
        split_hint(PhysicalType::Double, &stats)
    }

    /// As little-endian bytes, 1.0 sorts before 0.1, and a negative number after both.
    #[test]
    fn floats_are_ordered_as_numbers() {
        let between = |min: f64, max: f64| {
            SplitHint::Float(Bounds {
                min: Some(min),
                max: Some(max),
            })
        };
        assert_eq!(doubles(&[(1.0, 1.0), (0.1, 0.1)]), between(0.1, 1.0));
        assert_eq!(doubles(&[(0.1, 0.1), (1.0, 1.0)]), between(0.1, 1.0));
        assert_eq!(doubles(&[(1.0, 2.0), (-3.0, -2.0)]), between(-3.0, 2.0));
        assert_eq!(doubles(&[(-0.0, 0.0), (0.0, -0.0)]), between(0.0, 0.0));
        let floats = [1.0f32, 0.1].map(f32::to_le_bytes);
        let stats = floats.each_ref().map(|v| (v.as_slice(), v.as_slice()));
        let least = f64::from(0.1f32);
        assert_eq!(split_hint(PhysicalType::Float, &stats), between(least, 1.0));
        // NaN has no place among numbers, whichever chunk has it.
        let nan = (f64::NAN, f64::NAN);
        assert_eq!(doubles(&[nan, (1.0, 2.0), nan]), between(1.0, 2.0));
        assert_eq!(doubles(&[nan]), SplitHint::Unknown);
    }

    #[test]
    fn a_statistic_of_no_value_says_nothing() {
        let short = split_hint(PhysicalType::Double, &[(&[0; 4], &[0; 9])]);
        assert_eq!(short, SplitHint::Unknown);
        let text = split_hint(PhysicalType::ByteArray, &[(b"", b"b"), (b"a", b"ab")]);
        let bounds = Bounds {
            min: Some(b"a".to_vec()),
            max: Some(b"b".to_vec()),
        };
        assert_eq!(text, SplitHint::Bytes(bounds));
        let int = split_hint(PhysicalType::Int64, &[(&[1; 8], &[2; 8])]);
        assert_eq!(int, SplitHint::Unknown, "a range, leaf_int_ranges'");
    }
}
