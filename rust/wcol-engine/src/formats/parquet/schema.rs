use compact_parquet_thrift::parquet::{footer_range, scan_footer, ColumnChunkInfo};
use compact_parquet_thrift::{Reader, WireType};

use super::Error;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Leaf {
    pub name: String,
    pub physical: i32,
    pub type_length: i32,
    pub max_def: u8,
    pub max_rep: u8,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Chunk {
    pub leaf: u32,
    pub row_group: u32,
    pub codec: i32,
    pub num_values: i64,
    /// Absolute file offset of the first page in the column chunk.
    pub start: u64,
    pub compressed_size: u64,
    pub uncompressed_size: u64,
    /// Footer reported a dictionary page for this column chunk, where one can be.
    pub has_dictionary: bool,
    /// Compressed bytes of the dictionary page (header included), from the footer's page
    /// offsets. A cardinality signal for keys without statistics: a few hundred distinct
    /// strings fit a small page, millions fill the writer's dictionary limit.
    pub dictionary_bytes: Option<u64>,
    /// The encodings its data pages may use, as scanner v2's footer has them
    /// (`wcol_scanner_v2::footer::Chunk::encodings`).
    pub encodings: Option<u64>,
    /// Footer points at a column index, offset index or bloom filter. Readers ignore them;
    /// page-copy compaction rejects them because copied pages would make them stale.
    pub has_page_index: bool,
    /// Row-group `num_rows` from the footer, shared by every column in the group.
    pub rows: i64,
    /// Integer min from column chunk statistics, when the physical type is BOOLEAN/INT32/INT64.
    pub min_i64: Option<i64>,
    /// Integer max from column chunk statistics, when the physical type is BOOLEAN/INT32/INT64.
    pub max_i64: Option<i64>,
    /// Raw min/max statistic bytes (FLOAT, DOUBLE, BYTE_ARRAY, …) when the footer provides them.
    pub min_bytes: Option<Vec<u8>>,
    pub max_bytes: Option<Vec<u8>>,
    /// Footer `distinct_count` for this chunk, when present and non-negative.
    pub distinct_count: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct Plan {
    pub rows: i64,
    pub leaves: Vec<Leaf>,
    pub chunks: Vec<Chunk>,
}

pub fn footer_span(file_size: u64, tail: &[u8; 8]) -> Result<(u64, u64), Error> {
    let range = footer_range(file_size, tail)?;
    let len = range.end.checked_sub(range.start).ok_or(Error::BadFooter)?;
    Ok((range.start, len))
}

pub fn plan_footer(footer: &[u8]) -> Result<Plan, Error> {
    let leaves = schema_leaves(footer)?;
    if leaves.is_empty() {
        return Err(Error::Message("parquet file has no columns"));
    }
    let mut chunks = Vec::new();
    let mut failure = None;
    let summary = scan_footer(footer, |column| {
        match owned_chunk(&column) {
            Ok(chunk) => chunks.push(chunk),
            Err(err) => failure = Some(err),
        }
        Ok(())
    })?;
    if let Some(err) = failure {
        return Err(err);
    }
    if chunks.len() % leaves.len() != 0 {
        return Err(Error::Message(
            "column chunks are not a multiple of schema leaves",
        ));
    }
    for (index, chunk) in chunks.iter_mut().enumerate() {
        chunk.leaf = (index % leaves.len()) as u32;
    }
    Ok(Plan {
        rows: summary.num_rows.unwrap_or(0),
        leaves,
        chunks,
    })
}

fn owned_chunk(column: &ColumnChunkInfo<'_>) -> Result<Chunk, Error> {
    if column.external_file.is_some() {
        return Err(Error::Message(
            "external parquet column files are not supported",
        ));
    }
    let data = column
        .data_page_offset
        .ok_or(Error::Message("column has no data page"))?;
    let data =
        u64::try_from(data).map_err(|_| Error::Message("column chunk offset is negative"))?;
    if column.compressed_size.unwrap_or(-1) < 0 {
        return Err(Error::Message("column chunk offset is negative"));
    }
    // Scanner v2's rule, so that both scanners read the same bytes: a dictionary offset counts
    // only where a dictionary page can be.
    let dictionary = column
        .dictionary_page_offset
        .and_then(|dict| u64::try_from(dict).ok());
    let start = wcol_scanner_v2::footer::chunk_start(data, dictionary);
    let rows = column
        .row_group_rows
        .ok_or(Error::Message("row group has no num_rows"))?;
    if rows < 0 {
        return Err(Error::Message("row group num_rows is negative"));
    }
    Ok(Chunk {
        leaf: column.index,
        row_group: column.row_group,
        codec: column.codec.unwrap_or(0),
        num_values: column.num_values.unwrap_or(0),
        start,
        compressed_size: column.compressed_size.unwrap_or(0) as u64,
        uncompressed_size: column.uncompressed_size.unwrap_or(0) as u64,
        has_dictionary: start < data,
        dictionary_bytes: (start < data).then_some(data - start),
        encodings: wcol_scanner_v2::footer::chunk_encodings(column),
        has_page_index: column.offset_index_offset.is_some()
            || column.column_index_offset.is_some()
            || column.bloom_filter_offset.is_some(),
        rows,
        min_i64: int_stat(column.physical_type, column.min_value.or(column.min)),
        max_i64: int_stat(column.physical_type, column.max_value.or(column.max)),
        min_bytes: owned_stat_bytes(column.min_value.or(column.min)),
        max_bytes: owned_stat_bytes(column.max_value.or(column.max)),
        distinct_count: column
            .distinct_count
            .and_then(|count| u64::try_from(count).ok()),
    })
}

fn owned_stat_bytes(bytes: Option<&[u8]>) -> Option<Vec<u8>> {
    bytes
        .filter(|value| !value.is_empty())
        .map(|value| value.to_vec())
}

fn int_stat(physical: Option<i32>, bytes: Option<&[u8]>) -> Option<i64> {
    let bytes = bytes?;
    match physical? {
        0 if bytes.len() == 1 => Some(i64::from(bytes[0])),
        1 if bytes.len() == 4 => Some(i32::from_le_bytes(bytes.try_into().ok()?) as i64),
        2 if bytes.len() == 8 => Some(i64::from_le_bytes(bytes.try_into().ok()?)),
        _ => None,
    }
}

/// Tightest safe distinct-count upper bound per leaf, from footer statistics.
/// `None` means that leaf has no bound the planner should trust.
/// Global integer min/max per leaf from footer chunk statistics, when present.
pub fn leaf_int_bounds(plan: &Plan) -> (Vec<Option<i64>>, Vec<Option<i64>>) {
    let count = plan.leaves.len();
    let mut mins = vec![None; count];
    let mut maxs = vec![None; count];
    for chunk in &plan.chunks {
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

/// One optional byte bound per leaf.
pub type LeafByteBounds = Vec<Option<Vec<u8>>>;

/// Global lexicographic min/max per leaf from footer chunk statistics, when present.
pub fn leaf_byte_bounds(plan: &Plan) -> (LeafByteBounds, LeafByteBounds) {
    let count = plan.leaves.len();
    let mut mins: LeafByteBounds = vec![None; count];
    let mut maxs: LeafByteBounds = vec![None; count];
    for chunk in &plan.chunks {
        let index = chunk.leaf as usize;
        if index >= count {
            continue;
        }
        if let Some(value) = &chunk.min_bytes {
            mins[index] = Some(match mins[index].take() {
                None => value.clone(),
                Some(current) => {
                    if value < &current {
                        value.clone()
                    } else {
                        current
                    }
                }
            });
        }
        if let Some(value) = &chunk.max_bytes {
            maxs[index] = Some(match maxs[index].take() {
                None => value.clone(),
                Some(current) => {
                    if value > &current {
                        value.clone()
                    } else {
                        current
                    }
                }
            });
        }
    }
    (mins, maxs)
}

/// Largest dictionary page of each leaf, or `None` when a chunk has no dictionary page.
pub fn leaf_dictionary_bytes(plan: &Plan) -> Vec<Option<u64>> {
    (0..plan.leaves.len())
        .map(|index| {
            let mut largest = None;
            for chunk in plan
                .chunks
                .iter()
                .filter(|chunk| chunk.leaf as usize == index)
            {
                largest = Some(largest.unwrap_or(0).max(chunk.dictionary_bytes?));
            }
            largest
        })
        .collect()
}

pub fn leaf_distinct_upper(plan: &Plan) -> Vec<Option<u64>> {
    plan.leaves
        .iter()
        .enumerate()
        .map(|(index, leaf)| {
            let chunks: Vec<&Chunk> = plan
                .chunks
                .iter()
                .filter(|chunk| chunk.leaf as usize == index)
                .collect();
            if chunks.is_empty() {
                return None;
            }
            let mut bound: Option<u64> = None;
            if leaf.physical == 0 {
                bound = Some(2);
            }
            if chunks.iter().all(|chunk| chunk.distinct_count.is_some()) {
                let sum = chunks.iter().fold(0u64, |total, chunk| {
                    total.saturating_add(chunk.distinct_count.unwrap_or(0))
                });
                bound = Some(bound.map_or(sum, |known| known.min(sum)));
            }
            if matches!(leaf.physical, 1 | 2)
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

struct Element {
    name: String,
    physical: Option<i32>,
    type_length: Option<i32>,
    repetition: Option<i32>,
    num_children: Option<i32>,
}

fn schema_leaves(footer: &[u8]) -> Result<Vec<Leaf>, Error> {
    let mut reader = Reader::new(footer);
    let mut root = reader.structure()?;
    let mut elements = Vec::new();
    while let Some(field) = root.next_field()? {
        if field.id != 2 {
            root.skip(field.kind)?;
            continue;
        }
        field.expect(WireType::List)?;
        let list = root.list_header()?;
        if list.element != WireType::Struct {
            return Err(Error::Message("schema list is not structs"));
        }
        for _ in 0..list.len {
            elements.push(read_element(&mut root)?);
        }
    }
    if elements.is_empty() {
        return Err(Error::Message("parquet file has no schema"));
    }
    let mut leaves = Vec::new();
    let mut index = 0;
    walk(&elements, &mut index, 0, 0, None, &mut leaves)?;
    if index != elements.len() {
        return Err(Error::Message("schema walk did not consume every element"));
    }
    Ok(leaves)
}

fn read_element(reader: &mut Reader<'_>) -> Result<Element, Error> {
    let mut element = reader.structure()?;
    let mut out = Element {
        name: String::new(),
        physical: None,
        type_length: None,
        repetition: None,
        num_children: None,
    };
    while let Some(field) = element.next_field()? {
        match field.id {
            1 => {
                field.expect(WireType::I32)?;
                out.physical = Some(element.i32()?);
            }
            2 => {
                field.expect(WireType::I32)?;
                out.type_length = Some(element.i32()?);
            }
            3 => {
                field.expect(WireType::I32)?;
                out.repetition = Some(element.i32()?);
            }
            4 => {
                field.expect(WireType::Binary)?;
                let name = element.binary()?;
                out.name = std::str::from_utf8(name)
                    .map_err(|_| Error::Message("schema name is not utf-8"))?
                    .to_string();
            }
            5 => {
                field.expect(WireType::I32)?;
                out.num_children = Some(element.i32()?);
            }
            _ => element.skip(field.kind)?,
        }
    }
    Ok(out)
}

/// Deepest group nesting a footer may declare. Each level is one stack frame of [`walk`], and
/// a hostile footer can chain thousands; real schemas nest a handful deep.
const MAX_SCHEMA_DEPTH: usize = 64;

/// Flatten the schema tree below `elements[*index]`. `depth` is `None` for the root.
fn walk(
    elements: &[Element],
    index: &mut usize,
    def: u8,
    rep: u8,
    depth: Option<usize>,
    leaves: &mut Vec<Leaf>,
) -> Result<(), Error> {
    let element = elements
        .get(*index)
        .ok_or(Error::Message("schema ended early"))?;
    *index += 1;
    let mut def = def;
    let mut rep = rep;
    if depth.is_some() {
        match element.repetition {
            Some(1) => {
                def = def
                    .checked_add(1)
                    .ok_or(Error::Message("definition level overflow"))?
            }
            Some(2) => {
                def = def
                    .checked_add(1)
                    .ok_or(Error::Message("definition level overflow"))?;
                rep = rep
                    .checked_add(1)
                    .ok_or(Error::Message("repetition level overflow"))?;
            }
            Some(0) | None => {}
            Some(_) => return Err(Error::Message("unsupported repetition type")),
        }
    }
    let children = element.num_children.unwrap_or(0);
    if children == 0 {
        leaves.push(Leaf {
            name: element.name.clone(),
            physical: element.physical.unwrap_or(-1),
            type_length: element.type_length.unwrap_or(-1),
            max_def: def,
            max_rep: rep,
        });
        return Ok(());
    }
    let child_depth = depth.map_or(0, |d| d + 1);
    if child_depth >= MAX_SCHEMA_DEPTH {
        return Err(Error::Message("schema nests too deeply"));
    }
    for _ in 0..children {
        walk(elements, index, def, rep, Some(child_depth), leaves)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chain(groups: usize) -> Vec<Element> {
        let group = |children| Element {
            name: "g".into(),
            physical: None,
            type_length: None,
            repetition: Some(0),
            num_children: Some(children),
        };
        let mut elements: Vec<Element> = (0..groups).map(|_| group(1)).collect();
        elements.push(group(0));
        elements
    }

    fn leaves(elements: &[Element]) -> Result<Vec<Leaf>, Error> {
        let mut leaves = Vec::new();
        walk(elements, &mut 0, 0, 0, None, &mut leaves)?;
        Ok(leaves)
    }

    /// Some writers give chunks without a dictionary page a dictionary offset of 0. Such a
    /// chunk starts at its data page and has no dictionary, as scanner v2 reads it: before,
    /// the engine read it from the file's first byte.
    #[test]
    #[cfg(not(target_arch = "wasm32"))]
    fn a_dictionary_offset_of_zero_is_no_dictionary() {
        use compact_parquet_thrift::encode::{
            scratch_len, write_footer, write_magic, write_row_group, ChunkPlace, Column,
            ColumnValues, RowGroupFooter, UNCOMPRESSED,
        };
        let values: Vec<i64> = (1..=1000).collect();
        let columns = [Column {
            name: "v",
            rows: values.len(),
            codec: UNCOMPRESSED,
            present: None,
            values: ColumnValues::I64(&values),
        }];
        let mut file = vec![0u8; 64 << 10];
        let magic = write_magic(&mut file).unwrap();
        let mut places = [ChunkPlace::default()];
        let mut scratch = vec![0u8; scratch_len(values.len(), 8 * values.len()).unwrap()];
        let pages = write_row_group(
            &mut file[magic..],
            1000,
            &columns,
            &mut places,
            &mut scratch,
            &mut [],
        )
        .unwrap();
        let place = &mut places[0];
        assert_eq!(place.dictionary_page_offset, None);
        place.offset += magic as u64;
        place.data_page_offset += magic as u64;
        place.dictionary_page_offset = Some(0);
        let data = place.data_page_offset;
        let end = magic + pages;
        let group = RowGroupFooter {
            num_rows: 1000,
            columns: &columns,
            places: &places,
        };
        let footer = write_footer(&mut file[end..], &columns, &[group]).unwrap();
        file.truncate(end + footer);
        let path = std::env::temp_dir().join(format!(
            "wcol-dictionary-offset-zero-{}.parquet",
            std::process::id()
        ));
        std::fs::write(&path, &file).unwrap();
        let plan = crate::formats::parquet::open_plan(&path).map(|(_, plan)| plan);
        let sum = crate::formats::parquet::aggregate_column(&path, "v").map(|agg| agg.sum);
        std::fs::remove_file(&path).unwrap();
        let chunk = &plan.unwrap().chunks[0];
        assert_eq!(chunk.start, data);
        assert!(!chunk.has_dictionary);
        assert_eq!(chunk.dictionary_bytes, None);
        assert_eq!(sum.unwrap(), crate::formats::parquet::Sum::Int(500_500));
    }

    #[test]
    fn schema_nesting_is_capped_before_the_stack() {
        assert_eq!(leaves(&chain(8)).unwrap().len(), 1);
        let err = leaves(&chain(100_000)).unwrap_err();
        assert!(err.to_string().contains("nests too deeply"), "{err}");
    }
}
