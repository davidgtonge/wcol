//! The query finaliser's Parquet concat: one opcode-11 program that copies every shard's
//! row groups, in shard order, into one file without decoding a page.

use compact_parquet_thrift::encode::{ChunkStats, ValueRange};
use wcol_data::catalog::CatalogColumn;
use wcol_data::catalog::{ColumnKind, Logical};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::tasks::page_copy::program::{
    encode_page_copy, CopiedChunk, CopiedRowGroup, PageCopyProgram,
};
use wcol_parquet::codec::Codec;
use wcol_parquet::footer_plan::{Leaf, Plan};
use wcol_parquet::physical_type::{INT32, INT64};

/// [`concat_program`], encoded.
pub fn concat_program_from_footers(footers: &[Plan]) -> WcolResult<Vec<u8>> {
    encode_page_copy(&concat_program(footers)?)
}

/// The program for the shards whose footers are `footers`; input `i` of the program is
/// `footers[i]`, and each source row group becomes one output row group.
pub fn concat_program(footers: &[Plan]) -> WcolResult<PageCopyProgram> {
    let codec = validate(footers)?;
    let mut row_groups = Vec::new();
    for (input, plan) in footers.iter().enumerate() {
        let input = u16::try_from(input).map_err(|_| bad_input("too many concat inputs"))?;
        for row_group in 0..row_group_count(plan) {
            row_groups.push(copy_row_group(plan, input, row_group)?);
        }
    }
    Ok(PageCopyProgram {
        inputs: footers.len(),
        columns: catalog(&footers[0].leaves),
        codec,
        row_groups,
    })
}

/// What the footers of the shards of a [`concat_program`] say of each chunk's values, in the
/// program's order.
pub fn chunk_stats(footers: &[Plan]) -> impl Iterator<Item = ChunkStats> + '_ {
    footers.iter().flat_map(|plan| {
        plan.chunks.iter().map(|chunk| ChunkStats {
            null_count: chunk.null_count.and_then(|nulls| i64::try_from(nulls).ok()),
            range: (chunk.min_i64.zip(chunk.max_i64)).and_then(|(min, max)| {
                value_range(plan.leaves[chunk.leaf as usize].physical, min, max)
            }),
        })
    })
}

/// The range of a column of integers, or of booleans (0), stored as `physical`.
fn value_range(physical: i32, min: i64, max: i64) -> Option<ValueRange> {
    Some(match physical {
        0 => ValueRange::Bool {
            min: min != 0,
            max: max != 0,
        },
        INT32 => ValueRange::I32 {
            min: min.try_into().ok()?,
            max: max.try_into().ok()?,
        },
        INT64 => ValueRange::I64 { min, max },
        _ => return None,
    })
}

/// Shards that do not concatenate are the job's data, not the planner's.
fn bad_input(message: impl Into<std::borrow::Cow<'static, str>>) -> WcolError {
    WcolError::new(ErrorClass::BadInput, message)
}

/// Page copy takes only what the shard writer produces: one schema, one codec, which it returns,
/// and no page indexes.
fn validate(footers: &[Plan]) -> WcolResult<Codec> {
    let Some(first) = footers.first() else {
        return Err(bad_input("concat requires at least one footer"));
    };
    // Page copy writes a footer of its own, which annotates no other type.
    let annotated = |leaf: &&Leaf| {
        !matches!(
            leaf.logical,
            Logical::None | Logical::String | Logical::Date | Logical::Timestamp { .. }
        )
    };
    if let Some(leaf) = first.leaves.iter().find(annotated) {
        return Err(bad_input(format!(
            "column {} is {}, which page copy cannot annotate",
            leaf.name, leaf.logical
        )));
    }
    let codec = footers.iter().flat_map(|plan| &plan.chunks).next();
    let codec = codec.map_or(Codec::Uncompressed.code(), |chunk| chunk.pages.codec);
    let written = Codec::from_code(codec)
        .filter(|codec| matches!(codec, Codec::Uncompressed | Codec::Snappy))
        .ok_or_else(|| bad_input(format!("concat of files in codec {codec}")))?;
    for (index, plan) in footers.iter().enumerate() {
        if plan.leaves != first.leaves {
            return Err(bad_input(format!(
                "input {index} schema differs from input 0"
            )));
        }
        for chunk in &plan.chunks {
            if chunk.has_page_index {
                return Err(bad_input(format!(
                    "input {index} row group {}: column indexes or bloom filters must be stripped before compaction",
                    chunk.row_group
                )));
            }
            if chunk.pages.codec != codec {
                return Err(bad_input(format!(
                    "input {index} row group {} is in codec {}, input 0 in {codec}",
                    chunk.row_group, chunk.pages.codec
                )));
            }
        }
    }
    Ok(written)
}

fn row_group_count(plan: &Plan) -> u32 {
    plan.chunks
        .iter()
        .map(|c| c.row_group + 1)
        .max()
        .unwrap_or(0)
}

fn copy_row_group(plan: &Plan, input: u16, row_group: u32) -> WcolResult<CopiedRowGroup> {
    // By search, as a footer's chunks are in row group and leaf order: a wide file has very many.
    let chunk = |leaf: usize| {
        (plan.chunks)
            .binary_search_by_key(&(row_group, leaf), |c| (c.row_group, c.leaf as usize))
            .map(|at| &plan.chunks[at])
            .map_err(|_| {
                bad_input(format!(
                    "input {input} row group {row_group} has no leaf {leaf}"
                ))
            })
    };
    let chunks = (0..plan.leaves.len())
        .map(|leaf| {
            let chunk = chunk(leaf)?;
            Ok(CopiedChunk {
                start: chunk.pages.start,
                dictionary: chunk.pages.dictionary.unwrap_or(0),
                compressed: chunk.pages.len,
                uncompressed: chunk.pages.uncompressed,
            })
        })
        .collect::<WcolResult<_>>()?;
    Ok(CopiedRowGroup {
        input,
        rows: i64::try_from(plan.row_groups[row_group as usize]).map_err(|_| {
            bad_input(format!(
                "input {input} row group {row_group} has too many rows"
            ))
        })?,
        chunks,
    })
}

fn catalog(leaves: &[Leaf]) -> Vec<CatalogColumn> {
    leaves
        .iter()
        .map(|leaf| CatalogColumn {
            name: leaf.name.clone(),
            kind: ColumnKind::Number,
            physical: leaf.physical,
            type_length: leaf.type_length.unwrap_or(-1),
            logical: leaf.logical,
            max_def: leaf.max_def,
            max_rep: leaf.max_rep,
            // Page copy decodes no value.
            null_free: false,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use wcol_exec::program::PlanCursor;
    use wcol_exec::tasks::page_copy::program::decode_page_copy;
    use wcol_parquet::open_plan;

    /// The fixture's footer as one of our own shards: page copy only takes the uncompressed
    /// files the shard writer produces. No page is read here.
    fn shard_plan() -> Plan {
        let path =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/flat.parquet");
        let (_, mut plan) = open_plan(&path).unwrap();
        for chunk in &mut plan.chunks {
            chunk.pages.codec = 0;
            chunk.has_page_index = false;
        }
        plan
    }

    /// A chunk's footer names one codec for all its pages, so a file joins only files of one, and
    /// of those the shard writer has.
    #[test]
    fn shards_are_all_in_one_codec_the_writer_has() {
        let in_codec = |codec: Codec| {
            let mut plan = shard_plan();
            for chunk in &mut plan.chunks {
                chunk.pages.codec = codec.code();
            }
            plan
        };
        let [plain, snappy, gzip] = [Codec::Uncompressed, Codec::Snappy, Codec::Gzip].map(in_codec);
        assert!(concat_program_from_footers(&[snappy.clone(), snappy.clone()]).is_ok());
        let mixed = concat_program_from_footers(&[plain, snappy]).unwrap_err();
        assert_eq!(mixed.class(), ErrorClass::BadInput);
        assert_eq!(
            mixed.as_str(),
            "input 1 row group 0 is in codec 1, input 0 in 0"
        );
        assert!(concat_program_from_footers(&[gzip]).is_err());
    }

    #[test]
    fn each_shards_row_groups_follow_the_shard_before() {
        let plan = shard_plan();
        let wire = concat_program_from_footers(&[plan.clone(), plan.clone()]).unwrap();
        let program = decode_page_copy(&mut PlanCursor::new(&wire[6..])).unwrap();
        let groups = row_group_count(&plan) as usize;
        let inputs: Vec<u16> = program.row_groups.iter().map(|group| group.input).collect();
        assert_eq!(inputs, [vec![0; groups], vec![1; groups]].concat());
    }
}
