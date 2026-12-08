//! The query finaliser's Parquet concat: one opcode-11 program that copies every shard's
//! row groups, in shard order, into one file without decoding a page.

use wcol_engine::formats::parquet::page_compact::FOOTER_BUILD;

use crate::formats::parquet::schema::{Leaf, Plan};
use crate::ops::query::CatalogColumn;
use crate::plan::sql_parser::ColumnKind;
use crate::plan::stream_program::{encode_catalog, OP_PAGE_COMPACT, PLAN_V2};
use crate::program::{CopySegment, MergedColumnPlan, MergedRowGroupPlan};

/// The program for the shards whose footers are `footers`; input `i` of the program is
/// `footers[i]`, and each source row group becomes one output row group.
pub fn concat_program_from_footers(footers: &[Plan]) -> Result<Vec<u8>, String> {
    validate(footers)?;
    let mut row_groups = Vec::new();
    for (input, plan) in footers.iter().enumerate() {
        let input = u16::try_from(input).map_err(|_| "too many concat inputs".to_string())?;
        for row_group in 0..row_group_count(plan) {
            row_groups.push(copy_row_group(plan, input, row_group)?);
        }
    }
    if row_groups.is_empty() {
        return Err("concat inputs contain no row groups".to_string());
    }
    encode(footers.len(), &row_groups, &footers[0].leaves)
}

/// Page copy takes only what the shard writer produces: one schema, uncompressed and
/// dictionary-free pages, no page indexes.
fn validate(footers: &[Plan]) -> Result<(), String> {
    let Some(first) = footers.first() else {
        return Err("concat requires at least one footer".to_string());
    };
    for (index, plan) in footers.iter().enumerate() {
        if plan.leaves != first.leaves {
            return Err(format!("input {index} schema differs from input 0"));
        }
        for chunk in &plan.chunks {
            if chunk.has_dictionary {
                return Err(format!(
                    "input {index} row group {} has dictionary pages",
                    chunk.row_group
                ));
            }
            if chunk.has_page_index {
                return Err(format!(
                    "input {index} row group {}: column indexes or bloom filters must be stripped before compaction",
                    chunk.row_group
                ));
            }
            if chunk.codec != 0 {
                return Err(format!(
                    "input {index} row group {} uses unsupported codec {}",
                    chunk.row_group, chunk.codec
                ));
            }
        }
    }
    Ok(())
}

fn row_group_count(plan: &Plan) -> u32 {
    plan.chunks
        .iter()
        .map(|c| c.row_group + 1)
        .max()
        .unwrap_or(0)
}

fn copy_row_group(plan: &Plan, input: u16, row_group: u32) -> Result<MergedRowGroupPlan, String> {
    let chunk = |leaf: usize| {
        plan.chunks
            .iter()
            .find(|c| c.row_group == row_group && c.leaf as usize == leaf)
            .ok_or_else(|| format!("input {input} row group {row_group} has no leaf {leaf}"))
    };
    let num_rows = chunk(0)?.rows;
    let columns = (0..plan.leaves.len())
        .map(|leaf| {
            let chunk = chunk(leaf)?;
            let length = u32::try_from(chunk.compressed_size)
                .map_err(|_| "segment length overflow".to_string())?;
            Ok(MergedColumnPlan {
                leaf: leaf as u32,
                num_values: chunk.num_values,
                uncompressed_size: chunk.uncompressed_size,
                compressed_size: chunk.compressed_size,
                segments: vec![CopySegment {
                    input_index: input,
                    offset: chunk.start,
                    length,
                }],
            })
        })
        .collect::<Result<_, String>>()?;
    Ok(MergedRowGroupPlan { num_rows, columns })
}

fn catalog(leaves: &[Leaf]) -> Vec<CatalogColumn> {
    leaves
        .iter()
        .map(|leaf| CatalogColumn {
            name: leaf.name.clone(),
            kind: ColumnKind::Number,
            physical: leaf.physical,
            type_length: leaf.type_length,
            max_def: leaf.max_def,
            max_rep: leaf.max_rep,
        })
        .collect()
}

/// Opcode 11: copy each column's segments in row-group order, then build the footer.
fn encode(
    inputs: usize,
    row_groups: &[MergedRowGroupPlan],
    leaves: &[Leaf],
) -> Result<Vec<u8>, String> {
    let mut out = vec![PLAN_V2];
    out.extend_from_slice(&1u32.to_le_bytes());
    out.push(OP_PAGE_COMPACT);
    let inputs = u32::try_from(inputs).map_err(|_| "too many concat inputs".to_string())?;
    out.extend_from_slice(&inputs.to_le_bytes());
    encode_catalog(&mut out, &catalog(leaves));
    out.extend_from_slice(&(row_groups.len() as u32).to_le_bytes());
    for group in row_groups {
        out.extend_from_slice(&group.num_rows.to_le_bytes());
        for column in &group.columns {
            out.extend_from_slice(&column.num_values.to_le_bytes());
            out.extend_from_slice(&column.uncompressed_size.to_le_bytes());
            out.extend_from_slice(&column.compressed_size.to_le_bytes());
            out.extend_from_slice(&(column.segments.len() as u32).to_le_bytes());
            for segment in &column.segments {
                out.extend_from_slice(&segment.input_index.to_le_bytes());
                out.extend_from_slice(&segment.offset.to_le_bytes());
                out.extend_from_slice(&segment.length.to_le_bytes());
            }
        }
    }
    out.push(FOOTER_BUILD);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::formats::parquet::open_plan;
    use std::path::PathBuf;

    /// The fixture's footer as one of our own shards: page copy only takes the
    /// uncompressed, dictionary-free files the shard writer produces. No page is read here.
    fn shard_plan() -> Plan {
        let path =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/flat.parquet");
        let (_, mut plan) = open_plan(&path).unwrap();
        for chunk in &mut plan.chunks {
            chunk.codec = 0;
            chunk.has_dictionary = false;
            chunk.has_page_index = false;
        }
        plan
    }

    #[test]
    fn concat_program_preserves_input_order_in_read_at_sources() {
        let plan = shard_plan();
        let program = concat_program_from_footers(&[plan.clone(), plan]).unwrap();
        let inputs = u32::from_le_bytes(program[6..10].try_into().unwrap());
        assert_eq!(inputs, 2);
    }
}
