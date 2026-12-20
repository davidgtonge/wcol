//! The query finaliser's Parquet concat: one opcode-11 program that copies every shard's
//! row groups, in shard order, into one file without decoding a page.

use wcol_data::catalog::CatalogColumn;
use wcol_data::catalog::{ColumnKind, Logical};
use wcol_exec::tasks::page_copy::program::{
    encode_page_copy, CopiedChunk, CopiedRowGroup, PageCopyProgram,
};
use wcol_parquet::footer_plan::{Leaf, Plan};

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
    let program = PageCopyProgram {
        inputs: footers.len(),
        columns: catalog(&footers[0].leaves),
        row_groups,
    };
    encode_page_copy(&program).map_err(|err| err.to_string())
}

/// Page copy takes only what the shard writer produces: one schema, uncompressed and
/// dictionary-free pages, no page indexes.
fn validate(footers: &[Plan]) -> Result<(), String> {
    let Some(first) = footers.first() else {
        return Err("concat requires at least one footer".to_string());
    };
    // Page copy writes a footer of its own, which annotates a DATE and text alone.
    let annotated = |leaf: &&Leaf| {
        !matches!(
            leaf.logical,
            Logical::None | Logical::String | Logical::Date
        )
    };
    if let Some(leaf) = first.leaves.iter().find(annotated) {
        return Err(format!(
            "column {} is {}, which page copy cannot annotate",
            leaf.name, leaf.logical
        ));
    }
    for (index, plan) in footers.iter().enumerate() {
        if plan.leaves != first.leaves {
            return Err(format!("input {index} schema differs from input 0"));
        }
        for chunk in &plan.chunks {
            if chunk.pages.dictionary.is_some() {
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
            if chunk.pages.codec != 0 {
                return Err(format!(
                    "input {index} row group {} uses unsupported codec {}",
                    chunk.row_group, chunk.pages.codec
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

fn copy_row_group(plan: &Plan, input: u16, row_group: u32) -> Result<CopiedRowGroup, String> {
    let chunk = |leaf: usize| {
        plan.chunks
            .iter()
            .find(|c| c.row_group == row_group && c.leaf as usize == leaf)
            .ok_or_else(|| format!("input {input} row group {row_group} has no leaf {leaf}"))
    };
    let chunks = (0..plan.leaves.len())
        .map(|leaf| {
            let chunk = chunk(leaf)?;
            Ok(CopiedChunk {
                start: chunk.pages.start,
                compressed: chunk.pages.len,
                uncompressed: chunk.pages.uncompressed,
            })
        })
        .collect::<Result<_, String>>()?;
    Ok(CopiedRowGroup {
        input,
        rows: i64::try_from(plan.row_groups[row_group as usize])
            .map_err(|_| format!("input {input} row group {row_group} has too many rows"))?,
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

    /// The fixture's footer as one of our own shards: page copy only takes the
    /// uncompressed, dictionary-free files the shard writer produces. No page is read here.
    fn shard_plan() -> Plan {
        let path =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/flat.parquet");
        let (_, mut plan) = open_plan(&path).unwrap();
        for chunk in &mut plan.chunks {
            chunk.pages.codec = 0;
            chunk.pages.dictionary = None;
            chunk.has_page_index = false;
        }
        plan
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
