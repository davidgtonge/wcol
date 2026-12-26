//! Which of a scan's predicates its scanner fuses, and the columns it must still lend.

use wcol_data::catalog::CatalogColumn;
use wcol_data::error::WcolResult;
use wcol_parquet::Listed;
use wcol_predicate::{CmpOp, Literal, Predicate};

use crate::program::types::SortTarget;
use crate::tasks::scan::program::{RowSend, Rows, ScanOutput, ScanProgram};

pub(super) struct FusionSplit {
    pub(super) fused: wcol_parquet::Fusion,
    /// The row ids a filter on the row-id column lists, for the scanner to keep
    /// ([`ParquetScan::rows_named`]).
    pub(super) row_ids: Option<Vec<i64>>,
    pub(super) remaining: Vec<Predicate>,
}

/// The scanner accepts the predicates it can evaluate; the rest stay on [`BatchFilter`].
/// Output requirements decide materialize; accepted predicates decide filter.
///
/// A predicate whose column is not among `planned` is not a missing scan: row ids are filled
/// after decode and never appear in the Parquet footer. A list of ids on `row_id`, the row-id
/// column, is the rows the scanner keeps, so that no column reads the others (a late read's
/// read-back); any other predicate on them stays on [`BatchFilter`], which runs once the lent
/// batch includes them.
pub(super) fn split_fusion(
    program: &ScanProgram,
    planned: &[u32],
    row_id: Option<u32>,
) -> WcolResult<FusionSplit> {
    let mut needed = needed_catalog_ids(&program.output);
    needed.extend(
        program
            .computed
            .iter()
            .flat_map(|column| column.expr.inputs()),
    );
    let mut specs = Vec::with_capacity(program.filter.len());
    let mut spec_from_filter = Vec::with_capacity(program.filter.len());
    let mut remaining = Vec::new();
    let mut row_ids = None;
    for (i, predicate) in program.filter.iter().enumerate() {
        let mut tested = predicate.columns();
        if let Some(column) = tested.find(|&id| program.catalog.get(id as usize).is_none()) {
            return Err(format!("filter column {column} is not in the catalog").into());
        }
        // No scanner kernel runs an OR: it stays on the batch, over every column it tests.
        let column = match predicate {
            Predicate::Or(_) => None,
            test => test.column(),
        };
        let Some(catalog_id) = column else {
            needed.extend(predicate.columns());
            remaining.push(predicate.clone());
            continue;
        };
        let mut spec = predicate.clone();
        if row_ids.is_none() && row_id == Some(catalog_id) {
            if let Some(ids) = listed_ids(predicate) {
                row_ids = Some(ids);
                continue;
            }
        }
        let Some(planned_idx) = planned.iter().position(|&id| id == catalog_id) else {
            remaining.push(predicate.clone());
            continue;
        };
        spec.map_columns(&|_| planned_idx as u32);
        specs.push(spec);
        spec_from_filter.push(i);
    }
    let meta: Vec<wcol_predicate::ColumnMeta> = planned
        .iter()
        .map(|&catalog_id| wcol_predicate::ColumnMeta::of(&program.catalog[catalog_id as usize]))
        .collect();
    let plan = wcol_parquet::plan_fusion(&specs, &meta);
    let mut fused_slots = vec![false; planned.len()];
    let mut residual_slots = vec![false; planned.len()];
    for &i in &plan.residual {
        remaining.push(program.filter[spec_from_filter[i]].clone());
        (specs[i].columns()).for_each(|column| residual_slots[column as usize] = true);
    }
    for spec in &plan.accepted {
        (spec.columns()).for_each(|column| fused_slots[column as usize] = true);
    }
    let mut roles = vec![wcol_parquet::ColumnRole::Materialize; planned.len()];
    for (i, &catalog_id) in planned.iter().enumerate() {
        let materialize = needed.contains(&catalog_id) || residual_slots[i];
        roles[i] = wcol_parquet::ColumnRole::from_usage(materialize, fused_slots[i]);
    }
    Ok(FusionSplit {
        fused: wcol_parquet::Fusion {
            roles,
            specs: plan.accepted,
            rows: Listed::All,
        },
        row_ids,
        remaining,
    })
}

/// The ids a predicate keeps if it is a list of them: `IN` of integers, not negated.
fn listed_ids(predicate: &Predicate) -> Option<Vec<i64>> {
    match predicate {
        Predicate::In {
            values,
            negated: false,
            ..
        } => values
            .iter()
            .map(|value| match value {
                Literal::Int(id) => Some(*id),
                _ => None,
            })
            .collect(),
        _ => None,
    }
}

fn needed_catalog_ids(output: &ScanOutput) -> Vec<u32> {
    match output {
        ScanOutput::Rows(rows) => {
            let mut ids = rows.columns.clone();
            if let Some(top) = rows.top_k() {
                for key in &top.keys {
                    if let SortTarget::Column(column) = key.target {
                        ids.push(column);
                    }
                }
            }
            match &rows.send {
                RowSend::Parquet {
                    partition_columns, ..
                } => ids.extend_from_slice(partition_columns),
                RowSend::Ranges { keys, .. } => {
                    for key in keys {
                        if let SortTarget::Column(column) = key.target {
                            ids.push(column);
                        }
                    }
                }
                RowSend::Hash { keys, .. } => ids.extend_from_slice(keys),
                RowSend::Coordinator => {}
                #[cfg(feature = "kmeans")]
                RowSend::Resident(_) => {}
            }
            ids
        }
        ScanOutput::Combine(combines) => {
            let mut ids = Vec::new();
            for combine in combines {
                ids.extend_from_slice(&combine.group_by);
                for agg in &combine.aggregates {
                    if let Some(column) = agg.column {
                        ids.push(column);
                    }
                }
            }
            ids
        }
    }
}

/// The planned column (an index into `planned`) that a top-k's bound ([`TopKOp::bound`])
/// filters in the scanner: its first key's, when the scanner fuses an integer comparison on
/// it. `None` without a top-k, or where the scanner cannot, so that no rows are dropped early.
pub(super) fn bound_column(rows: &Rows, catalog: &[CatalogColumn], planned: &[u32]) -> Option<u32> {
    let SortTarget::Column(column) = rows.top_k()?.keys.first()?.target else {
        return None;
    };
    bound_slot(column, catalog, planned)
}

/// Column `column`'s planned slot, when the scanner fuses an integer comparison on it, for a
/// bound to drop rows there.
pub(super) fn bound_slot(column: u32, catalog: &[CatalogColumn], planned: &[u32]) -> Option<u32> {
    let slot = planned.iter().position(|&id| id == column)?;
    let meta = wcol_predicate::ColumnMeta::of(catalog.get(column as usize)?);
    let probe = Predicate::Compare {
        column: 0,
        op: CmpOp::LtEq,
        value: Literal::Int(0),
    };
    let fused = wcol_parquet::plan_fusion(&[probe], &[meta])
        .residual
        .is_empty();
    fused.then_some(slot as u32)
}
