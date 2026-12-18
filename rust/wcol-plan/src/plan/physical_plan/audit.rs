//! Consistency check of a finished plan.

use super::*;

pub(super) fn audit(
    plan: &WcolPhysicalPlan,
    config: &PhysicalPlannerConfig,
) -> Result<(), PlanError> {
    if plan.operators.get(plan.root as usize).is_none() {
        return Err(PlanError::Inconsistent);
    }
    for (index, op) in plan.operators.iter().enumerate() {
        if op.id != index as u32 {
            return Err(PlanError::Inconsistent);
        }
        for input in &op.inputs {
            if *input >= op.id {
                return Err(PlanError::Inconsistent);
            }
        }
        if let OpKind::Decode { groups } = &op.kind {
            for group in groups {
                for read_id in &group.reads {
                    let read = plan
                        .logical_reads
                        .get(*read_id as usize)
                        .ok_or(PlanError::Inconsistent)?;
                    if read.object_id != group.object_id
                        || read.row_group != group.row_group
                        || !group.columns.contains(&read.column)
                    {
                        return Err(PlanError::Inconsistent);
                    }
                }
            }
        }
    }
    for fetch in &plan.fetches {
        if fetch.length > config.max_request_bytes {
            return Err(PlanError::Inconsistent);
        }
        for read_id in &fetch.logical_reads {
            let read = plan
                .logical_reads
                .get(*read_id as usize)
                .ok_or(PlanError::Inconsistent)?;
            if read.node != fetch.node || read.object_id != fetch.object_id {
                return Err(PlanError::Inconsistent);
            }
        }
        range_end(fetch.offset, fetch.length)?;
    }
    for op in &plan.operators {
        for &input in &op.inputs {
            let input_op = &plan.operators[input as usize];
            if op.node == input_op.node {
                continue;
            }
            // Cross-site edges are only legal into or out of an exchange.
            if is_exchange(&op.kind) || is_exchange(&input_op.kind) {
                continue;
            }
            return Err(PlanError::Inconsistent);
        }
    }
    Ok(())
}
