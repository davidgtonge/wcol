//! Consistency check of a finished plan's reads.

use super::*;

pub(super) fn audit(
    plan: &WcolPhysicalPlan,
    config: &PhysicalPlannerConfig,
) -> Result<(), PlanError> {
    for group in plan.scans.values().flatten() {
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
    Ok(())
}
