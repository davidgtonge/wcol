//! The rule that has WCOL do a part of a plan over a [`WcolTable`].

use std::sync::Arc;

use datafusion_catalog::default_table_source::source_as_provider;
use datafusion_common::tree_node::Transformed;
use datafusion_common::Result;
use datafusion_expr::LogicalPlan;
use datafusion_optimizer::{ApplyOrder, Optimizer, OptimizerConfig, OptimizerRule};

use crate::select::{self, Part};
use crate::WcolTable;

/// DataFusion's rules, and one that has WCOL group, count and sort the rows of a [`WcolTable`]
/// where its answer is DataFusion's. For `SessionStateBuilder::with_optimizer_rules`.
pub fn optimizer_rules() -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    let mut rules = Optimizer::new().rules;
    // Once filters are at their tables, and before a COUNT(DISTINCT) is made two groupings.
    let before = "single_distinct_aggregation_to_group_by";
    let at = rules.iter().position(|rule| rule.name() == before);
    rules.insert(at.unwrap_or(rules.len()), Arc::new(AskWcol));
    rules
}

#[derive(Debug)]
struct AskWcol;

impl OptimizerRule for AskWcol {
    fn name(&self) -> &str {
        "ask_wcol"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let Some(Ok(Part { select, scan, .. })) = select::part(&plan) else {
            return Ok(Transformed::no(plan));
        };
        let provider = source_as_provider(&scan.source)?;
        let Some(table) = provider.downcast_ref::<WcolTable>() else {
            return Ok(Transformed::no(plan));
        };
        let Some(answer) = table.clone().pushed(select) else {
            return Ok(Transformed::no(plan));
        };
        select::replaced(plan, Arc::new(answer)).map(Transformed::yes)
    }
}
