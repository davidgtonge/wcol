use super::*;

mod answers;
#[path = "../../tests/common/mod.rs"]
mod common;
mod kinds;

/// `context` with a WCOL that is given the queries that `least_rows` says.
fn beside(context: SessionContext, least_rows: fn(Kind) -> Option<usize>) -> SessionContext {
    let state = context.state();
    let planner = Accelerator {
        least_rows,
        ..Accelerator::around(Arc::clone(state.query_planner()))
    };
    let state = SessionStateBuilder::new_from_existing(state).with_query_planner(Arc::new(planner));
    SessionContext::new_with_state(state.build())
}
