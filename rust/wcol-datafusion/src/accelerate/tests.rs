use super::*;

mod answers;
mod kinds;

/// `context` with a WCOL that is given the kinds of query that it `takes`, of tables of any size.
fn beside(context: SessionContext, takes: fn(Kind) -> bool) -> SessionContext {
    let state = context.state();
    let planner = Accelerator {
        takes,
        least_rows: 0,
        ..Accelerator::around(Arc::clone(state.query_planner()))
    };
    let state = SessionStateBuilder::new_from_existing(state).with_query_planner(Arc::new(planner));
    SessionContext::new_with_state(state.build())
}
