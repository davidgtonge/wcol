//! The filters a query puts on one table's rows wherever it reads them.

use super::filter::{collect_filter, terms};
use super::{round_beside_singles, settled, Column, Columns};
use crate::plan::sql_parser::lower::same_name;
use crate::plan::sql_parser::walk::visit_mut;
use crate::plan::sql_parser::{Expr, Ident, JoinKind, Query, Reads};
use wcol_exec::program::compute::{ColumnExpr, Value};
use wcol_predicate::{CmpOp, Literal, Predicate};

/// What a row of `table`, of `columns`, passes wherever `query` uses it: a conjunction for each
/// time `query` reads the table. A condition that is not of the table's columns alone, or that
/// does not plan, is left out, and so is one that a JOIN keeps the rows failing.
pub fn read_filters<'a>(
    query: &Query<'a>,
    table: Ident<'_>,
    columns: &[Column<'a>],
) -> Vec<Vec<Predicate>> {
    let planned = |terms: Vec<Expr<'a>>| {
        let mut filter = Vec::new();
        for term in &terms {
            // Its own: a column computed for a term that then fails would be left behind.
            let (mut own, mut one) = (Columns::new(columns), Vec::new());
            if collect_filter(term, &mut own, &mut one).is_ok() {
                order_texts(&mut one, &own);
                filter.extend(one);
            }
        }
        filter
    };
    let join = match &query.from {
        Reads::Table(read) if same_name(*read, table) => {
            let query = settled(query.clone(), columns);
            return vec![planned(
                query.where_.iter().flat_map(terms).cloned().collect(),
            )];
        }
        Reads::Table(_) | Reads::Values(_) => return Vec::new(),
        Reads::Join(join) => join,
    };
    let sides = (0..2).filter(|&at| same_name(join.sides[at].0, table));
    let of_side = |at: usize| {
        let kept = (!join.kind.pads()[at]).then_some(&query.where_);
        let paired = match join.kind {
            JoinKind::Inner => true,
            JoinKind::Left | JoinKind::Semi | JoinKind::Anti => at == 1,
            JoinKind::Full => false,
        };
        let paired = paired.then_some(&join.on);
        let conditions = kept.into_iter().chain(paired).flatten();
        let own = conditions.flat_map(terms).filter_map(|term| {
            let mut term = term.clone();
            let own = own_columns(&mut term, join.sides[at].1);
            visit_mut(&mut term, &mut round_beside_singles(columns));
            own.then_some(term)
        });
        planned(own.collect())
    };
    sides.map(of_side).collect()
}

/// Says of a text column itself what `filter` tests of a column computed from it: that it is
/// ordered so with a literal ([`Columns::comparison`]).
fn order_texts(filter: &mut [Predicate], cols: &Columns<'_, '_>) {
    let ordered = |truth: u32| match *cols.expr(truth)? {
        ColumnExpr::Compare { op, left, right } => match cols.expr(right)? {
            ColumnExpr::Constant(Value::Text(text)) => Some(Predicate::Compare {
                column: left,
                op,
                value: Literal::Text(text.clone()),
            }),
            _ => None,
        },
        _ => None,
    };
    for test in filter {
        match test {
            Predicate::Or(branches) => {
                (branches.iter_mut()).for_each(|branch| order_texts(branch, cols));
            }
            Predicate::Compare {
                column,
                op: CmpOp::Eq,
                value: Literal::Int(1),
            } => {
                if let Some(ordered) = ordered(*column) {
                    *test = ordered;
                }
            }
            _ => {}
        }
    }
}

/// Names each column of `term`, of a JOIN's side `side`, as the side's table alone does: `false`
/// where one is not, or may not be, of that side.
fn own_columns(term: &mut Expr<'_>, side: Ident<'_>) -> bool {
    let mut own = true;
    visit_mut(term, &mut |expr| {
        match *expr {
            Expr::Qualified { table, column } if same_name(table, side) => {
                *expr = Expr::Ident(column);
                return false;
            }
            Expr::Qualified { .. } | Expr::Ident(_) | Expr::ColumnOr { .. } => own = false,
            _ => {}
        }
        own
    });
    own
}
