//! A FLOAT, of 32 bits, beside a literal, which DuckDB casts to a FLOAT too. WCOL holds the
//! column's values in doubles, so the literal is the double of the FLOAT nearest it.

use super::exact::exact_number;
use super::{Column, Columns, NumberKind, Numbers};
use crate::plan::sql_parser::walk::children_mut;
use crate::plan::sql_parser::{BinOp, Expr, Function, Number};

/// What rounds, of each expression it visits ([`super::super::walk::visit_mut`]), the literals that
/// a FLOAT of `columns` makes FLOATs.
pub(super) fn round_beside_singles<'q, 'a>(
    columns: &'q [Column<'q>],
) -> impl FnMut(&mut Expr<'a>) -> bool + 'q {
    const SINGLE: Option<Numbers> = Some(Numbers::Float(NumberKind::Single));
    let any = columns.iter().any(|column| column.numbers == SINGLE);
    let cols = Columns::new(columns);
    move |expr| {
        if !any {
            return false;
        }
        let values = of_one_type(expr);
        // A DECIMAL that literals add up to is as exact as one of them.
        let kind = |value: &Expr<'_>| match cols.number_kind(value) {
            NumberKind::Near if exact_number(value).is_some() => NumberKind::Nearest,
            kind => kind,
        };
        if values.iter().map(|value| kind(value)).max() == Some(NumberKind::Single) {
            for value in values {
                if let Some(single) = nearest(value) {
                    *value = Expr::Number(Number::Double(single, NumberKind::Single));
                }
            }
        }
        true
    }
}

/// The values in `expr` that DuckDB casts to one type.
fn of_one_type<'e, 'a>(expr: &'e mut Expr<'a>) -> Vec<&'e mut Expr<'a>> {
    use Function::{Coalesce, Greatest, Lag, Lead, Least, Mod, NullIf};
    match expr {
        // The 0 of a negation is no operand.
        Expr::Binary {
            op: BinOp::Neg | BinOp::Concat | BinOp::Pair,
            ..
        } => Vec::new(),
        Expr::Binary { .. }
        | Expr::Compare { .. }
        | Expr::Distinct { .. }
        | Expr::Between { .. }
        | Expr::In { .. } => children_mut(expr),
        Expr::Call {
            function: Some(Coalesce | Greatest | Least | NullIf | Mod | Lag | Lead),
            args,
            ..
        } => args.iter_mut().collect(),
        Expr::Case {
            branches,
            otherwise,
        } => (branches.iter_mut().map(|(_, value)| value))
            .chain(otherwise.as_deref_mut())
            .collect(),
        _ => Vec::new(),
    }
}

/// The FLOAT nearest the number literal `value`: `None` of an integer that is one.
fn nearest(value: &Expr<'_>) -> Option<f64> {
    let number = exact_number(value)?;
    let single: f32 = format!("{}e{}", number.digits, -number.frac).parse().ok()?;
    (number.frac != 0 || single as i128 != number.digits).then(|| single.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::sql_parser::{parse_query, plan_query};
    use wcol_data::catalog::ColumnKind;
    use wcol_exec::program::result_columns::Print;
    use wcol_predicate::{CmpOp, Literal, Predicate};

    /// A FLOAT `f` and a DOUBLE `d`.
    fn columns() -> Vec<Column<'static>> {
        let column = |name, kind| Column {
            name,
            kind: ColumnKind::Number,
            numbers: Some(Numbers::Float(kind)),
            print: Print::Plain,
            side: None,
            read: true,
        };
        vec![
            column("f", NumberKind::Single),
            column("d", NumberKind::Double),
        ]
    }

    fn filter(condition: &str) -> Vec<Predicate> {
        let sql = format!("SELECT COUNT(*) FROM t WHERE {condition}");
        let (plan, _) = plan_query(&parse_query(&sql).unwrap(), &columns()).expect(condition);
        plan.filter
    }

    fn compare(column: u32, op: CmpOp, value: Literal) -> Predicate {
        Predicate::Compare { column, op, value }
    }

    /// DuckDB casts a DECIMAL or an integer beside a FLOAT to a FLOAT, and a FLOAT beside a DOUBLE
    /// to a DOUBLE.
    #[test]
    fn a_literal_beside_a_float_is_the_float_nearest_it() {
        use CmpOp::{Eq, GtEq, LtEq};
        let tenth = Literal::float(f64::from(0.1f32));
        let is = |value| vec![compare(0, Eq, value)];
        for beside in ["f = 0.1", "0.1 = f", "f = 0.05 + 0.05"] {
            assert_eq!(filter(beside), is(tenth.clone()), "{beside}");
        }
        let listed = Predicate::In {
            column: 0,
            values: vec![tenth.clone(), Literal::Int(2)],
            negated: false,
        };
        assert_eq!(filter("f IN (0.1, 2)"), [listed]);
        assert_eq!(filter("f = -0.1"), is(Literal::float(f64::from(-0.1f32))));
        assert_eq!(filter("f = 16777217"), is(Literal::float(16777216.0)));
        assert_eq!(filter("f = 16777216"), is(Literal::Int(16777216)));
        assert_eq!(
            filter("f BETWEEN 0.1 AND 1"),
            [
                compare(0, GtEq, tenth.clone()),
                compare(0, LtEq, Literal::Int(1))
            ]
        );
        let double = Literal::float(0.1);
        assert_eq!(filter("f = 1e-1"), is(double.clone()));
        assert_eq!(filter("d = 0.1"), [compare(1, Eq, double)]);
    }

    /// What skips an Iceberg table's files tests the same FLOAT as the scan, of a JOIN's side too.
    #[cfg(feature = "iceberg")]
    #[test]
    fn a_tables_files_are_skipped_by_the_same_float() {
        use crate::plan::sql_parser::{inline, read_filters, Ident};
        for sql in [
            "SELECT COUNT(*) FROM t WHERE f = 0.1",
            "SELECT COUNT(*) FROM t JOIN u ON t.d = u.d WHERE t.f = 0.1",
        ] {
            let (query, _) = inline(&parse_query(sql).unwrap(), &[]).unwrap();
            assert_eq!(
                read_filters(&query, Ident("t"), &columns()),
                [filter("f = 0.1")],
                "{sql}"
            );
        }
    }
}
