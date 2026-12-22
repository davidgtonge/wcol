//! The one table a UNION ALL's operands write, each by a graph of its own. Its columns are the
//! first operand's by name and hold the values of all of them, so they are decided from every
//! operand's plan, alike whichever of them runs next ([`union_columns`]).

use crate::plan::execution_graph::{ExecutionPlan, TaskProgram};
use crate::plan::sql_parser::{Expr, Ident, Query};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::tasks::finalise::coordinator::{CoordinatorStep, ExportColumn};
use wcol_exec::tasks::scan::program::{RowSend, Rows, ScanOutput};
use wcol_parquet::physical_type::{is_float, is_integer, DOUBLE, FIXED_LEN_BYTE_ARRAY, INT64};

/// The columns of the table written by operands that would each write `operands`' columns alone.
pub(crate) fn union_columns(operands: &[Vec<ExportColumn>]) -> WcolResult<Vec<ExportColumn>> {
    let Some((first, rest)) = operands.split_first() else {
        return Err("a UNION ALL of no queries".into());
    };
    rest.iter().try_fold(first.clone(), |table, operand| {
        if table.len() != operand.len() {
            return Err(WcolError::new(
                ErrorClass::BadInput,
                "the queries of a UNION have different numbers of columns",
            ));
        }
        table.iter().zip(operand).map(union_column).collect()
    })
}

/// The column that holds `table`'s values and `operand`'s: an integer beside a float is a float.
fn union_column((table, operand): (&ExportColumn, &ExportColumn)) -> WcolResult<ExportColumn> {
    let both = |is: fn(i32) -> bool| is(table.physical) && is(operand.physical);
    let number = |physical| is_integer(physical) || is_float(physical);
    // Only a fixed-length type has a length.
    let lengths =
        table.physical != FIXED_LEN_BYTE_ARRAY || table.type_length == operand.type_length;
    let alike = table.physical == operand.physical && lengths;
    let physical = match table.date == operand.date {
        true if alike => table.physical,
        true if !table.date && both(is_integer) => INT64,
        true if !table.date && both(number) => DOUBLE,
        _ => {
            return Err(WcolError::new(
                ErrorClass::Refused,
                format!("a UNION of two types in column {}", table.name),
            ))
        }
    };
    Ok(ExportColumn {
        physical,
        optional: table.optional || operand.optional,
        ..table.clone()
    })
}

/// Casts each integer `query` selects, whose plan would write `own`, that `table` holds as a
/// float.
pub(crate) fn cast_floats(
    query: &mut Query<'_>,
    own: &[ExportColumn],
    table: &[ExportColumn],
) -> WcolResult<()> {
    let cast = |(own, table): (&ExportColumn, &ExportColumn)| {
        is_integer(own.physical) && is_float(table.physical)
    };
    let casts: Vec<bool> = own.iter().zip(table).map(cast).collect();
    if !casts.contains(&true) {
        return Ok(());
    }
    // Only its table says which column of a `*` is which.
    if query.select.iter().any(|item| item.expr == Expr::Star) {
        return Err(WcolError::new(
            ErrorClass::Refused,
            "a UNION of a * whose integers are floats in another of its queries",
        ));
    }
    for (item, _) in (query.select.iter_mut().zip(casts)).filter(|(_, cast)| *cast) {
        let expr = Box::new(std::mem::replace(&mut item.expr, Expr::Null));
        item.expr = Expr::Cast {
            expr,
            to: Ident("DOUBLE"),
        };
    }
    Ok(())
}

/// The columns of the Parquet files `exec`'s tasks write, a list for each task that writes one.
pub(crate) fn written_columns(exec: &mut ExecutionPlan) -> Vec<&mut Vec<ExportColumn>> {
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        return Vec::new();
    };
    let written = tasks.iter_mut().filter_map(|task| match &mut task.program {
        TaskProgram::Scan(scan) => match &mut scan.output {
            ScanOutput::Rows(Rows {
                send: RowSend::Parquet { columns, .. },
                ..
            }) => Some(columns),
            _ => None,
        },
        TaskProgram::Finaliser(program) => program.steps.iter_mut().find_map(|step| match step {
            CoordinatorStep::Parquet { columns, .. } => Some(columns),
            _ => None,
        }),
        TaskProgram::Reducer(_) => None,
    });
    written.collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_parquet::physical_type::{BYTE_ARRAY, INT32};

    fn column(name: &str, physical: i32, optional: bool) -> ExportColumn {
        ExportColumn {
            name: name.to_string(),
            optional,
            physical,
            type_length: 0,
            date: false,
        }
    }

    /// The table's columns are named by the first operand, hold NULLs if any operand's do, and
    /// widen to hold each operand's values.
    #[test]
    fn a_table_holds_the_values_of_every_operand() {
        let first = [
            column("a", INT32, false),
            column("b", INT64, false),
            column("c", BYTE_ARRAY, false),
        ];
        // A scanned column's length is -1 where its type has none.
        let text = ExportColumn {
            type_length: -1,
            ..column("z", BYTE_ARRAY, true)
        };
        let second = [column("x", INT64, false), column("y", DOUBLE, true), text];
        let expected = [
            column("a", INT64, false),
            column("b", DOUBLE, true),
            column("c", BYTE_ARRAY, true),
        ];
        let table = union_columns(&[first.to_vec(), second.to_vec()]).unwrap();
        assert_eq!(table, expected);
    }

    #[test]
    fn refuses_operands_that_make_no_one_table() {
        let day = ExportColumn {
            date: true,
            ..column("d", INT32, false)
        };
        let fixed = |type_length| ExportColumn {
            type_length,
            ..column("f", FIXED_LEN_BYTE_ARRAY, false)
        };
        let number = column("n", INT32, false);
        let text = column("t", BYTE_ARRAY, false);
        for (one, other) in [
            (&number, &text),
            (&number, &day),
            (&day, &text),
            (&fixed(2), &fixed(4)),
        ] {
            let error = union_columns(&[vec![one.clone()], vec![other.clone()]]).unwrap_err();
            assert_eq!(error.class(), ErrorClass::Refused, "{error}");
        }
        assert!(union_columns(&[vec![day.clone()], vec![day]]).is_ok());
        let error = union_columns(&[vec![number.clone()], vec![number, text]]).unwrap_err();
        assert_eq!(error.class(), ErrorClass::BadInput, "{error}");
    }
}
