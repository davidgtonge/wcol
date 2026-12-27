//! The one table a UNION ALL's operands write, each by a graph of its own. Its columns are the
//! first operand's by name and hold the values of all of them, so they are decided from every
//! operand's plan, alike whichever of them runs next ([`union_columns`]).

use crate::plan::execution_graph::{ExecutionPlan, TaskProgram};
use crate::plan::refusal::{bad_input, refused};
use crate::plan::sql_parser::{Expr, Ident, Query};
use wcol_data::catalog::Logical;
use wcol_data::catalog::PhysicalType;
use wcol_data::error::WcolResult;
use wcol_exec::program::result_columns::Print;
use wcol_exec::tasks::finalise::coordinator::{CoordinatorStep, ExportColumn};
use wcol_exec::tasks::join::JoinProgram;
use wcol_exec::tasks::scan::program::{RowSend, Rows, ScanOutput, ScanProgram};

/// The columns of the table written by operands that would each write `operands`' columns alone,
/// each beside how its values print, which is what they mean.
pub(crate) fn union_columns(
    operands: &[Vec<(ExportColumn, Print)>],
) -> WcolResult<Vec<(ExportColumn, Print)>> {
    let Some((first, rest)) = operands.split_first() else {
        return Err("a UNION ALL of no queries".into());
    };
    rest.iter().try_fold(first.clone(), |table, operand| {
        if table.len() != operand.len() {
            return Err(bad_input(
                "the queries of a set operation have different numbers of columns",
            ));
        }
        table.iter().zip(operand).map(union_column).collect()
    })
}

/// The column that holds `table`'s values and `operand`'s, which mean the same: an integer beside
/// a float is a float.
fn union_column(
    ((table, print), (operand, own)): (&(ExportColumn, Print), &(ExportColumn, Print)),
) -> WcolResult<(ExportColumn, Print)> {
    let both = |is: fn(PhysicalType) -> bool| is(table.physical) && is(operand.physical);
    let number = |physical| PhysicalType::is_integer(physical) || PhysicalType::is_float(physical);
    // Only a fixed-length type has a length.
    let lengths = table.physical != PhysicalType::FixedLenByteArray
        || table.type_length == operand.type_length;
    let physical = match print == own {
        true if table.physical == operand.physical && lengths => table.physical,
        true if both(PhysicalType::is_integer) => PhysicalType::Int64,
        true if *print == Print::Plain && both(number) => PhysicalType::Double,
        _ => {
            return Err(refused(format!(
                "a set operation of two types in column {}",
                table.name
            )))
        }
    };
    let column = ExportColumn {
        physical,
        optional: table.optional || operand.optional,
        logical: match table.logical == operand.logical {
            true => table.logical,
            false => Logical::None,
        },
        ..table.clone()
    };
    Ok((column, *print))
}

/// Casts each integer `query` selects, whose plan would write `own`, that `table` holds as a
/// float.
pub(crate) fn cast_floats(
    query: &mut Query<'_>,
    own: &[(ExportColumn, Print)],
    table: &[(ExportColumn, Print)],
) -> WcolResult<()> {
    let cast = |((own, _), (table, _)): (&(ExportColumn, Print), &(ExportColumn, Print))| {
        PhysicalType::is_integer(own.physical) && PhysicalType::is_float(table.physical)
    };
    let casts: Vec<bool> = own.iter().zip(table).map(cast).collect();
    if !casts.contains(&true) {
        return Ok(());
    }
    // Only its table says which column of a `*` is which.
    if query.select.iter().any(|item| item.expr.is_star()) {
        return Err(refused(
            "a set operation of a * whose integers are floats in another of its queries",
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
    let ExecutionPlan::Graph(graph) = exec else {
        return Vec::new();
    };
    let written = graph
        .tasks
        .iter_mut()
        .filter_map(|task| match &mut task.program {
            TaskProgram::Scan(ScanProgram { output, .. })
            | TaskProgram::Join(JoinProgram { output, .. }) => match output {
                ScanOutput::Rows(Rows {
                    send: RowSend::Parquet { columns, .. },
                    ..
                }) => Some(columns),
                _ => None,
            },
            TaskProgram::Finaliser(program) => {
                program.steps.iter_mut().find_map(|step| match step {
                    CoordinatorStep::Parquet { columns, .. } => Some(columns),
                    _ => None,
                })
            }
            TaskProgram::Reducer(_) => None,
        });
    written.collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_data::catalog::TimeUnit;
    use wcol_data::error::ErrorClass;

    fn column(name: &str, physical: PhysicalType, optional: bool) -> (ExportColumn, Print) {
        let column = ExportColumn {
            name: name.to_string(),
            optional,
            physical,
            type_length: 0,
            logical: Logical::None,
            field_id: None,
        };
        (column, Print::Plain)
    }

    fn of_length((column, print): (ExportColumn, Print), length: i32) -> (ExportColumn, Print) {
        let column = ExportColumn {
            type_length: length,
            ..column
        };
        (column, print)
    }

    /// The table's columns are named by the first operand, hold NULLs if any operand's do, and
    /// widen to hold each operand's values.
    #[test]
    fn a_table_holds_the_values_of_every_operand() {
        let first = [
            column("a", PhysicalType::Int32, false),
            column("b", PhysicalType::Int64, false),
            column("c", PhysicalType::ByteArray, false),
        ];
        // A scanned column's length is -1 where its type has none.
        let second = [
            column("x", PhysicalType::Int64, false),
            column("y", PhysicalType::Double, true),
            of_length(column("z", PhysicalType::ByteArray, true), -1),
        ];
        let expected = [
            column("a", PhysicalType::Int64, false),
            column("b", PhysicalType::Double, true),
            column("c", PhysicalType::ByteArray, true),
        ];
        let table = union_columns(&[first.to_vec(), second.to_vec()]).unwrap();
        assert_eq!(table, expected);
    }

    #[test]
    fn refuses_operands_that_make_no_one_table() {
        let printed = |physical, print| (column("d", physical, false).0, print);
        let seconds = Print::Timestamp {
            unit: TimeUnit::Seconds,
            utc: false,
        };
        let day = printed(PhysicalType::Int32, Print::Date);
        let fixed = |length| of_length(column("f", PhysicalType::FixedLenByteArray, false), length);
        let number = column("n", PhysicalType::Int32, false);
        let text = column("t", PhysicalType::ByteArray, false);
        for (one, other) in [
            (&number, &text),
            (&number, &day),
            (&day, &text),
            (&day, &printed(PhysicalType::Int64, seconds)),
            (&fixed(2), &fixed(4)),
        ] {
            let error = union_columns(&[vec![one.clone()], vec![other.clone()]]).unwrap_err();
            assert_eq!(error.class(), ErrorClass::Refused, "{error}");
        }
        // Days a scan computed are wider than those a file stores.
        let computed = printed(PhysicalType::Int64, Print::Date);
        let table = union_columns(&[vec![day.clone()], vec![computed.clone()]]).unwrap();
        assert_eq!(table, [computed]);
        let error = union_columns(&[vec![number.clone()], vec![number, text]]).unwrap_err();
        assert_eq!(error.class(), ErrorClass::BadInput, "{error}");
    }
}
