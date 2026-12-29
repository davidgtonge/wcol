//! Rows a query makes without a table: those a VALUES writes, those a
//! series counts, and the one of a SELECT without FROM.
//! The planner makes them, as columns ([`column`]). A VALUES is a step of its job as any query
//! nested in another is ([`crate::plan::subquery`]), a graph of one task: it reads nothing, and
//! writes the rows its plan came with as a table, which its reader reads as any other.

use crate::plan::execution_graph::{build_row_graph, row_root_program, ExecutionPlan};
use crate::plan::physical_plan::PhysicalPlannerConfig;
use crate::plan::query_dispatch::{root_project, sql_error};
use crate::plan::refusal::refused;
use crate::plan::result::{row_frames, row_sink};
use crate::plan::sql_parser::{
    null_print, one_value, written, Answer, CastKind, Expr, MadeRows, NumberKind, SelectItem,
    Source, Value, Written,
};
use crate::plan::subquery::StepColumns;
use wcol_data::catalog::{CatalogColumn, Logical, PhysicalType, TimeUnit};
use wcol_data::date::days_from_text;
use wcol_data::error::{WcolError, WcolResult};
use wcol_data::{OwnedColumn, OwnedData, OwnedWcolBatch};
use wcol_exec::program::compute::Ticks;
use wcol_exec::program::result_columns::{Print, ResultColumn};
use wcol_exec::tasks::finalise::coordinator::{CoordinatorStep, TailProgram};
use wcol_exec::tasks::finalise::RowsInput;

/// The most rows a query makes, and the most bytes they take: its plan holds them, which a host
/// carries to the task that writes them.
const MAX_ROWS: usize = 1_000_000;
const MAX_BYTES: usize = 4 << 20;

/// A column of values made, how they print, and what DuckDB computes them as: `None` of a text.
pub(crate) struct Made {
    pub column: OwnedColumn,
    pub print: Print,
    pub number: Option<NumberKind>,
}

/// Column `id` of `values`, each cast to the type that holds them all, as DuckDB casts them.
fn column(id: u32, values: &[Value]) -> WcolResult<Made> {
    let mut kinds = values.iter().map(kind_of);
    let kind = kinds
        .try_fold(CastKind::Other, beside)
        .ok_or_else(|| refused("a VALUES of two types in one column"))?;
    let present: Vec<u8> = (values.iter())
        .map(|value| (!matches!(value, Value::Null(_))).into())
        .collect();
    let (column, number) = match kind {
        CastKind::Text => (texts(id, values.iter().map(text_of), present)?, None),
        CastKind::Double => {
            let values = values.iter().map(double).collect();
            let column = OwnedColumn::f64(id, values, present);
            (column, Some(NumberKind::Double))
        }
        _ => {
            let units: Vec<i128> = (values.iter().map(|value| units(value, kind)))
                .collect::<Option<_>>()
                .ok_or_else(past)?;
            let column = match units.iter().map(|&units| units.try_into()).collect() {
                Ok(units) => OwnedColumn::i64(id, units, present),
                // Its digits, as a finaliser writes a SUM of them.
                Err(_) if units.len() == 1 => {
                    let digits = units[0].to_string();
                    texts(id, [&*digits].into_iter(), present)?
                }
                Err(_) => return Err(past()),
            };
            let number = match kind {
                CastKind::Decimal { .. } => NumberKind::Scaled,
                _ => NumberKind::Integer,
            };
            (column, Some(number))
        }
    };
    let print = null_print(kind);
    Ok(Made {
        column,
        print,
        number,
    })
}

fn past() -> WcolError {
    refused("a number past 64 bits in the digits of its column")
}

/// The type `value` is of: [`CastKind::Other`] of a NULL of none.
fn kind_of(value: &Value) -> CastKind {
    match *value {
        Value::Int(_) | Value::Sum(_) | Value::Null(CastKind::Int32) => CastKind::Int64,
        Value::Truth(_) => CastKind::Boolean,
        Value::Decimal { scale, .. } => CastKind::Decimal { digits: 38, scale },
        Value::Float(..) => CastKind::Double,
        Value::Text(_) => CastKind::Text,
        Value::Date(_) => CastKind::Date,
        Value::Timestamp { utc, .. } => CastKind::Timestamp { utc },
        Value::Null(kind) => kind,
    }
}

/// The type of a column of values of types `one` and `other`, if one holds both.
fn beside(one: CastKind, other: CastKind) -> Option<CastKind> {
    use CastKind::{Decimal, Int64, Other};
    match (one, other) {
        (Other, kind) | (kind, Other) => Some(kind),
        (Decimal { scale: own, .. }, Decimal { scale, .. }) => Some(Decimal {
            digits: 38,
            scale: own.max(scale),
        }),
        (Int64, kind @ Decimal { .. }) | (kind @ Decimal { .. }, Int64) => Some(kind),
        _ if one == other || one.widens(other) => Some(one),
        _ => other.widens(one).then_some(other),
    }
}

/// `value` as a column of `kind` holds it: in units of a DECIMAL's scale, a DATE's days, or a
/// TIMESTAMP's microseconds. A NULL is 0, and so is what no such column holds.
fn units(value: &Value, kind: CastKind) -> Option<i128> {
    let scaled = |units: i128, own: u8| {
        let scale = match kind {
            CastKind::Decimal { scale, .. } => scale,
            _ => 0,
        };
        units.checked_mul(10i128.checked_pow(scale.checked_sub(own)?.into())?)
    };
    match value {
        Value::Int(value) => scaled((*value).into(), 0),
        Value::Sum(units) => scaled(*units, 0),
        Value::Decimal { units, scale } => scaled(*units, *scale),
        Value::Truth(truth) => Some((*truth).into()),
        Value::Date(day) => {
            let days = i128::from(days_from_text(day.as_bytes())?);
            let is_time = matches!(kind, CastKind::Timestamp { .. });
            Some(
                days * if is_time {
                    Ticks::Of(TimeUnit::Micros).per_day().into()
                } else {
                    1
                },
            )
        }
        Value::Timestamp { micros, .. } => Some((*micros).into()),
        Value::Float(..) | Value::Text(_) | Value::Null(_) => Some(0),
    }
}

/// The number `value` as a DOUBLE: 0 of a NULL.
fn double(value: &Value) -> f64 {
    match value {
        Value::Int(value) => *value as f64,
        Value::Float(value, _) => *value,
        // Of its digits, as each is read: a quotient would be rounded twice.
        Value::Decimal { units, scale } => format!("{units}e-{scale}").parse().unwrap_or(0.0),
        _ => 0.0,
    }
}

fn text_of(value: &Value) -> &str {
    match value {
        Value::Text(text) => text,
        _ => "",
    }
}

/// Column `id` of `texts`, `present` where not NULL.
fn texts<'t>(
    id: u32,
    texts: impl Iterator<Item = &'t str>,
    present: Vec<u8>,
) -> WcolResult<OwnedColumn> {
    let (mut offsets, mut bytes) = (vec![0], Vec::new());
    for text in texts {
        bytes.extend_from_slice(text.as_bytes());
        offsets.push(u32::try_from(bytes.len()).map_err(|_| refused("4 GiB of texts"))?);
    }
    Ok(OwnedColumn::utf8(id, offsets, bytes, present))
}

/// The one row of `written` without FROM, each SELECT item a subquery's value from `answers`, as a
/// graph of no tasks and its result columns; `None` for a query with FROM.
pub fn one_row(
    written: &Written<'_>,
    answers: &[Answer],
) -> WcolResult<Option<(ExecutionPlan, Vec<ResultColumn>)>> {
    if written.from.source != Source::OneRow {
        return Ok(None);
    }
    let clauses = written.where_.is_some() || !written.group_by.is_empty();
    if clauses || written.having.is_some() || written.limit.is_some() || written.offset.is_some() {
        return Err(refused(
            "a SELECT without FROM with WHERE, GROUP BY, HAVING or LIMIT",
        ));
    }
    let mut row = Vec::new();
    let mut columns = Vec::with_capacity(written.select.len());
    for (id, item) in (0..).zip(&written.select) {
        let Expr::Subquery(subquery) = &item.expr else {
            return Err(refused("a SELECT without FROM of other than subqueries"));
        };
        let Some(Answer::Values(values)) = answers.get(subquery.id) else {
            return Err("a subquery used as a value has no answer".into());
        };
        let Some(value) = one_value(values).map_err(sql_error)? else {
            return Err("a subquery used as a value has no value".into());
        };
        let made = column(id, std::slice::from_ref(value))?;
        row.push(made.column);
        columns.push(ResultColumn {
            name: item.alias.map_or("?column?", |alias| alias.0).to_string(),
            column: id,
            print: made.print,
        });
    }
    let batch = OwnedWcolBatch::of_columns(row)?;
    Ok(Some((ExecutionPlan::Footer(row_frames(batch)?), columns)))
}

/// The step of the rows `made`, their columns named as `items` are, else as DuckDB does.
pub(crate) fn plan_made_rows(
    made: &MadeRows<'_>,
    items: &[SelectItem<'_>],
    config: &PhysicalPlannerConfig,
) -> WcolResult<(ExecutionPlan, StepColumns)> {
    let (rows, columns) = match made {
        MadeRows::Values(rows) => (rows.len(), values(rows, items.len())?),
        MadeRows::Series(series) => {
            let (kind, values) = series.values().map_err(sql_error)?;
            // Counted before any is held, and no further than the cap.
            let rows = values.clone().take(MAX_ROWS + 1).count();
            check_size(rows, 1, 0)?;
            let column = Made {
                column: OwnedColumn::i64(0, values.collect(), vec![1; rows]),
                print: null_print(kind),
                number: Some(NumberKind::Integer),
            };
            (rows, vec![column])
        }
    };
    let names = (items.iter().zip(made.names()))
        .map(|(item, name)| item.alias.map_or(name, |alias| alias.0.to_string()));
    plan_made(columns, names.collect(), rows, config)
}

/// The columns of the `rows` a VALUES writes, `count` of them.
fn values(rows: &[Vec<Expr<'_>>], count: usize) -> WcolResult<Vec<Made>> {
    let texts = rows.iter().flatten().map(|value| match value {
        Expr::Str(text) => text.len(),
        _ => 0,
    });
    check_size(rows.len(), count, texts.sum())?;
    let columns = (0..count).map(|at| {
        let values = rows.iter().map(|row| written(&row[at]).map_err(sql_error));
        column(at as u32, &values.collect::<WcolResult<Vec<_>>>()?)
    });
    columns.collect()
}

/// Refuses `rows` rows of `columns` columns and `texts` bytes of text, past what a plan holds.
fn check_size(rows: usize, columns: usize, texts: usize) -> WcolResult<()> {
    // A value and whether it is NULL, and the row's number beside them.
    let row = (size_of::<i64>() + 1) * (columns + 1);
    let bytes = rows.saturating_mul(row).saturating_add(texts);
    if rows > MAX_ROWS || bytes > MAX_BYTES {
        return Err(refused(format!(
            "{rows} rows or more, of {bytes} bytes, that the query itself makes, past its cap of \
             {MAX_ROWS} rows and {MAX_BYTES} bytes"
        )));
    }
    Ok(())
}

/// The step that writes `rows` rows of the columns `made`, named `names`: a root alone, which its
/// plan's rows come with.
fn plan_made(
    made: Vec<Made>,
    names: Vec<String>,
    rows: usize,
    config: &PhysicalPlannerConfig,
) -> WcolResult<(ExecutionPlan, StepColumns)> {
    let catalog: Vec<CatalogColumn> = (made.iter().zip(&names))
        .map(|(made, name)| catalog_column(name, &made.column))
        .collect();
    let numbers = made.iter().map(|made| made.number).collect();
    let results: Vec<ResultColumn> = ((0..).zip(&made).zip(names))
        .map(|((column, made), name)| ResultColumn {
            name,
            column,
            print: made.print,
        })
        .collect();
    let row_id = made.len() as u32;
    let ids: Vec<i64> = (0..rows as i64).collect();
    let mut columns: Vec<OwnedColumn> = made.into_iter().map(|made| made.column).collect();
    columns.push(OwnedColumn::i64(row_id, ids.clone(), vec![1; rows]));
    let input = RowsInput::ReadBack {
        row_id,
        ids,
        beside: row_frames(OwnedWcolBatch::of_columns(columns)?)?,
    };
    let project = root_project(config.sink, &None, &results).map(CoordinatorStep::Project);
    let tail = TailProgram {
        steps: project.into_iter().collect(),
        sink: row_sink(config.sink, &catalog, &[], &results)?,
    };
    let graph = build_row_graph(Vec::new(), row_root_program(0, input, tail), config)?;
    let columns = StepColumns { results, numbers };
    Ok((ExecutionPlan::Graph(graph), columns))
}

/// How a file holds the values of `column`.
fn catalog_column(name: &str, column: &OwnedColumn) -> CatalogColumn {
    let (physical, logical) = match column.data {
        OwnedData::I64(_) => (PhysicalType::Int64, Logical::None),
        OwnedData::F64(_) => (PhysicalType::Double, Logical::None),
        OwnedData::DictId { .. } | OwnedData::Utf8 { .. } => {
            (PhysicalType::ByteArray, Logical::String)
        }
    };
    let null_free = !column.present.contains(&0);
    CatalogColumn {
        name: name.to_string(),
        physical,
        type_length: 0,
        logical,
        max_def: (!null_free).into(),
        max_rep: 0,
        null_free,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::sql_parser::parse_query;
    use wcol_data::error::ErrorClass;
    use wcol_data::{FloatVec, IntVec};

    /// More than one row for a value is the request's mistake without FROM, as it is with one.
    #[test]
    fn a_value_of_more_than_one_row_is_bad_input() {
        let written = parse_query("SELECT (SELECT a FROM t) AS a").unwrap();
        let row = |values| one_row(&written, &[Answer::Values(values)]);
        assert!(matches!(row(vec![Value::Int(1)]), Ok(Some(_))));
        let error = row(vec![Value::Int(1), Value::Int(2)]).unwrap_err();
        assert_eq!(error.class(), ErrorClass::BadInput, "{error}");
    }

    /// A column holds each value in the type that holds them all, a DECIMAL in the most places.
    #[test]
    fn a_column_is_of_the_type_that_holds_its_values() {
        let decimal = |units, scale| Value::Decimal { units, scale };
        let null = Value::Null(CastKind::Other);
        let made = |values: &[Value]| column(0, values).map(|made| (made.column.data, made.print));
        let ints = |values: &[Value]| match made(values) {
            Ok((OwnedData::I64(IntVec::I64(values)), print)) => (values, print),
            _ => panic!("no integers: {values:?}"),
        };
        let mixed = [decimal(10, 2), Value::Int(3), null.clone(), decimal(-5, 1)];
        assert_eq!(
            ints(&mixed),
            (vec![10, 300, 0, -50], Print::Decimal { scale: 2 })
        );
        let unit = TimeUnit::Micros;
        let time = Print::Timestamp { unit, utc: false };
        let day = Value::Date("1970-01-02".into());
        let at = Value::Timestamp {
            micros: 1,
            utc: false,
        };
        assert_eq!(ints(&[at, day.clone()]), (vec![1, 86_400_000_000], time));
        assert_eq!(ints(&[null.clone(), null]), (vec![0, 0], Print::Plain));
        let doubles = made(&[decimal(35, 2), Value::Float(1.5, NumberKind::Double)]);
        let Ok((OwnedData::F64(FloatVec::F64(doubles)), _)) = doubles else {
            panic!("no doubles")
        };
        assert_eq!(doubles, [0.35, 1.5]);
        let text = Value::Text("1".into());
        for two in [
            [Value::Int(1), text.clone()],
            [Value::Truth(true), Value::Int(1)],
            [day, text],
            [Value::Int(i64::MAX), decimal(1, 1)],
        ] {
            assert_eq!(
                made(&two).err().unwrap().class(),
                ErrorClass::Refused,
                "{two:?}"
            );
        }
    }

    #[test]
    fn rows_past_a_cap_are_refused_by_its_name() {
        assert!(check_size(200_000, 1, 0).is_ok());
        for (rows, columns, texts) in [(MAX_ROWS + 1, 0, 0), (300_000, 1, 0), (1, 1, MAX_BYTES)] {
            let refused = check_size(rows, columns, texts).unwrap_err().to_string();
            assert!(refused.contains("past its cap of 1000000 rows and 4194304 bytes"));
        }
    }
}
