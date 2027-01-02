use super::*;
use crate::plan::logical::{Aggregate, Having};
use crate::plan::sql_parser::{parse_query, CastKind};
use wcol_aggregate::Bound;
use wcol_data::catalog::TimeUnit;
use wcol_data::error::{ErrorClass, WcolError};
use wcol_exec::program::compute::MathFn;
use wcol_exec::program::compute::{
    ArithOp, Branch, CastTo, ColumnExpr, Computed, DateField, Ends, Matches, TextMap, Ticks, Type,
    Value,
};
use wcol_exec::program::types::{AddMultiple, AggExpr, AggKind, Apply, GroupValue, ValueOp};
use wcol_predicate::Literal;

fn columns() -> Vec<Column<'static>> {
    vec![
        Column {
            name: "CounterID",
            kind: ColumnKind::Number,
            numbers: Some(Numbers::Int64),
            print: Print::Plain,
            side: None,
            read: true,
        },
        Column {
            name: "Income",
            kind: ColumnKind::Number,
            numbers: Some(Numbers::Int64),
            print: Print::Plain,
            side: None,
            read: true,
        },
        Column {
            name: "URL",
            kind: ColumnKind::Text,
            numbers: None,
            print: Print::Plain,
            side: None,
            read: true,
        },
    ]
}

fn plan(sql: &str) -> Result<WcolLogicalPlan, PlanError> {
    let query = parse_query(sql).unwrap();
    plan_query(&query, &columns()).map(|(logical, _)| logical)
}

/// IN and comparisons of a subquery's answer hold SQL's NULL rules: IN of no value holds
/// for no row and NOT IN of none for every row, NULL's too; with a NULL among its values IN
/// holds only where one matches, and NOT IN for no row; a comparison with NULL, a value
/// subquery's answer without a row, holds for none. An unanswered subquery is refused.
#[test]
fn a_subquery_answer_holds_sql_null_rules() {
    use crate::plan::sql_parser::{inline, Answer, Value};
    let filter = |sql: &str, values: Vec<Value>| {
        let answers = [Answer::Values(values)];
        let (query, written) = inline(&parse_query(sql).unwrap(), &answers).unwrap();
        plan_lowered(query, &written, &columns()).unwrap().0.filter
    };
    let null = |negated| Predicate::IsNull { column: 1, negated };
    let none = vec![null(false), null(true)];
    let every = vec![Predicate::Or(vec![vec![null(false)], vec![null(true)]])];
    let listed = |negated| {
        let not = if negated { "NOT " } else { "" };
        format!("SELECT COUNT(*) FROM hits WHERE Income {not}IN (SELECT Income FROM hits)")
    };
    let one_null = || vec![Value::Int(1), Value::Null(CastKind::Int64)];
    assert_eq!(filter(&listed(false), vec![]), none);
    assert_eq!(filter(&listed(true), vec![]), every);
    assert_eq!(filter(&listed(true), one_null()), none);
    let one = plan("SELECT COUNT(*) FROM hits WHERE Income IN (1)").unwrap();
    assert_eq!(filter(&listed(false), one_null()), one.filter);
    let compared = "SELECT COUNT(*) FROM hits WHERE (SELECT MAX(Income) FROM hits) < Income";
    assert_eq!(filter(compared, vec![Value::Null(CastKind::Int64)]), none);
    assert!(matches!(
        plan(&listed(false)),
        Err(PlanError::Unsupported(_))
    ));
}

/// LIKE of a number is the request's mistake, as DuckDB has it, when the query is planned.
#[test]
fn like_of_a_number_is_refused() {
    for sql in [
        "SELECT COUNT(*) FROM hits WHERE CounterID LIKE '3%'",
        "SELECT COUNT(*) FROM hits WHERE Income NOT LIKE '%'",
    ] {
        assert_eq!(plan(sql), Err(PlanError::TextForNumber), "{sql}");
    }
}

/// IS NULL and IS NOT NULL test a column's validity, NOT included; of an expression they
/// are refused.
#[test]
fn is_null_tests_a_column() {
    let planned =
        plan("SELECT COUNT(*) FROM hits WHERE url IS NULL AND NOT Income IS NOT NULL").unwrap();
    let null = |column| Predicate::IsNull {
        column,
        negated: false,
    };
    assert_eq!(planned.filter, vec![null(2), null(1)]);
    assert_eq!(planned.columns, vec![1, 2]);
    assert_eq!(
        plan("SELECT URL FROM hits WHERE URL IS NOT NULL")
            .unwrap()
            .filter,
        vec![Predicate::IsNull {
            column: 2,
            negated: true
        }]
    );
}

/// SELECT DISTINCT plans as grouping by its list, with no aggregate.
#[test]
fn distinct_plans_as_a_grouping() {
    assert_eq!(
        plan("SELECT DISTINCT URL, CounterID FROM hits WHERE Income > 0 ORDER BY 2 LIMIT 3"),
        plan("SELECT URL, CounterID FROM hits WHERE Income > 0 GROUP BY URL, CounterID ORDER BY 2 LIMIT 3"),
    );
}

/// NOT is planned as the predicate it negates, and OR as one predicate of its branches,
/// each a conjunction, a parenthesized OR's spliced in; the scan reads every column it tests.
#[test]
fn not_is_its_opposite_and_or_holds_its_branches() {
    let count = |predicate| plan(&format!("SELECT COUNT(*) FROM hits WHERE {predicate}"));
    assert_eq!(
        count("NOT (CounterID = 1 OR URL LIKE '%x%')"),
        count("CounterID <> 1 AND URL NOT LIKE '%x%'"),
    );
    assert_eq!(
        count("NOT (CounterID = 1 AND Income = 2)"),
        count("CounterID <> 1 OR Income <> 2"),
    );
    let planned = count(
        "Income > 0 AND (CounterID = 1 OR URL = 'a' AND Income < 9 OR (CounterID = 2 OR \
         Income IS NULL))",
    )
    .unwrap();
    let int = |column, op, value| compare(column, op, Literal::Int(value));
    let or = Predicate::Or(vec![
        vec![int(0, CmpOp::Eq, 1)],
        vec![
            compare(2, CmpOp::Eq, Literal::Text("a".into())),
            int(1, CmpOp::Lt, 9),
        ],
        vec![int(0, CmpOp::Eq, 2)],
        vec![Predicate::IsNull {
            column: 1,
            negated: false,
        }],
    ]);
    assert_eq!(planned.filter, vec![int(1, CmpOp::Gt, 0), or]);
    assert_eq!(planned.columns, vec![0, 1, 2]);
}

/// An OR of equalities and IN lists on one column is one IN list of their values; one on
/// two columns, or with another test, stays an OR.
#[test]
fn an_or_of_equalities_on_one_column_is_its_list() {
    let count = |predicate| plan(&format!("SELECT COUNT(*) FROM hits WHERE {predicate}"));
    assert_eq!(
        count("CounterID = 1 OR CounterID IN (2, 3) OR 4 = CounterID"),
        count("CounterID IN (1, 2, 3, 4)"),
    );
    for predicate in [
        "CounterID = 1 OR Income = 1",
        "CounterID = 1 OR CounterID > 5",
        "CounterID = 1 OR CounterID NOT IN (2)",
        "CounterID = 1 OR CounterID = 2 AND Income = 3",
    ] {
        let filter = count(predicate).unwrap().filter;
        assert!(matches!(filter[..], [Predicate::Or(_)]), "{predicate}");
    }
}

/// Lowering and planning walk a chain in a loop: the largest conjunction or disjunction the
/// parser reads, negated or not, plans on a thread with half of Wasm's 1 MiB stack, built
/// for debugging as for release.
#[test]
fn the_largest_conjunction_plans_on_half_the_wasm_stack() {
    let terms = |joint| ["CounterID = 1", "Income = 2"].repeat(500).join(joint);
    let planned = |sql: String| {
        let small = std::thread::Builder::new().stack_size(512 << 10);
        small
            .spawn(move || plan(&sql).map(|_| ()))
            .unwrap()
            .join()
            .unwrap()
    };
    let query = |predicate: &str| format!("SELECT COUNT(*) FROM hits WHERE {predicate}");
    for terms in [terms(" AND "), terms(" OR ")] {
        assert_eq!(planned(query(&terms)), Ok(()));
        assert_eq!(planned(query(&format!("NOT ({terms})"))), Ok(()));
    }
}

/// A query runs as lowered, and its result columns are named as written, as DuckDB names
/// them: `count(1)` though it counts rows, and a column by its own name.
#[test]
fn results_are_named_as_written() {
    let query =
        parse_query("SELECT COUNT(1), h.url, SUM(h.Income) FROM hits h GROUP BY h.URL").unwrap();
    let (logical, output) = plan_query(&query, &columns()).unwrap();
    let names: Vec<_> = output.iter().map(|item| item.name.as_str()).collect();
    assert_eq!(names, ["count(1)", "URL", "sum(h.Income)"]);
    let plain = plan("SELECT COUNT(*), URL, SUM(Income) FROM hits GROUP BY URL").unwrap();
    assert_eq!(logical, plain);
}

/// A column is named in either case of its ASCII letters, as DuckDB names columns, and so
/// is an alias; a bare column keeps its own name in the result. A name two columns answer
/// to is refused.
#[test]
fn a_column_is_named_in_any_case() {
    let exact = plan(
        "SELECT URL, COUNT(*) AS c FROM hits WHERE CounterID = 1 GROUP BY URL ORDER BY c DESC",
    );
    let other = plan(
        "select url, count(*) as c from hits where counterid = 1 group by Url order by C desc",
    );
    assert_eq!(exact, other);
    let query = parse_query("SELECT url, income AS i FROM hits").unwrap();
    let (_, output) = plan_query(&query, &columns()).unwrap();
    let names: Vec<_> = output.iter().map(|item| item.name.as_str()).collect();
    assert_eq!(names, ["URL", "i"]);

    let table = ["a", "A"].map(|name| Column {
        name,
        kind: ColumnKind::Number,
        numbers: Some(Numbers::Int64),
        print: Print::Plain,
        side: None,
        read: true,
    });
    for (sql, name) in [
        ("SELECT a FROM t", "a"),
        ("SELECT COUNT(*) FROM t WHERE A = 1", "A"),
        ("SELECT a, COUNT(*) FROM t GROUP BY a", "a"),
        ("SELECT SUM(a) FROM t", "a"),
    ] {
        let query = parse_query(sql).unwrap();
        let planned = plan_query(&query, &table).map(|_| ());
        let ambiguous = PlanError::AmbiguousColumn {
            name: name.into(),
            could_be: "a or A".into(),
        };
        assert_eq!(planned, Err(ambiguous), "{sql}");
    }
    let query = parse_query("SELECT a FROM t").unwrap();
    let error = WcolError::from(plan_query(&query, &table).unwrap_err());
    assert_eq!(error.class(), ErrorClass::BadInput);
    assert_eq!(
        error.as_str(),
        "column \"a\" is ambiguous: it could be a or A"
    );
}

/// A name the query gets wrong is the request's mistake, and what it is told names it.
#[test]
fn a_name_the_table_lacks_is_named() {
    for (sql, text) in [
        ("SELECT nope FROM hits", "unknown column \"nope\""),
        (
            "SELECT COUNT(*) FROM hits WHERE Nope = 1",
            "unknown column \"Nope\"",
        ),
        (
            "SELECT URL FROM hits ORDER BY h.URL",
            "the query reads no table named \"h\"",
        ),
    ] {
        let query = parse_query(sql).unwrap();
        let error = WcolError::from(plan_query(&query, &columns()).unwrap_err());
        assert_eq!(error.class(), ErrorClass::BadInput, "{sql}");
        assert_eq!(error.as_str(), text, "{sql}");
    }
}

fn compare(column: u32, op: CmpOp, value: Literal) -> Predicate {
    Predicate::Compare { column, op, value }
}

fn sort_columns(plan: &WcolLogicalPlan) -> Vec<(u32, bool)> {
    let column = |key: &SortKey| match key.target {
        SortTarget::Column(column) => column,
        SortTarget::Aggregate(_) => panic!("{key:?}"),
    };
    plan.sort
        .iter()
        .map(|key| (column(key), key.order.descending))
        .collect()
}

/// Each expression a query groups, aggregates or orders by is one computed column,
/// numbered after the table's columns and its row id, however often it is written; the
/// scan reads what it is computed from.
#[test]
fn expressions_become_computed_columns_once_each() {
    let plan = plan(
        "SELECT 1, Income - 1, DATE_TRUNC('minute', toDateTime(CounterID)) AS m, \
         AVG(length(URL)), AVG(strlen(URL)), COUNT(*) FROM hits \
         GROUP BY 1, Income - 1, DATE_TRUNC('minute', toDateTime(CounterID)) \
         ORDER BY DATE_TRUNC('minute', toDateTime(CounterID)), Income - 1",
    )
    .unwrap();
    let computed = |id, expr| Computed { id, expr };
    assert_eq!(
        plan.computed,
        vec![
            computed(4, ColumnExpr::Constant(Value::Int(1))),
            computed(
                5,
                ColumnExpr::Arith {
                    op: ArithOp::Sub,
                    left: 1,
                    right: 4,
                    of: Type::Int,
                }
            ),
            computed(
                6,
                ColumnExpr::DateTrunc {
                    column: 0,
                    field: DateField::Minute,
                    ticks: Ticks::Of(TimeUnit::Seconds),
                }
            ),
            computed(7, ColumnExpr::CharLength { text: 2 }),
            computed(8, ColumnExpr::ByteLength { text: 2 }),
        ]
    );
    assert_eq!(plan.columns, vec![0, 1, 2]);
    assert_eq!(plan.aggregate().unwrap().group_by, vec![4, 5, 6]);
    assert_eq!(sort_columns(&plan), vec![(6, false), (5, false)]);
}

#[test]
fn a_group_by_names_a_select_alias_no_column_has() {
    let plan_of =
        |sql: &str| plan(sql).map(|plan| (plan.computed.clone(), plan.aggregate().cloned()));
    let (computed, aggregate) = plan_of(
        "SELECT CounterID, extract(minute FROM toDateTime(Income)) AS m, COUNT(*) \
         FROM hits GROUP BY CounterID, m ORDER BY COUNT(*) DESC LIMIT 10",
    )
    .unwrap();
    let minutes = ColumnExpr::MinuteOfHour { seconds: 1 };
    assert_eq!(
        computed,
        vec![Computed {
            id: 4,
            expr: minutes
        }]
    );
    assert_eq!(aggregate.unwrap().group_by, vec![0, 4]);
    // `Income` is a column: the query groups by it, which leaves `CounterID` ungrouped.
    let shadowed = "SELECT CounterID AS Income, COUNT(*) FROM hits GROUP BY Income";
    assert!(plan(shadowed).is_err());
}

/// A HAVING that bounds one count or whole-number sum runs on the reducers ([`Bound`]); any other
/// keeps a group by a truth computed once its values are final. A sum's bound leaves out 0, which
/// a group of NULLs holds.
#[test]
fn having_bounds_one_count_or_sum() {
    let having = |sql: &str| {
        let plan = plan(sql)?;
        let agg = plan
            .aggregate()
            .cloned()
            .ok_or(PlanError::Unsupported("rows"))?;
        Ok::<_, PlanError>((agg.having, agg.aggregates.len()))
    };
    let q = |having: &str| {
        format!("SELECT CounterID, COUNT(*) FROM hits GROUP BY CounterID HAVING {having}")
    };
    let bound = |aggregate, min, max| {
        Having::Bound(Bound {
            aggregate,
            min,
            max,
        })
    };
    let cases = [
        ("COUNT(*) > 100000", bound(0, 100_001, i128::MAX)),
        ("5 < COUNT(*) AND COUNT(*) <= 10", bound(0, 6, 10)),
        ("COUNT(*) = 7 AND COUNT(*) >= -3", bound(0, 7, 7)),
        ("COUNT(*) < 0", bound(0, i128::MIN, -1)),
        ("COUNT(*) > 1.5", bound(0, 2, i128::MAX)),
        ("COUNT(*) = 1.5", bound(0, 1, 0)),
    ];
    for (condition, expect) in cases {
        assert_eq!(having(&q(condition)), Ok((expect, 1)), "{condition}");
    }
    // A count the SELECT list lacks is aggregated for HAVING alone.
    let sql = "SELECT CounterID, SUM(Income) FROM hits GROUP BY CounterID \
               HAVING COUNT(Income) >= 2";
    assert_eq!(having(sql), Ok((bound(1, 2, i128::MAX), 2)));
    let sums = [
        ("SUM(Income) > 1", bound(1, 2, i128::MAX)),
        ("SUM(Income) >= 1.5", bound(1, 2, i128::MAX)),
        ("SUM(Income) < 0", bound(1, i128::MIN, -1)),
        ("SUM(Income) < 10 AND SUM(Income) >= 3", bound(1, 3, 9)),
    ];
    for (condition, expect) in sums {
        assert_eq!(having(&q(condition)), Ok((expect, 2)), "{condition}");
    }
    for condition in [
        "SUM(Income) >= 0",
        "SUM(Income) < 10",
        "SUM(Income + 1) > 1",
        "AVG(Income) > 1",
        "MIN(Income) > 1",
        "SUM(Income) > 1 AND COUNT(*) > 1",
        "COUNT(*) <> 3",
        "COUNT(*) > 1 AND COUNT(Income) > 1",
        "COUNT(DISTINCT Income) > 1",
        "COUNT(*) > 10 OR COUNT(*) = 1",
    ] {
        let plan = plan(&q(condition)).unwrap();
        let agg = plan.aggregate().unwrap();
        assert!(matches!(agg.having, Having::Truth(_)), "{condition}");
    }
    // Beside a COUNT(DISTINCT) the bound waits for the reducers' output, and a truth says the same.
    let sql = "SELECT CounterID, COUNT(DISTINCT Income) FROM hits GROUP BY CounterID \
               HAVING COUNT(*) > 1";
    let pairs = plan(sql).unwrap().aggregate().unwrap().clone();
    let of = Bound {
        aggregate: 1,
        min: 2,
        max: i128::MAX,
    };
    let beside = Having::BoundOfPairs {
        bound: of,
        truth: 0,
    };
    assert_eq!(pairs.having, beside);
    assert_eq!(pairs.folded().having, Having::Bound(of));
    let refused = [
        q("COUNT(*) IN (1, 2)"),
        q("MIN(URL) > 1"),
        "SELECT COUNT(*) FROM hits HAVING COUNT(*) > 1".into(),
    ];
    for sql in refused {
        assert!(
            matches!(plan(&sql), Err(PlanError::Unsupported(_))),
            "{sql}"
        );
    }
}

#[test]
fn a_query_groups_by_at_most_max_group_keys_keys() {
    let keys = |n: usize| {
        let keys: Vec<String> = (1..=n).map(|k| format!("Income + {k}")).collect();
        let keys = keys.join(", ");
        format!("SELECT {keys}, COUNT(*) FROM hits GROUP BY {keys}")
    };
    assert_eq!(
        plan(&keys(MAX_GROUP_KEYS))
            .unwrap()
            .aggregate()
            .unwrap()
            .group_by
            .len(),
        MAX_GROUP_KEYS
    );
    assert!(plan(&keys(MAX_GROUP_KEYS + 1)).is_err());
}

#[test]
fn a_computed_column_takes_arguments_of_its_type() {
    for sql in [
        "SELECT length(Income), COUNT(*) FROM hits GROUP BY length(Income)",
        "SELECT URL - 1, COUNT(*) FROM hits GROUP BY URL - 1",
        "SELECT toDateTime(URL), COUNT(*) FROM hits GROUP BY toDateTime(URL)",
        "SELECT DATE_TRUNC('hour', CounterID), COUNT(*) FROM hits \
         GROUP BY DATE_TRUNC('hour', CounterID)",
    ] {
        assert!(matches!(plan(sql), Err(PlanError::Unsupported(_))), "{sql}");
    }
}

/// `CASE` is a column the scan computes from its values' columns, of their one type; the
/// scan reads its predicates' columns too.
#[test]
fn a_case_becomes_a_column_of_its_values() {
    let texts = plan(
        "SELECT CASE WHEN (CounterID = 0 AND Income > 2) THEN URL ELSE '' END AS Src, \
         AVG(length(CASE WHEN (CounterID = 0 AND Income > 2) THEN URL ELSE '' END)) \
         FROM hits GROUP BY Src",
    )
    .unwrap();
    let computed = |id, expr| Computed { id, expr };
    let case = ColumnExpr::Case {
        branches: vec![Branch {
            when: vec![
                compare(0, CmpOp::Eq, Literal::Int(0)),
                compare(1, CmpOp::Gt, Literal::Int(2)),
            ],
            then: 2,
        }],
        otherwise: Some(4),
        of: Type::Text,
    };
    let empty = ColumnExpr::Constant(Value::Text(String::new()));
    let length = ColumnExpr::CharLength { text: 5 };
    assert_eq!(
        texts.computed,
        vec![computed(4, empty), computed(5, case), computed(6, length)]
    );
    assert_eq!(texts.columns, vec![0, 1, 2]);
    assert_eq!(texts.aggregate().unwrap().group_by, vec![5]);
    let numbers = plan(
        "SELECT SUM(CASE WHEN CounterID = 1 THEN 1 WHEN URL LIKE '%a' THEN Income END) \
         FROM hits",
    )
    .unwrap();
    let [.., Computed {
        expr: ColumnExpr::Case { branches, of, .. },
        ..
    }] = &numbers.computed[..]
    else {
        panic!("{:?}", numbers.computed)
    };
    assert_eq!((branches.len(), *of), (2, Type::Int));
    for sql in [
        "SELECT CASE WHEN CounterID = 1 THEN URL END AS s FROM hits GROUP BY s",
        "SELECT CASE WHEN CounterID = 1 THEN CASE WHEN Income = 1 THEN URL END END AS s \
         FROM hits GROUP BY s",
        "SELECT CASE WHEN CounterID = 1 THEN NULL END AS s FROM hits GROUP BY s",
    ] {
        assert!(plan(sql).is_ok(), "{sql}");
    }
    // Values of one type, and predicates on the table's columns.
    for sql in [
        "SELECT CASE WHEN CounterID = 1 THEN Income ELSE '' END AS s FROM hits GROUP BY s",
        "SELECT CASE WHEN CounterID = 1 THEN URL ELSE 0 END AS s FROM hits GROUP BY s",
        "SELECT CASE WHEN CounterID = 1 THEN 1.5 ELSE URL END AS s FROM hits GROUP BY s",
        "SELECT CASE WHEN Nope = 1 THEN URL END AS s FROM hits GROUP BY s",
    ] {
        assert!(plan(sql).is_err(), "{sql}");
    }
}

/// A CASE's predicates test expressions as they test columns, each computed before it.
#[test]
fn a_case_tests_expressions() {
    let planned = plan(
        "SELECT CASE WHEN LOWER(URL) LIKE '%.html%' THEN 1 WHEN length(URL) <= 10 THEN 2 \
         END AS k, COUNT(*) FROM hits GROUP BY k",
    )
    .unwrap();
    let like = Predicate::Like {
        column: 4,
        pattern: "%.html%".into(),
        negated: false,
    };
    let short = compare(5, CmpOp::LtEq, Literal::Int(10));
    let branches = vec![
        Branch {
            when: vec![like],
            then: 6,
        },
        Branch {
            when: vec![short],
            then: 7,
        },
    ];
    let case = ColumnExpr::Case {
        branches,
        otherwise: None,
        of: Type::Int,
    };
    assert_eq!(planned.computed[4], Computed { id: 8, expr: case });
    assert_eq!(planned.aggregate().unwrap().group_by, vec![8]);
}

/// LIKE of a pattern that is a row's own is a column of its truth, which NOT LIKE tests for 0; of
/// one that is every row's, joined of constants or not, it stays a test of the text. No other
/// pattern may be a row's own.
#[test]
fn a_rows_own_pattern_makes_a_column_of_like() {
    let filter = |sql: &str| plan(&format!("SELECT COUNT(*) FROM hits WHERE {sql}"));
    for (sql, pattern, computed, holds) in [
        ("URL LIKE LOWER(URL)", 4, 5, 1),
        ("URL NOT LIKE LOWER(URL)", 4, 5, 0),
        ("NOT (URL LIKE '%' || LOWER(URL) || '%')", 5, 6, 0),
    ] {
        let planned = filter(sql).unwrap();
        let like = ColumnExpr::Like { text: 2, pattern };
        let last = planned.computed.last().unwrap();
        assert_eq!((last.id, &last.expr), (computed, &like), "{sql}");
        let test = compare(computed, CmpOp::Eq, Literal::Int(holds));
        assert_eq!(planned.filter, [test], "{sql}");
    }
    let constant = filter("URL LIKE '%' || 'a' || '%'").unwrap();
    assert_eq!(constant.computed, []);
    assert!(matches!(constant.filter[..], [Predicate::Like { .. }]));
    assert_eq!(
        filter("URL LIKE CounterID").unwrap_err(),
        PlanError::TextForNumber
    );
    for sql in [
        "URL ILIKE LOWER(URL)",
        "URL GLOB LOWER(URL)",
        "URL LIKE LOWER(URL) ESCAPE '!'",
        "URL ~ LOWER(URL)",
        "starts_with(URL, LOWER(URL))",
    ] {
        let refused = filter(sql).unwrap_err();
        assert!(
            matches!(refused, PlanError::Unsupported(why) if why.contains("row to row")),
            "{sql}: {refused:?}"
        );
    }
}

/// A float literal is a constant DOUBLE column, a negated one too, and arithmetic with
/// it a float; one past DOUBLE's range is refused.
#[test]
fn a_float_literal_is_a_float_constant() {
    let planned = plan("SELECT Income - 0.5 AS a, Income * -2.5 AS b FROM hits").unwrap();
    let float = |value: f64| ColumnExpr::Constant(Value::Float(value.to_bits()));
    let exprs: Vec<_> = planned.computed.iter().map(|c| c.expr.clone()).collect();
    assert_eq!(exprs[0], float(0.5));
    assert_eq!(exprs[2], float(-2.5));
    let of = |expr: &ColumnExpr| expr.ty();
    assert_eq!((of(&exprs[1]), of(&exprs[3])), (Type::Float, Type::Float));
    assert_eq!(
        plan("SELECT Income * 1e999 AS a FROM hits").err(),
        Some(PlanError::Unsupported("a number past DOUBLE's range"))
    );
}

/// A number past DOUBLE's range is infinite, as DuckDB reads it. A column compares with it; as
/// a value it is refused, valid SQL the scan does not compute.
#[test]
fn a_number_past_doubles_range_compares_as_infinity_and_is_no_value() {
    use wcol_data::error::{ErrorClass, WcolError};
    let filter = |predicate: &str| {
        let sql = format!("SELECT URL FROM hits WHERE {predicate}");
        plan(&sql).unwrap().filter
    };
    let (above, below) = (f64::INFINITY, f64::NEG_INFINITY);
    let income = |op, value| vec![compare(1, op, Literal::float(value))];
    assert_eq!(filter("Income < 1e999"), income(CmpOp::Lt, above));
    assert_eq!(filter("Income > -1e999"), income(CmpOp::Gt, below));
    for value in ["SELECT 1e999 FROM hits", "SELECT -1e999 FROM hits"] {
        let refused = WcolError::from(plan(value).unwrap_err());
        assert_eq!(refused.class(), ErrorClass::Refused, "{value}");
        let text = "unsupported sql: a number past DOUBLE's range";
        assert_eq!(refused.as_str(), text, "{value}");
    }
}

/// Only a text's cast that fails is read of its branch's rows alone: a TRY_CAST fails for none,
/// and a number's cast is one column for every branch.
#[test]
fn a_cast_but_of_a_text_that_fails_is_not_guarded() {
    for cast in [
        "CAST(Income AS BIGINT)",
        "CAST(Income AS DOUBLE)",
        "CAST(Income * 2 AS INTEGER)",
        "TRY_CAST(Income * 2 AS INTEGER)",
        "TRY_CAST(URL AS INTEGER)",
        "TRY_CAST(URL AS DOUBLE)",
    ] {
        let sql = format!("SELECT CASE WHEN Income > 1 THEN {cast} END AS k FROM hits");
        let computed = plan(&sql).unwrap().computed;
        let cases = (computed.iter()).filter(|c| matches!(c.expr, ColumnExpr::Case { .. }));
        assert_eq!(cases.count(), 1, "{sql}: {computed:?}");
    }
}

/// Which rows each cast is read of takes as much of the plan as what it is a part of: a chain of
/// twice as many branches or terms plans to about twice as much, not four times.
#[test]
fn the_guards_of_casts_grow_with_what_is_written() {
    let joined = |n: i32, by: &str, term: &dyn Fn(i32) -> String| {
        (0..n).map(term).collect::<Vec<_>>().join(by)
    };
    let value = |i| format!("WHEN Income = {i} THEN CAST(URL AS INTEGER) + {i}");
    let condition = |i| format!("WHEN CAST(URL AS INTEGER) = {i} THEN {i}");
    let term = |i| format!("CAST(URL AS INTEGER) + Income <> {i}");
    let queries: [&dyn Fn(i32) -> String; 5] = [
        &|n| format!("SELECT CASE {} END AS k FROM hits", joined(n, " ", &value)),
        &|n| {
            format!(
                "SELECT CASE {} END AS k FROM hits",
                joined(n, " ", &condition)
            )
        },
        &|n| format!("SELECT URL FROM hits WHERE {}", joined(n, " AND ", &term)),
        &|n| format!("SELECT URL FROM hits WHERE {}", joined(n, " OR ", &term)),
        &|n| {
            format!(
                "SELECT COALESCE({}, 1) AS k FROM hits",
                joined(n, ", ", &|i| { format!("CAST(URL AS INTEGER) + {i}") })
            )
        },
    ];
    for query in queries {
        let size = |n| format!("{:?}", plan(&query(n)).unwrap().computed).len();
        let (once, twice) = (size(150), size(300));
        assert!(twice < once * 5 / 2, "{}: {once} to {twice}", query(2));
    }
}

/// Arithmetic, casts, FLOOR and comparisons of numbers are number columns the scan
/// computes, a literal a constant column, a negated literal still one; `/` and a float
/// operand make a float. A comparison of two expressions in a branch tests its column for
/// 1. Over aggregates a cast to DOUBLE is a product with 1.0.
#[test]
fn arithmetic_and_casts_become_number_columns() {
    let planned = plan(
        "SELECT CASE WHEN URL = '' THEN -1 \
         ELSE CAST(FLOOR(CAST(length(URL) AS DOUBLE PRECISION) / 50) AS INTEGER) * 50 END \
         AS k, MOD(Income, 10) AS r, COUNT(*) FROM hits GROUP BY k, r",
    )
    .unwrap();
    let arith = |op, left, right, of| ColumnExpr::Arith {
        op,
        left,
        right,
        of,
    };
    let int = |value| ColumnExpr::Constant(Value::Int(value));
    let cast = |column, to| ColumnExpr::Cast { column, to };
    let exprs: Vec<_> = planned.computed.iter().map(|c| c.expr.clone()).collect();
    assert_eq!(
        exprs[..8],
        [
            ColumnExpr::CharLength { text: 2 },
            cast(4, CastTo::Float),
            int(50),
            arith(ArithOp::Div, 5, 6, Type::Float),
            ColumnExpr::Math {
                column: 7,
                f: MathFn::Floor,
            },
            cast(8, CastTo::Int32),
            arith(ArithOp::Mul, 9, 6, Type::Int),
            int(-1),
        ]
    );
    assert_eq!(exprs[9..], [int(10), arith(ArithOp::Rem, 1, 13, Type::Int)]);

    let padded = plan(
        "SELECT CounterID, SUM(CASE WHEN length(URL) <> length(TRIM(URL)) THEN 1 ELSE 0 END), \
         CAST(SUM(length(URL)) AS DOUBLE PRECISION) / COUNT(*) FROM hits GROUP BY CounterID",
    )
    .unwrap();
    let unequal = ColumnExpr::Compare {
        op: CmpOp::NotEq,
        left: 4,
        right: 6,
    };
    assert_eq!(padded.computed[3].expr, unequal);
    let ColumnExpr::Case { branches, .. } = &padded.computed[6].expr else {
        panic!("{:?}", padded.computed);
    };
    assert_eq!(branches[0].when, [compare(7, CmpOp::Eq, Literal::Int(1))]);
    let one = Operand::Float(1f64.to_bits());
    let computed = &padded.aggregate().unwrap().computed;
    assert!(matches!(
        computed[0],
        GroupValue::Apply(Apply { op: ValueOp::Mul, right, .. }) if right == one
    ));

    for sql in [
        "SELECT CAST(Income AS SMALLINT), COUNT(*) FROM hits GROUP BY 1",
        "SELECT CAST(SUM(Income) AS BIGINT) FROM hits",
        "SELECT SUM(Income) % 2 FROM hits",
    ] {
        assert!(matches!(plan(sql), Err(PlanError::Unsupported(_))), "{sql}");
    }
}

/// A table's floats are numbers the scan computes with as they are. ROUND of a float rounds
/// it there, and of an integer is the integer.
#[test]
fn a_tables_floats_compute_and_round() {
    let mut table = columns();
    table.push(Column {
        name: "share",
        kind: ColumnKind::Number,
        numbers: Some(Numbers::Float(NumberKind::Double)),
        print: Print::Plain,
        side: None,
        read: true,
    });
    let plan = |sql| parse_query(sql).map(|query| plan_query(&query, &table));
    let (planned, _) = plan("SELECT ROUND(share * 10, 1), ROUND(Income), FLOOR(share) FROM hits")
        .unwrap()
        .unwrap();
    let exprs: Vec<_> = planned.computed.iter().map(|c| c.expr.clone()).collect();
    let times = ColumnExpr::Arith {
        op: ArithOp::Mul,
        left: 3,
        right: 5,
        of: Type::Float,
    };
    assert_eq!(
        exprs,
        [
            ColumnExpr::Constant(Value::Int(10)),
            times,
            ColumnExpr::Round {
                column: 6,
                places: 1
            },
            ColumnExpr::Math {
                column: 3,
                f: MathFn::Floor,
            },
        ]
    );
    assert_eq!(planned.project(), Some(&[7, 1, 8][..]));
}

/// `||` of one text column and constants maps the column's values, the constants run
/// together; of more columns, or an integer, it joins them row by row. An integer cast to
/// text joins it alone, and text cast to text is itself. Of a float, or over aggregates,
/// it is refused.
#[test]
fn joined_text_is_a_map_or_a_join() {
    let planned = plan(
        "SELECT 'a' || URL || 'b' || 'c' AS u, CAST(Income AS VARCHAR) || '/' || URL AS j, \
         CAST(Income AS TEXT) AS i, URL::VARCHAR || '' AS same, COUNT(*) FROM hits \
         GROUP BY u, j, i, same",
    )
    .unwrap();
    let exprs: Vec<_> = planned.computed.iter().map(|c| c.expr.clone()).collect();
    let map = TextMap::Affix {
        before: "a".into(),
        after: "bc".into(),
    };
    let concat = |parts: &[u32]| ColumnExpr::Concat {
        parts: parts.to_vec(),
    };
    assert_eq!(
        exprs,
        [
            ColumnExpr::MapText { text: 2, map },
            ColumnExpr::Constant(Value::Text("/".into())),
            concat(&[1, 5, 2]),
            concat(&[1]),
        ]
    );
    assert_eq!(planned.aggregate().unwrap().group_by, vec![4, 6, 7, 2]);
    for sql in [
        "SELECT CAST(Income / 2 AS VARCHAR), COUNT(*) FROM hits GROUP BY 1",
        "SELECT SUM(Income) || 'x' FROM hits",
    ] {
        assert!(matches!(plan(sql), Err(PlanError::Unsupported(_))), "{sql}");
    }
}

/// A text function of text, a column's or an expression's, is a text column the scan
/// computes, mapping each value; a REGEXP_REPLACE pattern or rewrite the scan cannot run as
/// RE2 does is refused, as are a SUBSTRING counted from the end or back from its start.
#[test]
fn a_text_function_becomes_a_text_column() {
    let texts = plan(
        "SELECT REGEXP_REPLACE(URL, '^https?://([^/]+)/.*$', '\\1') AS k, \
         AVG(length(URL)) FROM hits GROUP BY k",
    )
    .unwrap();
    let host = ColumnExpr::MapText {
        text: 2,
        map: TextMap::RegexpReplace {
            pattern: "^https?://([^/]+)/.*$".into(),
            replacement: "\\1".into(),
            matches: Matches::First,
        },
    };
    assert_eq!(texts.computed[0], Computed { id: 4, expr: host });
    assert_eq!(texts.aggregate().unwrap().group_by, vec![4]);
    let chained = plan(
        "SELECT LOWER(TRIM(URL, ' ')) AS k, SUBSTRING(UPPER(URL), 2, 3), SUBSTR(URL, 2), \
         REPLACE(URL, 'a', 'bc'), MD5(URL) FROM hits GROUP BY 1, 2, 3, 4, 5",
    )
    .unwrap();
    let map = |text, map| ColumnExpr::MapText { text, map };
    let exprs: Vec<_> = chained.computed.into_iter().map(|c| c.expr).collect();
    let (from, to) = ("a".to_string(), "bc".to_string());
    assert_eq!(
        exprs,
        [
            map(
                2,
                TextMap::Trim {
                    ends: Ends::Both,
                    of: " ".into()
                }
            ),
            map(4, TextMap::Lower),
            map(2, TextMap::Upper),
            map(
                6,
                TextMap::Substring {
                    start: 2,
                    length: Some(3)
                }
            ),
            map(
                2,
                TextMap::Substring {
                    start: 2,
                    length: None
                }
            ),
            map(2, TextMap::Replace { from, to }),
            map(2, TextMap::Md5),
        ]
    );
    for sql in [
        "SELECT REGEXP_REPLACE(Income, 'a', 'b') AS k FROM hits GROUP BY k",
        "SELECT LOWER(Income) AS k FROM hits GROUP BY k",
        "SELECT MD5(Income) AS k FROM hits GROUP BY k",
        "SELECT MD5(URL, URL) AS k FROM hits GROUP BY k",
        "SELECT SUBSTRING(URL, 0, 2) AS k FROM hits GROUP BY k",
        "SELECT SUBSTRING(URL, -2, 2) AS k FROM hits GROUP BY k",
        "SELECT SUBSTRING(URL, 1, 0 - 1) AS k FROM hits GROUP BY k",
        "SELECT SUBSTRING(URL, Income, 1) AS k FROM hits GROUP BY k",
        "SELECT REPLACE(URL, URL, 'b') AS k FROM hits GROUP BY k",
        "SELECT REGEXP_REPLACE(URL, URL, 'b') AS k FROM hits GROUP BY k",
        "SELECT REGEXP_REPLACE(URL, '(', 'b') AS k FROM hits GROUP BY k",
        "SELECT REGEXP_REPLACE(URL, 'a', '\\1') AS k FROM hits GROUP BY k",
        "SELECT REGEXP_REPLACE(URL, '\\B', 'b') AS k FROM hits GROUP BY k",
    ] {
        assert!(plan(sql).is_err(), "{sql}");
    }
}

#[test]
fn date_literals_become_days_for_numeric_columns() {
    let plan =
        plan("SELECT COUNT(*) FROM hits WHERE CounterID >= '2013-07-01' AND URL = '2013-07-01'")
            .unwrap();
    assert_eq!(
        plan.filter,
        vec![
            compare(0, CmpOp::GtEq, Literal::Int(15_887)),
            compare(2, CmpOp::Eq, Literal::Text("2013-07-01".into())),
        ]
    );
}

#[test]
fn other_text_against_a_number_is_refused() {
    for sql in [
        "SELECT COUNT(*) FROM hits WHERE CounterID >= '2013-07-01 00:00:00'",
        "SELECT COUNT(*) FROM hits WHERE CounterID <> 'x'",
        "SELECT COUNT(*) FROM hits WHERE CounterID IN (1, 'x')",
        "SELECT COUNT(*) FROM hits WHERE CounterID <> 'inf'",
        "SELECT COUNT(*) FROM hits WHERE CounterID NOT IN (1, 'NaN')",
        "SELECT COUNT(CASE WHEN CounterID + 1 < 'inf' THEN 1 END) FROM hits",
        "SELECT COUNT(*) FROM hits WHERE length(URL) = 'nan'",
    ] {
        assert_eq!(plan(sql).err(), Some(PlanError::TextForNumber), "{sql}");
    }
    // Only a float is one of these.
    let floats = plan("SELECT COUNT(*) FROM hits WHERE CAST(CounterID AS DOUBLE) < 'inf'");
    let infinity = Literal::Text("inf".into());
    assert_eq!(floats.unwrap().filter, [compare(4, CmpOp::Lt, infinity)]);
}

/// A number written with a point is a DECIMAL, so whole numbers are compared with it as integers,
/// which a row group's bounds may answer: a double holds not all past 2^53. One written with an
/// exponent is a DOUBLE.
#[test]
fn whole_numbers_are_compared_with_a_decimal_by_its_digits() {
    let filter = |filter: &str| {
        let plan = plan(&format!("SELECT COUNT(*) FROM hits WHERE {filter}")).expect(filter);
        assert_eq!(plan.computed, [], "{filter}");
        plan.filter
    };
    let int = Literal::Int;
    for (written, op, value) in [
        (
            "CounterID = 9007199254740993.0",
            CmpOp::Eq,
            9007199254740993,
        ),
        (
            "9007199254740993.0 <= CounterID",
            CmpOp::GtEq,
            9007199254740993,
        ),
        (
            "CounterID < 9007199254740992.5",
            CmpOp::LtEq,
            9007199254740992,
        ),
        (
            "CounterID >= 9007199254740992.5",
            CmpOp::Gt,
            9007199254740992,
        ),
        ("CounterID > -1.5", CmpOp::Gt, -2),
        ("CounterID <= 9223372036854775807.0", CmpOp::LtEq, i64::MAX),
        // Of every number, and of none.
        ("CounterID <> 1.5", CmpOp::LtEq, i64::MAX),
        ("CounterID < 9223372036854775807.5", CmpOp::LtEq, i64::MAX),
        ("CounterID = 99999999999999999999.0", CmpOp::Gt, i64::MAX),
        (
            "CounterID = 9007199254740992.0 + 1",
            CmpOp::Eq,
            9007199254740993,
        ),
    ] {
        assert_eq!(filter(written), [compare(0, op, int(value))], "{written}");
    }
    let listed = Predicate::In {
        column: 0,
        values: vec![int(9007199254740993), int(2)],
        negated: true,
    };
    let list = "CounterID NOT IN (9007199254740993.0, 1.5, 2)";
    assert_eq!(filter(list), [listed]);
    let double = Literal::float(1.5e10);
    assert_eq!(
        filter("CounterID > 1.5e10"),
        [compare(0, CmpOp::Gt, double)]
    );
}

/// Of a group too, whose sum may be past 64 bits: a fraction is equal to no whole number.
#[test]
fn a_groups_whole_numbers_are_compared_with_a_decimal_by_its_digits() {
    let computed = |having: &str| {
        let sql = format!("SELECT CounterID, SUM(Income) FROM hits GROUP BY 1 HAVING {having}");
        let Body::Aggregate(aggregate) = plan(&sql).expect(having).body else {
            panic!("{having}")
        };
        aggregate.computed
    };
    let sum = Operand::Aggregate(0);
    let value = |op, right| {
        let left = sum;
        vec![GroupValue::Apply(Apply { op, left, right })]
    };
    let compared = |op, right| value(ValueOp::Compare(op), right);
    let digits = Operand::Int(9007199254740993);
    for (having, want) in [
        (
            "SUM(Income) = 9007199254740993.0",
            compared(CmpOp::Eq, digits),
        ),
        (
            "9007199254740993.5 > SUM(Income)",
            compared(CmpOp::LtEq, digits),
        ),
        (
            "SUM(Income) >= 9007199254740993.5",
            compared(CmpOp::Gt, digits),
        ),
        ("SUM(Income) = 1.5", compared(CmpOp::NotEq, sum)),
        ("SUM(Income) <> 1.5", compared(CmpOp::Eq, sum)),
    ] {
        // Of a comparison alone HAVING may be a bound, which computes nothing.
        let computed = computed(&format!("{having} OR COUNT(*) < 0"));
        assert_eq!(computed[..1], want, "{having}");
    }
    let null_if = "NULLIF(SUM(Income), 9007199254740993.0) = 1";
    assert_eq!(computed(null_if)[..1], value(ValueOp::NullIf, digits));
}

/// A comparison of two constants is settled as it is planned: one that holds leaves nothing
/// to test, alone, in an AND or as an OR's term, and one that does not keeps no row.
#[test]
fn a_comparison_of_constants_is_settled_as_planned() {
    let filter = |predicate: &str| {
        let sql = format!("SELECT COUNT(*) FROM hits WHERE {predicate}");
        plan(&sql).unwrap().filter
    };
    for (predicate, same) in [
        ("1 = 1 AND CounterID = 5", "CounterID = 5"),
        (
            "CounterID = 5 AND ('a' < 'b' OR Income = 2)",
            "CounterID = 5",
        ),
        ("NOT 1 = 2 AND CounterID = 5", "CounterID = 5"),
        ("URL LIKE 'a' || '%'", "URL LIKE 'a%'"),
        ("URL LIKE CONCAT('a', '%')", "URL LIKE 'a%'"),
        (
            "URL LIKE 'a!bc%' ESCAPE '!'",
            "regexp_full_match(URL, 'abc.*', 's')",
        ),
    ] {
        assert_eq!(filter(predicate), filter(same), "{predicate}");
    }
    assert_eq!(filter("1 = 1 OR CounterID = 5"), []);
    for none in ["1 = 2", "URL LIKE NULL", "URL NOT LIKE 'a' || NULL"] {
        let filter = filter(none);
        let nulls = |predicate: &Predicate| match predicate {
            Predicate::IsNull { column, negated } => (*column, *negated),
            other => panic!("{none}: {other:?}"),
        };
        let [null, present] = [nulls(&filter[0]), nulls(&filter[1])];
        assert_eq!((null.0, null.1, present.1), (present.0, false, true));
    }
    for pattern in [
        "URL LIKE Title",
        "URL LIKE 'a!' ESCAPE '!'",
        "URL LIKE 'a' ESCAPE 'bc'",
    ] {
        let sql = format!("SELECT COUNT(*) FROM hits WHERE {pattern}");
        assert!(plan(&sql).is_err(), "{pattern}");
    }
}

/// A text is ordered with a literal as with another column, and the filters find one equal to
/// a literal.
#[test]
fn a_text_is_ordered_with_a_literal_as_a_column() {
    let planned =
        |predicate: &str| plan(&format!("SELECT COUNT(*) FROM hits WHERE {predicate}")).unwrap();
    for (predicate, op) in [
        ("URL > 'a'", CmpOp::Gt),
        ("'a' > URL", CmpOp::Lt),
        ("URL >= 'a'", CmpOp::GtEq),
        ("URL <= 'a'", CmpOp::LtEq),
    ] {
        let plan = planned(predicate);
        let truth = plan.computed.iter().find_map(|column| match column.expr {
            ColumnExpr::Compare { op, .. } => Some((column.id, op)),
            _ => None,
        });
        let (column, found) = truth.unwrap();
        assert_eq!(found, op, "{predicate}");
        let (op, value) = (CmpOp::Eq, Literal::Int(1));
        assert_eq!(plan.filter, [Predicate::Compare { column, op, value }]);
    }
    for predicate in ["URL = 'a'", "URL <> 'a'"] {
        assert!(planned(predicate).computed.is_empty(), "{predicate}");
    }
}

/// Text functions the scan does not compute are refused as planned, wherever a query names
/// one.
#[test]
fn other_text_functions_are_refused() {
    for call in [
        "left(URL, -2)",
        "right(URL, 100000)",
        "strpos(URL, Title)",
        "reverse(URL)",
        "lpad(URL, 8, '*')",
        "rpad(URL, 8, '*')",
        "length_grapheme(URL)",
        "octet_length(URL)",
        "ltrim(URL, Title)",
        "split_part(URL, Title, 1)",
        "regexp_extract(URL, Title)",
        "regexp_extract_all(URL, '.')",
        "concat_ws(Title, URL, 'a')",
    ] {
        for sql in [
            format!("SELECT {call} AS k, COUNT(*) FROM hits GROUP BY k"),
            format!("SELECT MAX({call}) FROM hits"),
            format!("SELECT COUNT(*) FROM hits WHERE {call} = 'a'"),
        ] {
            assert!(
                matches!(plan(&sql), Err(PlanError::Unsupported(_))),
                "{sql}"
            );
        }
    }
}

/// RE2 has no `(?x)`, by which spaces and comments are no part of a pattern: refused, not read as
/// one that has them.
#[test]
fn a_pattern_with_comments_is_refused() {
    for pattern in [
        "(?x)(a) # the first (group)\n b",
        "(?x) (a) b",
        "(?ix:a (b))",
    ] {
        for group in [0, 1] {
            let sql = format!("SELECT MAX(regexp_extract(URL, '{pattern}', {group})) FROM hits");
            let refused = plan(&sql).unwrap_err();
            assert!(matches!(refused, PlanError::UnsupportedFor(..)), "{sql}");
        }
    }
}

/// A number against a text column is refused as text against a number is: DuckDB casts
/// the text to a number (`'05' = 5`), or refuses a range, and WCOL compares no text with
/// a number. Wherever a comparison is planned: a filter's, its IN lists', or a CASE's.
#[test]
fn a_number_against_text_is_refused() {
    for sql in [
        "SELECT COUNT(*) FROM hits WHERE URL = 5",
        "SELECT COUNT(*) FROM hits WHERE URL <> 5",
        "SELECT COUNT(*) FROM hits WHERE URL > 5",
        "SELECT COUNT(*) FROM hits WHERE URL <= -5",
        "SELECT COUNT(*) FROM hits WHERE URL = 5.5",
        "SELECT COUNT(*) FROM hits WHERE 5 = URL",
        "SELECT COUNT(*) FROM hits WHERE CounterID = 1 AND URL >= 1e3",
        "SELECT COUNT(*) FROM hits WHERE URL IN (5, 7)",
        "SELECT COUNT(*) FROM hits WHERE URL IN ('5', 5)",
        "SELECT COUNT(*) FROM hits WHERE URL NOT IN (5)",
        "SELECT CASE WHEN URL = 5 THEN URL END AS s, COUNT(*) FROM hits GROUP BY s",
        "SELECT CASE WHEN URL IN (5) THEN URL ELSE '' END AS s, COUNT(*) FROM hits \
         GROUP BY s",
    ] {
        assert_eq!(plan(sql).err(), Some(PlanError::NumberForText), "{sql}");
    }
    assert_eq!(
        plan("SELECT COUNT(*) FROM hits WHERE URL IN ('5', '7')")
            .unwrap()
            .filter,
        vec![Predicate::In {
            column: 2,
            values: vec![Literal::Text("5".into()), Literal::Text("7".into())],
            negated: false,
        }]
    );
}

#[test]
fn literal_on_the_left_mirrors_the_comparison() {
    let plan = plan("SELECT COUNT(*) FROM hits WHERE 5 < CounterID").unwrap();
    assert_eq!(plan.filter, vec![compare(0, CmpOp::Gt, Literal::Int(5))]);
}

/// A pattern's functions and operators plan as DuckDB reads them: as LIKE where the
/// pattern is plain text, else as a regex of the text, or of all of it, with the options'
/// flags. A pattern that does not parse, or an option DuckDB does not know, is the request's
/// mistake; one the engine has no class for, or a GLOB LIKE cannot run, is refused.
#[test]
fn patterns_plan_as_like_where_they_can_else_as_a_regex() {
    let filter = |sql: &str| plan(&format!("SELECT COUNT(*) FROM hits WHERE {sql}"));
    let like = |pattern: &str, negated| Predicate::Like {
        column: 2,
        pattern: pattern.into(),
        negated,
    };
    let regex = |pattern: &str, negated| Predicate::Regex {
        column: 2,
        pattern: pattern.into(),
        negated,
    };
    for (sql, want) in [
        ("regexp_matches(URL, 'google')", like("%google%", false)),
        (
            "NOT regexp_matches(URL, '^http://')",
            like("http://%", true),
        ),
        ("URL ~ 'abc'", like("%abc%", false)),
        ("URL SIMILAR TO 'abc'", like("abc", false)),
        ("URL !~ '^abc$'", like("abc", true)),
        ("URL GLOB '*google*'", like("%google%", false)),
        ("regexp_matches(URL, 'a.c', 'l')", regex(r"a\.c", false)),
        ("regexp_matches(URL, 'a.c', ' i ')", regex("(?i)a.c", false)),
        ("regexp_matches(URL, 'a', 'ic')", like("%a%", false)),
        (
            "regexp_full_match(URL, 'a.c', 'ism')",
            regex("(?i)^(?:a.c)$", false),
        ),
        ("URL SIMILAR TO 'a|b'", regex("^(?:a|b)$", false)),
        ("URL NOT SIMILAR TO 'a|b'", regex("^(?:a|b)$", true)),
        (
            "URL ILIKE '%goo_le.%'",
            regex(r"(?is)^(?:.*goo.le\..*)$", false),
        ),
        ("URL NOT ILIKE 'a%'", regex("(?is)^(?:a.*)$", true)),
        ("NOT URL !~ 'a.'", regex("a.", false)),
        (r"URL ~ '\d+'", regex(r"\d+", false)),
    ] {
        assert_eq!(filter(sql).map(|plan| plan.filter), Ok(vec![want]), "{sql}");
    }
    for sql in [
        "regexp_matches(URL, 'google(')",
        "URL ~ 'a)|(b'",
        "regexp_matches(URL, 'a', 'g')",
        "regexp_full_match(URL, 'a', 'x')",
    ] {
        assert!(matches!(filter(sql), Err(PlanError::Invalid(_))), "{sql}");
    }
    // A pattern the scan cannot run as RE2 does is refused with why.
    for sql in [
        r"regexp_matches(URL, '\B1')",
        r"regexp_matches(URL, '\pL')",
        r#"URL ~ '{"id"'"#,
        "URL SIMILAR TO 'a{b}'",
        "regexp_matches(URL, 'a{01}')",
        "regexp_replace(URL, 'a{01}', '') = 'b'",
        "regexp_extract(URL, 'a{01}') = 'b'",
    ] {
        assert!(
            matches!(filter(sql), Err(PlanError::UnsupportedFor(..))),
            "{sql}"
        );
    }
    for sql in [
        "URL GLOB 'a?b'",
        "regexp_matches(URL, 'a', URL)",
        "'a'",
        "NOT 'a'",
    ] {
        assert!(
            matches!(filter(sql), Err(PlanError::Unsupported(_))),
            "{sql}"
        );
    }
    for sql in [
        "regexp_matches(CounterID, '1')",
        "Income ~ '1'",
        "Income ILIKE '1'",
    ] {
        assert_eq!(filter(sql).err(), Some(PlanError::TextForNumber), "{sql}");
    }
}

#[test]
fn unrecognised_predicates_are_rejected_not_dropped() {
    let sql = "SELECT COUNT(*) FROM hits WHERE CounterID IN (1, URL)";
    assert!(matches!(plan(sql), Err(PlanError::Unsupported(_))), "{sql}");
}

/// A predicate of an expression tests the column the scan computes, after its filter of
/// the table's columns: two columns compared are the column of the comparison's truth.
#[test]
fn a_where_predicate_tests_a_computed_column() {
    let filter = |sql| plan(sql).unwrap().filter;
    assert_eq!(
        filter("SELECT COUNT(*) FROM hits WHERE length(URL) > 5 AND CounterID = 1"),
        vec![
            compare(4, CmpOp::Gt, Literal::Int(5)),
            compare(0, CmpOp::Eq, Literal::Int(1))
        ]
    );
    let planned = plan("SELECT URL FROM hits WHERE Income + 1 IS NULL").unwrap();
    let null = Predicate::IsNull {
        column: 5,
        negated: false,
    };
    assert_eq!((planned.filter, planned.columns), (vec![null], vec![1, 2]));
    assert_eq!(
        filter("SELECT COUNT(*) FROM hits WHERE CounterID = Income"),
        vec![compare(4, CmpOp::Eq, Literal::Int(1))]
    );
}

#[test]
fn a_row_order_by_names_the_select_alias_first() {
    // `Income AS URL`: ORDER BY URL sorts on Income, the output column named URL.
    let plan_of = |sql| plan(sql).unwrap();
    let aliased = plan_of("SELECT Income AS URL, URL AS u FROM hits ORDER BY URL, u LIMIT 3");
    assert_eq!(sort_columns(&aliased), vec![(1, false), (2, false)]);
    let ordinal = plan_of("SELECT URL, Income FROM hits ORDER BY 2 DESC");
    assert_eq!(sort_columns(&ordinal), vec![(1, true)]);
    assert_eq!(ordinal.project(), Some(&[2, 1][..]));
}

/// A name is one thing: in an aggregate, or an expression to order by, the column before an alias,
/// as a HAVING's is where the query groups by it; of a nested query that selects `*` first, the
/// table's column before the item; and a nested query's constant is no ordinal.
#[test]
fn a_name_an_alias_and_a_column_share_is_one_of_them() {
    let same = |sql: &str, unshared: &str| {
        assert_eq!(plan(sql).unwrap(), plan(unshared).unwrap(), "{sql}");
    };
    same(
        "SELECT URL, SUM(Income) AS n, MIN(Income) AS Income FROM hits GROUP BY URL HAVING \
         AVG(Income) > 1 ORDER BY SUM(Income) + n",
        "SELECT URL, SUM(Income), MIN(Income) FROM hits GROUP BY URL HAVING AVG(Income) > 1 \
         ORDER BY SUM(Income) + SUM(Income)",
    );
    for key in ["Income", "hits.Income", "1"] {
        same(
            &format!(
                "SELECT Income AS n, SUM(CounterID) AS Income FROM hits GROUP BY {key} \
                 HAVING Income > 1"
            ),
            "SELECT Income, SUM(CounterID) FROM hits GROUP BY Income HAVING hits.Income > 1",
        );
    }
    same(
        "SELECT 1 - Income AS Income, 2 - Income AS n FROM hits ORDER BY Income + 3, n + 4",
        "SELECT 1 - Income, 2 - Income FROM hits ORDER BY hits.Income + 3, (2 - Income) + 4",
    );
    same(
        "SELECT URL, n FROM (SELECT Income + 1 AS CounterID, *, length(URL) AS URL, Income + 2 \
         AS n FROM hits) t WHERE CounterID = 5",
        "SELECT URL, Income + 2 FROM hits WHERE Income + 1 = 5",
    );
    same(
        "SELECT URL FROM (SELECT URL, Income, 2 AS n FROM hits) t ORDER BY n + Income",
        "SELECT URL FROM hits ORDER BY 2 + Income",
    );
    let constant = "SELECT URL, COUNT(*) FROM (SELECT URL, 9 AS n FROM hits) t GROUP BY URL, n";
    let grouped = plan(constant).unwrap();
    assert_eq!(
        grouped.computed[0].expr,
        ColumnExpr::Constant(Value::Int(9))
    );
    assert_eq!(grouped.aggregate().unwrap().group_by, vec![2, 4]);
}

#[test]
fn an_ungrouped_aggregate_ignores_its_order_by() {
    let plan = plan("SELECT SUM(Income) FROM hits ORDER BY 1 LIMIT 5").unwrap();
    assert!(plan.sort.is_empty());
    assert_eq!(
        plan.limit,
        Some(Limit {
            skip: 0,
            fetch: Some(5)
        })
    );
}

#[test]
fn a_grouped_order_by_names_aggregates_and_keys() {
    let plan =
        plan("SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC, URL LIMIT 10")
            .unwrap();
    let targets: Vec<SortTarget> = plan.sort.iter().map(|key| key.target).collect();
    assert_eq!(
        targets,
        vec![SortTarget::Aggregate(0), SortTarget::Column(2)]
    );
    assert_eq!(plan.columns, vec![2]);
}

#[test]
fn a_limit_breaks_ties_by_every_result_column_in_select_order() {
    let tied = |sql| {
        let query = parse_query(sql).unwrap();
        let (logical, output) = plan_query(&query, &columns()).unwrap();
        break_ties_at_limit(logical, &output).unwrap().sort
    };
    let key = |target, descending| SortKey {
        target,
        order: KeyOrder {
            descending,
            nulls_first: false,
        },
    };
    // A result column that is already a key adds nothing.
    assert_eq!(
        tied("SELECT URL, Income FROM hits ORDER BY Income DESC LIMIT 3"),
        vec![
            key(SortTarget::Column(1), true),
            key(SortTarget::Column(2), false)
        ]
    );
    // `SELECT *` is every column, in table order.
    assert_eq!(
        tied("SELECT * FROM hits ORDER BY URL LIMIT 3"),
        vec![
            key(SortTarget::Column(2), false),
            key(SortTarget::Column(0), false),
            key(SortTarget::Column(1), false)
        ]
    );
    // A grouped query's keys and aggregates, as the select list prints them.
    assert_eq!(
        tied(
            "SELECT SUM(Income) AS s, URL, COUNT(*) AS c FROM hits GROUP BY URL \
              ORDER BY c DESC LIMIT 10"
        ),
        vec![
            key(SortTarget::Aggregate(1), true),
            key(SortTarget::Aggregate(0), false),
            key(SortTarget::Column(2), false)
        ]
    );
    // Without a LIMIT nothing is cut, and without an ORDER BY there is nothing to tie.
    for sql in [
        "SELECT URL, Income FROM hits ORDER BY Income",
        "SELECT URL, Income FROM hits ORDER BY Income OFFSET 3",
    ] {
        assert_eq!(tied(sql), vec![key(SortTarget::Column(1), false)], "{sql}");
    }
    assert!(tied("SELECT URL FROM hits LIMIT 3").is_empty());
}

#[test]
fn limits_past_u32_are_rejected_not_clamped() {
    for sql in [
        "SELECT URL FROM hits LIMIT 4294967296",
        "SELECT URL FROM hits LIMIT 1 OFFSET 4294967296",
    ] {
        assert!(matches!(plan(sql), Err(PlanError::Unsupported(_))), "{sql}");
    }
    let limit = plan("SELECT URL FROM hits LIMIT 4294967295").unwrap().limit;
    assert_eq!(
        limit.and_then(|limit| limit.fetch),
        Some(u64::from(u32::MAX))
    );
}

#[test]
fn count_distinct_star_is_rejected() {
    assert!(parse_query("SELECT COUNT(DISTINCT *) FROM hits").is_err());
}

#[test]
fn count_distinct_is_not_planned_as_count() {
    let plan = plan("SELECT COUNT(DISTINCT Income), COUNT(Income) FROM hits").unwrap();
    assert_eq!(
        plan.aggregate().unwrap().aggregates,
        [AggKind::CountDistinct, AggKind::Count].map(|kind| AggExpr::of(kind, 1))
    );
}

#[test]
fn star_select_expands_to_every_column_in_catalog_order() {
    let plan = plan("SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY URL LIMIT 10").unwrap();
    assert_eq!(plan.columns, vec![0, 1, 2]);
    assert_eq!(plan.project(), None);
    assert_eq!(sort_columns(&plan), vec![(2, false)]);
    assert_eq!(
        plan.limit,
        Some(Limit {
            skip: 0,
            fetch: Some(10)
        })
    );
}

#[test]
fn plans_a_sum_from_names_and_types() {
    let plan = plan("SELECT SUM(Income) FROM hits WHERE CounterID = 62").unwrap();
    assert_eq!(plan.filter, vec![compare(0, CmpOp::Eq, Literal::Int(62))]);
    assert_eq!(plan.columns, vec![0, 1]);
    assert_eq!(
        plan.body,
        Body::Aggregate(Aggregate {
            group_by: Vec::new(),
            aggregates: vec![AggExpr::of(AggKind::Sum, 1)],
            computed: Vec::new(),
            having: Having::Every,
        })
    );
}

fn agg(kind: AggKind, column: u32, offset: i8) -> AggExpr {
    AggExpr::Of {
        kind,
        column,
        offset,
    }
}

/// Every SUM of one integer column plus a nonzero integer an offset holds, however
/// written, is its SUM plus a multiple of its COUNT: the scan sums the column once, and
/// computes no column.
#[test]
fn integer_sums_plus_a_constant_share_one_sum_and_count() {
    let sql = "SELECT SUM(Income + 1), SUM(Income), SUM(Income - 2), SUM(3 + Income), \
               SUM(Income + 127), SUM(Income + 1) AS again, SUM(Income + 0), \
               SUM(Income - 128) FROM hits";
    let query = parse_query(sql).unwrap();
    let (plan, output) = plan_query(&query, &columns()).unwrap();
    let aggregate = plan.aggregate().unwrap();
    let (sum, count) = (agg(AggKind::Sum, 1, 0), agg(AggKind::Count, 1, 0));
    assert_eq!(aggregate.aggregates, vec![sum, count]);
    let computed = [1, -2, 3, 127, -128].map(|factor| {
        GroupValue::AddMultiple(AddMultiple {
            base: 0,
            times: 1,
            factor,
        })
    });
    assert_eq!(aggregate.computed, computed);
    let sources: Vec<OutputSource> = output.iter().map(|item| item.source).collect();
    let at = OutputSource::Aggregate;
    let want = [at(2), at(0), at(3), at(4), at(5), at(2), at(0), at(6)];
    assert_eq!(sources, want);
    assert_eq!(output[0].name, "sum((Income + 1))");
    assert!(plan.computed.is_empty());
    assert_eq!(plan.columns, vec![1]);
}

/// Past an offset, or of an expression, a sum plus a constant stays the sum of a computed
/// column, which the scan checks at its input's width as today: a sum and a count cannot
/// fail where `x + k` passes it.
#[test]
fn a_sum_plus_a_constant_past_an_offset_stays_a_computed_column() {
    let sql = "SELECT SUM(Income + 128), SUM(Income - 129), SUM(length(URL) + 1) FROM hits";
    let plan = plan(sql).unwrap();
    let aggregate = plan.aggregate().unwrap();
    assert!(aggregate.computed.is_empty());
    let sums: Vec<AggExpr> = [5, 7, 10].map(|c| agg(AggKind::Sum, c, 0)).to_vec();
    assert_eq!(aggregate.aggregates, sums);
    let adds: Vec<ColumnExpr> = plan.computed.iter().map(|c| c.expr.clone()).collect();
    let int = |value| ColumnExpr::Constant(Value::Int(value));
    let arith = |op, left, right| ColumnExpr::Arith {
        op,
        left,
        right,
        of: Type::Int,
    };
    let length = ColumnExpr::CharLength { text: 2 };
    assert_eq!(
        adds,
        [
            int(128),
            arith(ArithOp::Add, 1, 4),
            int(129),
            arith(ArithOp::Sub, 1, 6),
            length,
            int(1),
            arith(ArithOp::Add, 8, 9),
        ]
    );
}

/// A float's sum plus a constant is not its sum plus a multiple of its count, which rounds
/// otherwise, nor are other aggregates: their offsets are kept.
#[test]
fn other_aggregates_keep_their_offsets() {
    let table = [
        Column {
            name: "Price",
            kind: ColumnKind::Number,
            numbers: None,
            print: Print::Plain,
            side: None,
            read: true,
        },
        columns()[1],
    ];
    let sql = "SELECT SUM(Price + 1), MIN(Income + 1), AVG(Income - 2), MAX(Price - 3) FROM t";
    let (plan, _) = plan_query(&parse_query(sql).unwrap(), &table).unwrap();
    let aggregate = plan.aggregate().unwrap();
    assert_eq!(
        aggregate.aggregates,
        vec![
            agg(AggKind::Sum, 0, 1),
            agg(AggKind::Min, 1, 1),
            agg(AggKind::Avg, 1, -2),
            agg(AggKind::Max, 0, -3),
        ]
    );
    assert!(aggregate.computed.is_empty());
}

/// A grouped ORDER BY names a computed sum by alias, ordinal or expression.
#[test]
fn a_grouped_order_by_names_a_computed_sum() {
    for order in ["s", "2", "SUM(Income + 5)", "SUM(5 + Income)"] {
        let sql = format!(
            "SELECT CounterID, SUM(Income + 5) AS s FROM hits GROUP BY CounterID \
             ORDER BY {order} DESC LIMIT 3"
        );
        let plan = plan(&sql).unwrap();
        let targets: Vec<SortTarget> = plan.sort.iter().map(|key| key.target).collect();
        assert_eq!(targets, [SortTarget::Aggregate(2)], "{order}");
    }
    let unselected = "SELECT CounterID FROM hits GROUP BY CounterID ORDER BY SUM(Income + 5)";
    let targets: Vec<SortTarget> = (plan(unselected).unwrap().sort.iter())
        .map(|key| key.target)
        .collect();
    assert_eq!(targets, [SortTarget::Aggregate(2)]);
}

/// SELECT, HAVING and ORDER BY read values computed for each group from its keys and
/// aggregates, numbered after the aggregates: HAVING and ORDER BY by alias too, and ORDER
/// BY of aggregates the SELECT list lacks.
#[test]
fn expressions_over_aggregates_are_values_of_each_group() {
    let query = parse_query(
        "SELECT CounterID, SUM(Income) / COUNT(*) AS m, round(AVG(Income), 2) FROM hits \
         GROUP BY CounterID HAVING m > 7 OR CounterID + 1 = 3 \
         ORDER BY MAX(Income) - MIN(Income) DESC, m LIMIT 3",
    )
    .unwrap();
    let (logical, output) = plan_query(&query, &columns()).unwrap();
    let agg = logical.aggregate().unwrap();
    let income = |kind| AggExpr::of(kind, 1);
    let aggregates = [
        income(AggKind::Sum),
        AggExpr::CountStar,
        income(AggKind::Avg),
        income(AggKind::Max),
        income(AggKind::Min),
    ];
    assert_eq!(agg.aggregates, aggregates);
    let apply = |op, left, right| GroupValue::Apply(Apply { op, left, right });
    let (a, c) = (Operand::Aggregate, Operand::Computed);
    let computed = [
        apply(ValueOp::Div, a(0), a(1)),
        apply(ValueOp::Round, a(2), Operand::Int(2)),
        apply(ValueOp::Compare(CmpOp::Gt), c(0), Operand::Int(7)),
        apply(ValueOp::Add, Operand::Key(0), Operand::Int(1)),
        apply(ValueOp::Compare(CmpOp::Eq), c(3), Operand::Int(3)),
        apply(ValueOp::Or, c(2), c(4)),
        apply(ValueOp::Sub, a(3), a(4)),
    ];
    assert_eq!(agg.computed, computed);
    assert_eq!(agg.having, Having::Truth(5));
    let targets: Vec<_> = logical
        .sort
        .iter()
        .map(|k| (k.target, k.order.descending))
        .collect();
    let values = |at: u32| SortTarget::Aggregate(5 + at);
    assert_eq!(targets, [(values(6), true), (values(0), false)]);
    let sources: Vec<_> = output.iter().map(|item| item.source).collect();
    let values = |at: u32| OutputSource::Aggregate(5 + at);
    assert_eq!(sources, [OutputSource::Key(0), values(0), values(1)]);
    let names: Vec<_> = output.iter().map(|item| item.name.as_str()).collect();
    assert_eq!(names, ["CounterID", "m", "round(avg(Income), 2)"]);
    // Without GROUP BY, the one group's values.
    let ungrouped = plan("SELECT COUNT(*) + 1, SUM(Income) * 2.5 FROM hits").unwrap();
    assert_eq!(ungrouped.aggregate().unwrap().computed.len(), 2);
}

/// What the finaliser cannot compute as DuckDB does is refused: text, a count rounded to
/// tens, a column neither grouped nor aggregated, and CASE over aggregates, which a job
/// computes as a row query over a step's groups ([`super::super::over_groups`]).
#[test]
fn an_expression_over_aggregates_it_cannot_compute_is_refused() {
    for sql in [
        "SELECT CounterID FROM hits GROUP BY CounterID HAVING MIN(URL) = MAX(URL)",
        "SELECT URL, COUNT(*) FROM hits GROUP BY URL HAVING URL > 1",
        "SELECT CounterID, COUNT(*) + 'a' FROM hits GROUP BY CounterID",
        "SELECT CounterID, round(COUNT(*), -1) FROM hits GROUP BY CounterID",
        "SELECT CounterID, COUNT(*) / Income FROM hits GROUP BY CounterID",
        "SELECT COUNT(*) + 1, URL FROM hits",
        "SELECT CounterID, CASE WHEN COUNT(*) > 1 THEN 1 ELSE 0 END FROM hits \
          GROUP BY CounterID",
        // The table's second column, which `*` does not say.
        "SELECT *, Income AS n FROM hits ORDER BY 2",
        // One group, though only its CASE aggregates: no rows to count in its place.
        "SELECT COUNT(*) FROM (SELECT CASE WHEN COUNT(*) > 1 THEN 1 END AS n FROM hits) t",
    ] {
        assert!(
            matches!(plan(sql), Err(PlanError::Unsupported(_))),
            "{sql}: {:?}",
            plan(sql)
        );
    }
}

/// The largest HAVING the parser reads plans on half of Wasm's stack, as the largest
/// WHERE does.
#[test]
fn the_largest_having_plans_on_half_the_wasm_stack() {
    let terms = vec!["SUM(Income) > 1"; 1000].join(" AND ");
    let sql = format!("SELECT CounterID FROM hits GROUP BY CounterID HAVING {terms}");
    let small = std::thread::Builder::new().stack_size(512 << 10);
    let planned = small.spawn(move || plan(&sql).map(|_| ()));
    assert_eq!(planned.unwrap().join().unwrap(), Ok(()));
}

/// Integer constants added, subtracted or multiplied are the literal DuckDB folds them to, so a
/// scan compares with it as with one written out, and skips row groups by it.
#[test]
fn integer_constant_arithmetic_plans_as_its_literal() {
    let counted = |condition: &str| plan(&format!("SELECT COUNT(*) FROM hits WHERE {condition}"));
    for (written, folded) in [
        (
            "Income IN (1999, 1999+1, 1999+2)",
            "Income IN (1999, 2000, 2001)",
        ),
        ("Income NOT IN (2*3-1, -(1+1))", "Income NOT IN (5, -2)"),
        ("Income = 2001+1", "Income = 2002"),
        ("2001+1 > Income", "Income < 2002"),
        ("Income BETWEEN 9 AND 9+3", "Income BETWEEN 9 AND 12"),
        ("Income = 3000000000+1", "Income = 3000000001"),
    ] {
        assert_eq!(counted(written), counted(folded), "{written}");
        assert!(counted(written).unwrap().computed.is_empty(), "{written}");
    }
    // A value that is no constant is compared as `=` and `<>` compare it.
    for (listed, compared) in [
        (
            "Income IN (1, CounterID, 2)",
            "Income IN (1, 2) OR Income = CounterID",
        ),
        (
            "Income NOT IN (1, CounterID+1)",
            "Income NOT IN (1) AND Income <> CounterID+1",
        ),
    ] {
        assert_eq!(counted(listed), counted(compared), "{listed}");
    }
    // Where DuckDB has another type than the literal of the value would have, or none for
    // overflow, the arithmetic stays, for the scan to compute in 64 bits or fail.
    for stays in ["2147483647+1", "3000000000-2999999999"] {
        let plan = counted(&format!("Income = {stays}")).unwrap();
        assert!(!plan.computed.is_empty(), "{stays}");
    }
}
