use super::*;
use wcol_data::catalog::ColumnKind;
use wcol_data::catalog::PhysicalType;
use wcol_data::error::ErrorClass;

fn held(physical: PhysicalType, logical: Logical) -> CatalogColumn {
    CatalogColumn {
        name: "held".into(),
        kind: ColumnKind::Number,
        physical,
        type_length: 0,
        logical,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    }
}

/// A row query's file types each column as its result prints: the catalog says how a scan
/// holds a computed column, an INT64 of no logical type, and its print what that integer is.
#[test]
fn a_row_export_types_a_column_as_it_prints() {
    let millis = Logical::Timestamp {
        unit: TimeUnit::Millis,
        utc: false,
    };
    let decimal = Logical::Decimal {
        precision: 4,
        scale: 2,
    };
    let cases = [
        // Computed: a DATE narrows to the INT32 Parquet stores one in.
        (
            (PhysicalType::Int64, Logical::None),
            Print::Date,
            (PhysicalType::Int32, Logical::Date),
        ),
        (
            (PhysicalType::Int64, Logical::None),
            print(millis),
            (PhysicalType::Int64, millis),
        ),
        (
            (PhysicalType::Int64, Logical::None),
            Print::Plain,
            (PhysicalType::Int64, Logical::None),
        ),
        // Scanned: as the file types it, a text's annotation and a DECIMAL's digits kept.
        (
            (PhysicalType::Int32, Logical::Date),
            Print::Date,
            (PhysicalType::Int32, Logical::Date),
        ),
        (
            (PhysicalType::Int64, millis),
            print(millis),
            (PhysicalType::Int64, millis),
        ),
        (
            (PhysicalType::ByteArray, Logical::String),
            Print::Plain,
            (PhysicalType::ByteArray, Logical::String),
        ),
        (
            (PhysicalType::Int32, decimal),
            print(decimal),
            (PhysicalType::Int32, decimal),
        ),
    ];
    for ((physical, logical), print, typed) in cases {
        let result = ResultColumn {
            name: "x".into(),
            column: 0,
            print,
        };
        let export = row_export(&[held(physical, logical)], &[], &[result]).unwrap();
        let [column] = export.as_slice() else {
            panic!("one column, not {export:?}");
        };
        assert_eq!((column.physical, column.logical), typed, "{print:?}");
        assert_eq!((column.name.as_str(), column.optional), ("x", true));
    }
}

/// A root that orders its window tasks' rows is told which columns are integer sums, which a
/// task sends as text where one outgrew `i64`: not a float's sum, a count, or a column's own
/// values, and not where it orders nothing.
#[test]
fn a_window_root_that_sorts_is_told_its_integer_sums() {
    use wcol_exec::program::types::{Frame, KeyOrder};
    let catalog = [
        held(PhysicalType::Int64, Logical::None),
        held(PhysicalType::Double, Logical::None),
    ];
    let window = |column: u32, function: WindowFunction| Window {
        column,
        function,
        partition: vec![0],
        order: Vec::new(),
        at_most: None,
    };
    let aggregate = |kind: AggKind, column: u32| WindowFunction::Aggregate {
        kind,
        column: Some(column),
        frame: Frame::PARTITION,
    };
    let windows = [
        window(7, aggregate(AggKind::Sum, 0)),
        window(8, aggregate(AggKind::Sum, 1)),
        window(9, aggregate(AggKind::Count, 0)),
        window(10, WindowFunction::RowNumber),
    ];
    let sort = [SortKey {
        target: SortTarget::Column(7),
        order: KeyOrder::ASCENDING,
    }];
    let root = |windows: &[Window], sort: &[SortKey]| {
        window_root_steps(windows, &catalog, sort, None, None, None)
    };
    let steps = root(&windows, &sort).unwrap();
    assert_eq!(
        steps,
        [
            CoordinatorStep::IntegerSums(vec![7]),
            CoordinatorStep::Sort(sort.to_vec())
        ]
    );
    assert_eq!(
        root(&windows[1..], &sort).unwrap(),
        [CoordinatorStep::Sort(sort.to_vec())]
    );
    assert!(root(&windows, &[]).unwrap().is_empty());
    // A sum of a column the catalog lacks is no float: the planner mistook its own columns.
    let error = root(&[window(7, aggregate(AggKind::Sum, 2))], &sort).unwrap_err();
    let said = "window column 2 is not in the catalog";
    assert_eq!((error.class(), error.as_str()), (ErrorClass::Bug, said));
}
