use super::*;
use wcol_data::catalog::ColumnKind;
use wcol_data::catalog::PhysicalType;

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
