use super::*;
use wcol_data::catalog::TimeUnit;
use wcol_parquet::footer;
use wcol_parquet::footer_plan::{int_range, Chunk};
use wcol_parquet::Physical;

fn leaf(physical: Physical, logical: Logical) -> Leaf {
    Leaf {
        logical,
        ..Leaf::flat("c", physical, true)
    }
}

#[test]
fn each_annotation_is_read_or_refused_on_its_physical_type() {
    use Logical as L;
    use Physical as P;
    use TimeUnit::{Micros, Millis, Nanos};
    let integer = |bits, signed| L::Integer { bits, signed };
    let decimal = |precision, scale| L::Decimal { precision, scale };
    let time = |unit| L::Time { unit, utc: false };
    let timestamp = |unit| L::Timestamp { unit, utc: true };
    let read = [
        (P::Int32, L::None),
        (P::Int64, L::None),
        (P::Double, L::None),
        (P::Boolean, L::None),
        (P::ByteArray, L::None),
        (P::FixedLenByteArray(16), L::None),
        (P::ByteArray, L::String),
        (P::ByteArray, L::Enum),
        (P::ByteArray, L::Json),
        (P::Int32, integer(8, true)),
        (P::Int32, integer(16, true)),
        (P::Int32, integer(32, true)),
        (P::Int64, integer(64, true)),
        (P::Int32, integer(8, false)),
        (P::Int32, integer(16, false)),
        (P::Int32, L::Date),
        (P::Int32, time(Millis)),
        (P::Int64, time(Micros)),
        (P::Int64, time(Nanos)),
        (P::Int64, timestamp(Millis)),
        (P::Int64, timestamp(Nanos)),
        (P::Int32, decimal(1, 0)),
        (P::Int32, decimal(9, 9)),
        (P::Int64, decimal(4, 2)),
        (P::Int64, decimal(18, 3)),
        (P::FixedLenByteArray(16), L::Uuid),
        (P::Int32, L::Null),
        (P::ByteArray, L::Null),
    ];
    for (physical, logical) in read {
        let leaf = leaf(physical, logical);
        let fits = || panic!("{logical} asked for its statistics");
        assert_eq!(unread(&leaf, fits), None, "{logical} in {physical:?}");
    }
    let refused = [
        (P::FixedLenByteArray(13), decimal(30, 5)),
        (P::FixedLenByteArray(8), decimal(18, 2)),
        (P::FixedLenByteArray(2), L::Float16),
        (P::FixedLenByteArray(12), L::Interval),
        (P::ByteArray, L::Bson),
        (P::ByteArray, L::Other(17)),
        (P::Int32, L::Other(0)),
        // Annotations their physical type cannot carry.
        (P::Int32, L::String),
        (P::FixedLenByteArray(4), L::Json),
        (P::Int64, integer(32, true)),
        (P::Int64, integer(8, true)),
        (P::Int32, integer(64, true)),
        (P::Int32, integer(12, true)),
        (P::Int64, integer(16, false)),
        (P::Int64, L::Date),
        (P::Int64, time(Millis)),
        (P::Int32, time(Micros)),
        (P::Int32, timestamp(Millis)),
        (P::Int32, decimal(10, 2)),
        (P::Int64, decimal(19, 0)),
        (P::Int64, decimal(4, 5)),
        // A scale below 0 (or past a byte) as the footer keeps it.
        (P::Int64, decimal(4, u8::MAX)),
        (P::Int32, decimal(0, 0)),
        (P::FixedLenByteArray(15), L::Uuid),
        (P::ByteArray, L::Uuid),
    ];
    for (physical, logical) in refused {
        let leaf = leaf(physical, logical);
        let want = Unread::Type {
            logical,
            physical: leaf.physical,
        };
        assert_eq!(
            unread(&leaf, || true),
            Some(want),
            "{logical} in {physical:?}"
        );
    }
}

/// A step's table reads back as the types its columns print as, which its file does not say.
#[test]
fn a_step_types_what_its_file_leaves_plain() {
    use Physical as P;
    let seconds = Print::Timestamp {
        unit: TimeUnit::Seconds,
        utc: false,
    };
    let time = Print::Time {
        unit: TimeUnit::Micros,
        utc: true,
    };
    let columns = [
        (P::Int32, Print::Decimal { scale: 9 }),
        (P::Int64, Print::Decimal { scale: 9 }),
        (P::Int32, Print::Date),
        (P::Int64, time),
        (P::Int64, seconds),
        (P::FixedLenByteArray(16), Print::Uuid),
        (P::ByteArray, Print::Plain),
    ];
    let typed = |physical, printed| {
        let stored = leaf(physical, Logical::None);
        leaf(physical, logical(printed, stored.physical))
    };
    for (physical, printed) in columns {
        let typed = typed(physical, printed);
        assert_eq!(print(typed.logical, typed.physical), printed);
        assert_eq!(unread(&typed, || true), None, "{}", typed.logical);
    }
    // An average of a DECIMAL is a DOUBLE of its integers, which no Parquet type names.
    let average = typed(P::Double, Print::Decimal { scale: 2 });
    assert!(unread(&average, || true).is_some());
}

/// A typed column prints, and reads its literals, as its type says; any other plainly.
#[test]
fn each_type_read_prints_as_it_means() {
    use Logical as L;
    let timestamp = L::Timestamp {
        unit: TimeUnit::Nanos,
        utc: true,
    };
    let cases = [
        (L::None, Print::Plain),
        (L::String, Print::Plain),
        (
            L::Integer {
                bits: 64,
                signed: false,
            },
            Print::Plain,
        ),
        (
            L::Decimal {
                precision: 9,
                scale: 4,
            },
            Print::Decimal { scale: 4 },
        ),
        (L::Date, Print::Date),
        (
            L::Time {
                unit: TimeUnit::Millis,
                utc: true,
            },
            Print::Time {
                unit: TimeUnit::Millis,
                utc: true,
            },
        ),
        (
            timestamp,
            Print::Timestamp {
                unit: TimeUnit::Nanos,
                utc: true,
            },
        ),
        (L::Uuid, Print::Uuid),
    ];
    for (logical, want) in cases {
        assert_eq!(print(logical, PhysicalType::Int64), want, "{logical}");
    }
}

#[test]
fn a_full_width_unsigned_integer_is_read_only_when_its_values_fit() {
    for (physical, bits) in [(Physical::Int32, 32), (Physical::Int64, 64)] {
        let leaf = leaf(
            physical,
            Logical::Integer {
                bits,
                signed: false,
            },
        );
        assert_eq!(unread(&leaf, || true), None);
        assert_eq!(unread(&leaf, || false), Some(Unread::Unsigned { bits }));
    }
}

#[test]
fn a_nested_leaf_is_refused_whatever_its_type() {
    let flat = Leaf::flat("s.x", Physical::Int64, true);
    assert_eq!(unread(&flat, || true), None, "under a required group");
    for (max_def, max_rep) in [(2, 0), (1, 1), (3, 1)] {
        let leaf = Leaf {
            max_def,
            max_rep,
            ..flat.clone()
        };
        assert_eq!(unread(&leaf, || true), Some(Unread::Nested));
    }
}

/// A one-leaf footer of an unsigned 32-bit integer, a row group of 10 rows for each chunk's
/// statistics: its least, greatest and NULL count.
fn unsigned(chunks: &[(Option<i64>, Option<i64>, Option<u64>)]) -> Plan {
    let pages = footer::Chunk {
        start: 4,
        len: 10,
        uncompressed: std::num::NonZeroU64::new(10),
        dictionary: None,
        codec: 0,
        encodings: None,
        page_ranges: footer::PageRanges::Believed,
    };
    let chunks = chunks
        .iter()
        .zip(0..)
        .map(|(&(min, max, null_count), row_group)| Chunk {
            leaf: 0,
            row_group,
            pages,
            has_page_index: false,
            int_range: int_range(min, max),
            distinct_count: None,
            null_count,
        })
        .collect::<Vec<_>>();
    let logical = Logical::Integer {
        bits: 32,
        signed: false,
    };
    Plan {
        rows: 10 * chunks.len() as u64,
        leaves: vec![leaf(Physical::Int32, logical)],
        field_ids: Vec::new(),
        row_groups: vec![10; chunks.len()],
        chunks,
        split_hints: Vec::new(),
        deleted: Vec::new(),
        constants: Default::default(),
    }
}

#[test]
fn statistics_prove_values_below_the_sign_bit_only_when_every_chunk_does() {
    let fits = |objects: &[&Plan]| {
        let objects: Vec<_> = objects.iter().map(|plan| ("o", *plan)).collect();
        below_sign_bit(&objects, 0)
    };
    let low = unsigned(&[
        (Some(0), Some(7), Some(0)),
        (Some(3), Some(i64::from(i32::MAX)), None),
    ]);
    let empty = unsigned(&[(None, None, Some(10)), (Some(1), Some(2), Some(1))]);
    assert!(fits(&[&low]) && fits(&[&empty]) && fits(&[&low, &empty]));
    // Ordered unsigned, a chunk reaching the sign bit has a greatest value read negative;
    // ordered signed, a least one. One such chunk in any object is enough to refuse.
    let crossing = unsigned(&[(Some(0), Some(7), Some(0)), (Some(5), Some(-3), Some(0))]);
    let negative = unsigned(&[(Some(-3), Some(5), Some(0))]);
    let missing = unsigned(&[(Some(0), Some(7), Some(0)), (None, None, Some(2))]);
    let unknown = unsigned(&[(None, None, None)]);
    for plan in [&crossing, &negative, &missing, &unknown] {
        assert!(!fits(&[plan]) && !fits(&[&low, plan]), "{:?}", plan.chunks);
    }
}

#[test]
fn a_query_reading_an_unread_column_is_refused_naming_it() {
    let low = unsigned(&[(Some(0), Some(7), Some(0))]);
    let crossing = unsigned(&[(Some(5), Some(-3), Some(0))]);
    let one = TableFiles::Parquet(vec![("a", &low)]);
    let both = TableFiles::Parquet(vec![("a", &low), ("b", &crossing)]);
    assert!(check_read(&[0], &one).is_ok());
    let refusal = Refusal::Column {
        name: "c".to_string(),
        why: Unread::Unsigned { bits: 32 },
    };
    let refused = check_read(&[0], &both).unwrap_err();
    assert_eq!(refused.to_string(), refusal.to_string());
    assert_eq!(
        refusal.to_string(),
        "WCOL cannot run this job: column c is INT(32, unsigned), and its statistics do not \
         prove every value below 2^31"
    );
    // Columns past the leaves are the scan's own: row ids and computed columns.
    assert!(check_read(&[1, 2], &both).is_ok());
}

/// A footer of `columns`, each a leaf and the bytes of its one chunk.
fn sized(columns: Vec<(Leaf, u64)>) -> Plan {
    let mut plan = unsigned(&[(None, None, Some(0))]);
    let chunk = plan.chunks[0].clone();
    plan.chunks = (0..)
        .zip(&columns)
        .map(|(leaf, (_, len))| Chunk {
            leaf,
            pages: footer::Chunk {
                len: *len,
                ..chunk.pages
            },
            ..chunk.clone()
        })
        .collect();
    plan.leaves = columns.into_iter().map(|(leaf, _)| leaf).collect();
    plan
}

#[test]
fn the_narrowest_column_is_the_first_of_the_fewest_bytes_that_is_read() {
    let plain = || Leaf::flat("p", Physical::Int64, false);
    let nested = Leaf {
        max_rep: 1,
        ..plain()
    };
    let of = |bytes: [u64; 4]| {
        let leaves = [plain(), nested.clone(), plain(), plain()];
        sized(leaves.into_iter().zip(bytes).collect())
    };
    let (first, second) = (of([9, 1, 5, 5]), of([1, 1, 5, 6]));
    let narrowest = |objects: Vec<(&'static str, &Plan)>| narrowest(&TableFiles::Parquet(objects));
    assert_eq!(narrowest(vec![("a", &first)]), Ok(Some(2)));
    // Of all the files' bytes, not the first's.
    assert_eq!(narrowest(vec![("a", &second)]), Ok(Some(0)));
    let three = vec![("a", &second), ("b", &first), ("c", &first)];
    assert_eq!(narrowest(three), Ok(Some(2)));
    let unread = sized(vec![(nested, 1)]);
    assert_eq!(narrowest(vec![("a", &unread)]), Ok(None));
    let refused = narrowest(vec![("a", &first), ("b", &unread)]).unwrap_err();
    assert!(refused.as_str().contains("does not match its first"));
}

/// A set of one column's values is tested among another's only where both are of a kind whose
/// equality the join and IN share.
#[test]
fn a_joins_key_is_of_a_kind_only_where_in_compares_it_as_the_join_does() {
    use Physical as P;
    let kind = |physical, logical| key_kind(&leaf(physical, logical));
    let signed = Logical::Integer {
        bits: 16,
        signed: true,
    };
    assert_eq!(kind(P::Int32, signed), Some(KeyKind::Integer));
    assert_eq!(kind(P::Int64, Logical::None), Some(KeyKind::Integer));
    assert_eq!(kind(P::ByteArray, Logical::String), Some(KeyKind::Text));
    assert_eq!(kind(P::Int32, Logical::Date), Some(KeyKind::Date));
    let timestamp = Logical::Timestamp {
        unit: TimeUnit::Micros,
        utc: false,
    };
    let decimal = Logical::Decimal {
        precision: 9,
        scale: 2,
    };
    let unsigned = Logical::Integer {
        bits: 64,
        signed: false,
    };
    for (physical, logical) in [
        (P::Int64, timestamp),
        (P::Int32, decimal),
        (P::Int64, unsigned),
        (P::ByteArray, Logical::None),
        (P::Double, Logical::None),
    ] {
        let kind = kind(physical, logical);
        assert!(matches!(kind, None | Some(KeyKind::Other)), "{logical}");
    }
}
