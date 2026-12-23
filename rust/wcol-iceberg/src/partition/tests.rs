use super::*;

const DAY: i64 = 86_400_000_000;

fn bounds(transform: &str, of: ColumnType, lower: Part<'_>, upper: Part<'_>) -> Option<Bounds> {
    let json = serde_json::json!({"partition-specs": [{"spec-id": 3, "fields": [
        {"source-id": 7, "field-id": 1000, "name": "p", "transform": transform}
    ]}]});
    let specs = specs(&json);
    assert!(spec(&specs, 0).is_none());
    spec(&specs, 3).unwrap().fields[0].bounds(of, lower, upper)
}

/// The first days of months, by another calendar's count.
#[test]
fn months_begin_on_their_days() {
    let year = |year: i64| {
        if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) {
            366
        } else {
            365
        }
    };
    let mut days = 0;
    for at in 1970..2500 {
        assert_eq!(first_of_month((at - 1970) * 12), Some(days), "{at}");
        days += year(at);
        // March begins 306 days before the next year.
        assert_eq!(
            first_of_month((at - 1970) * 12 + 2),
            Some(days - 306),
            "{at}"
        );
    }
    assert_eq!(first_of_month(-12), Some(-365));
    assert_eq!(first_of_month(-1), Some(-31));
    assert_eq!(first_of_month(i64::MAX), None);
}

#[test]
fn a_partition_bounds_the_column_it_is_of() {
    let int = |transform, of, lower, upper| match bounds(
        transform,
        of,
        Part::Int(lower),
        Part::Int(upper),
    ) {
        Some(Bounds::Int(least, most)) => Some((least, most)),
        None => None,
        Some(text) => panic!("{text:?}"),
    };
    use ColumnType::{Date, Long, Timestamp, TimestampNs};
    assert_eq!(int("identity", Long, 4, 9), Some((4, 9)));
    assert_eq!(int("truncate[10]", Long, -10, 20), Some((-10, 29)));
    assert_eq!(int("day", Date, 5, 6), Some((5, 6)));
    assert_eq!(int("day", Timestamp, 5, 6), Some((5 * DAY, 7 * DAY - 1)));
    assert_eq!(
        int("hour", Timestamp, 5, 5),
        Some((5 * DAY / 24, 6 * DAY / 24 - 1))
    );
    assert_eq!(int("month", Date, 1, 1), Some((31, 58)));
    assert_eq!(
        int("year", TimestampNs, 1, 1),
        Some((365 * DAY * 1000, 730 * DAY * 1000 - 1))
    );
    // Older writers put the last hour of 1969 in day 0.
    assert_eq!(int("day", Timestamp, 0, 0), Some((-DAY, DAY - 1)));
    for (transform, of) in [
        ("bucket[8]", Long),
        ("void", Long),
        ("hour", Date),
        ("day", Long),
        ("truncate[0]", Long),
    ] {
        assert_eq!(int(transform, of, 1, 1), None, "{transform}");
    }
    assert_eq!(int("day", Timestamp, i64::MAX, i64::MAX), None);
}

#[test]
fn a_truncated_text_bounds_every_text_it_begins() {
    let text = |transform| {
        bounds(
            transform,
            ColumnType::String,
            Part::Text(b"ab"),
            Part::Text(b"cd"),
        )
    };
    assert_eq!(
        text("identity"),
        Some(Bounds::Text(b"ab".into(), b"cd".into()))
    );
    let Some(Bounds::Text(least, most)) = text("truncate[2]") else {
        panic!("no bounds");
    };
    assert_eq!(least, b"ab");
    assert!(most.as_slice() > "cd\u{10FFFF}zz".as_bytes() && most.as_slice() < &b"ce"[..]);
    assert_eq!(text("day"), None);
}
