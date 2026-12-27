use super::*;
use wcol_data::RowBatchWcsEgress;

/// Typed values print as DuckDB casts them to text, a decimal as a JSON number while its
/// integer is exact in a double.
#[test]
fn typed_values_print_as_their_type_says() {
    use TimeUnit::{Micros, Millis, Nanos};
    let decimal = |scale| Print::Decimal { scale };
    let time = |unit, utc| Print::Time { unit, utc };
    let timestamp = |unit, utc| Print::Timestamp { unit, utc };
    let uuid = [
        0xcf, 0xcd, 0x20, 0x84, 0x95, 0xd5, 0x65, 0xef, 0x66, 0xe7, 0xdf, 0xf9, 0xf9, 0x87, 0x64,
        0xda,
    ];
    let cases = [
        (Entry::Int(-555), decimal(2), "-5.55"),
        (Entry::Int(5), decimal(3), "0.005"),
        (Entry::Int(-5), decimal(3), "-0.005"),
        (Entry::Int(1234), decimal(0), "1234"),
        (Entry::Int(1 << 53), decimal(2), r#""90071992547409.92""#),
        (
            Entry::Bytes(b"-123456789012345678901"),
            decimal(3),
            r#""-123456789012345678.901""#,
        ),
        (Entry::Int(-6), Print::Date, r#""1969-12-26""#),
        (Entry::Int(18_263), Print::Date, r#""2020-01-02""#),
        (Entry::Int(-719_528), Print::Date, r#""0001-01-01 (BC)""#),
        (Entry::Int(-719_529), Print::Date, r#""0002-12-31 (BC)""#),
        (
            Entry::Int(-2_147_483_648),
            Print::Date,
            r#""5877642-06-23 (BC)""#,
        ),
        (
            Entry::Int(-62_135_596_801_000),
            timestamp(Millis, true),
            r#""0001-12-31 (BC) 23:59:59+00""#,
        ),
        (
            Entry::Int(2_017_013_001),
            time(Micros, false),
            r#""00:33:37.013001""#,
        ),
        (Entry::Int(1), time(Nanos, false), r#""00:00:00.000000001""#),
        (Entry::Int(86_400_000), time(Millis, false), r#""24:00:00""#),
        (
            Entry::Int(43_200_000),
            time(Millis, true),
            r#""12:00:00+00""#,
        ),
        (
            Entry::Int(-1_500_000),
            timestamp(Micros, false),
            r#""1969-12-31 23:59:58.5""#,
        ),
        (
            Entry::Int(1_591_012_800_000),
            timestamp(Millis, true),
            r#""2020-06-01 12:00:00+00""#,
        ),
        (
            Entry::Int(9_223_372_036_854_775_000),
            timestamp(Nanos, false),
            r#""2262-04-11 23:47:16.854775""#,
        ),
        (
            Entry::Bytes(&uuid),
            Print::Uuid,
            r#""cfcd2084-95d5-65ef-66e7-dff9f98764da""#,
        ),
    ];
    for (value, print, want) in cases {
        let mut out = String::new();
        write_value(&mut out, value, print).unwrap();
        assert_eq!(out, want, "{value:?} as {print:?}");
    }
    for (value, print) in [
        (Entry::Bytes(&uuid[1..]), Print::Uuid),
        (Entry::Int(1), Print::Uuid),
        (Entry::Bytes(b"x"), Print::Date),
    ] {
        let err = write_value(&mut String::new(), value, print).unwrap_err();
        assert_eq!(err.class(), ErrorClass::Bug, "{value:?} as {print:?}");
    }
    // A time outside a day is the file's.
    for value in [-1, 86_400_001] {
        let err = write_value(&mut String::new(), Entry::Int(value), time(Millis, false));
        assert_eq!(err.unwrap_err().class(), ErrorClass::BadInput, "{value}");
    }
}

fn frames(batch: &OwnedWcolBatch) -> Vec<u8> {
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch.clone()).unwrap();
    egress.push_end().unwrap();
    egress.drain_to_vec().unwrap()
}

#[test]
fn row_frames_print_in_result_column_order() {
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, vec![1 << 53, 0], vec![1, 0]);
    batch.push_utf8_column(1, vec![0, 3, 6], b"a\"bc\nd".to_vec(), vec![1, 1]);
    batch.push_f64_column(2, vec![f64::NAN, 1.5], vec![1, 1]);
    batch.set_row_count(2).unwrap();
    let columns = vec![
        ResultColumn {
            name: "f".into(),
            column: 2,
            print: Print::Plain,
        },
        ResultColumn {
            name: "k".into(),
            column: 0,
            print: Print::Plain,
        },
        ResultColumn {
            name: "s".into(),
            column: 1,
            print: Print::Plain,
        },
        ResultColumn {
            name: "k2".into(),
            column: 0,
            print: Print::Plain,
        },
    ];
    let json = rows_json(&columns, &frames(&batch), 0).unwrap();
    let capped = rows_json(&columns[1..2], &frames(&batch), 1).unwrap();
    assert_eq!(
        capped,
        r#"{"columns":["k"],"rows":[["9007199254740992"]],"truncated":true}"#
    );
    assert_eq!(
        json,
        r#"{"columns":["f","k","s","k2"],"rows":[["NaN","9007199254740992","a\"b","9007199254740992"],[1.5,null,"c\nd",null]]}"#
    );
}

#[test]
fn row_frames_cut_short_are_refused() {
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, vec![7], vec![1]);
    batch.set_row_count(1).unwrap();
    let columns = [ResultColumn {
        name: "k".into(),
        column: 0,
        print: Print::Plain,
    }];
    let whole = frames(&batch);
    assert!(rows_json(&columns, &whole[..whole.len() - 1], 0).is_err());
    assert!(rows_json(&columns, &[], 0).is_err());
}

/// `rows` rows of a key and a name, in batches of `batch_rows`.
fn batches(rows: i64, batch_rows: i64) -> Vec<OwnedWcolBatch> {
    (0..rows)
        .step_by(batch_rows as usize)
        .map(|start| {
            let keys: Vec<i64> = (start..rows.min(start + batch_rows)).collect();
            let mut names = Vec::new();
            let mut offsets = vec![0];
            for key in &keys {
                names.extend_from_slice(format!("name \"{key}\"").as_bytes());
                offsets.push(names.len() as u32);
            }
            let mut batch = OwnedWcolBatch::empty();
            batch.push_i64_column(0, keys.clone(), vec![1; keys.len()]);
            batch.push_utf8_column(1, offsets, names, vec![1; keys.len()]);
            batch.set_row_count(keys.len()).unwrap();
            batch
        })
        .collect()
}

#[test]
fn a_sink_drained_through_any_room_prints_what_row_frames_print() {
    let columns = vec![
        ResultColumn {
            name: "name".into(),
            column: 1,
            print: Print::Plain,
        },
        ResultColumn {
            name: "key".into(),
            column: 0,
            print: Print::Plain,
        },
    ];
    for row_cap in [0, 1, 250, 1000] {
        let mut egress = RowBatchWcsEgress::new();
        let mut sink = JsonSink::new(columns.clone(), row_cap);
        for batch in batches(1000, 300) {
            egress.push_batch(batch.clone()).unwrap();
            sink.push(batch);
        }
        egress.push_end().unwrap();
        sink.end();
        let printed = rows_json(&columns, &egress.drain_to_vec().unwrap(), row_cap).unwrap();
        // Rooms of 0 bytes, a byte, and odd sizes: rows split across writes, and none lost.
        let drain = |sink: &mut JsonSink, sent: &mut Vec<u8>| {
            let mut room = [0u8; 97];
            for write in 0.. {
                if !sink.pending() {
                    break;
                }
                let size = [0, 1, 97, 13][write % 4];
                let n = sink.write(&mut room[..size]).unwrap();
                sent.extend_from_slice(&room[..n]);
            }
        };
        let mut sent = Vec::new();
        drain(&mut sink, &mut sent);
        assert_eq!(String::from_utf8(sent).unwrap(), printed, "cap {row_cap}");
        // Drained before each batch and before the end: the body stays open until then.
        let (mut sink, mut sent) = (JsonSink::new(columns.clone(), row_cap), Vec::new());
        for batch in batches(1000, 300) {
            drain(&mut sink, &mut sent);
            sink.push(batch);
        }
        drain(&mut sink, &mut sent);
        sink.end();
        drain(&mut sink, &mut sent);
        assert_eq!(String::from_utf8(sent).unwrap(), printed, "cap {row_cap}");
        assert!(printed.len() > 20_000 || (row_cap != 0 && row_cap < 1000));
        assert_eq!(
            printed.ends_with(",\"truncated\":true}"),
            row_cap == 1 || row_cap == 250
        );
    }
}
