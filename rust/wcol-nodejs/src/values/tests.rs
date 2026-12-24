//! What each type's values are in both forms, as `nodejs/test/values.test.js` reads them through
//! the add-on.

use serde_json::Value;

use super::*;

const MICROS: TimeUnit = TimeUnit::Micros;

fn of(data: OwnedData, nulls: &[u8]) -> OwnedColumn {
    let (column, nulls) = (0, nulls.to_vec());
    OwnedColumn {
        column,
        nulls,
        data,
    }
}

fn wide(values: &[i64], nulls: &[u8]) -> OwnedColumn {
    of(OwnedData::I64(IntVec::I64(values.to_vec())), nulls)
}

/// A column of `values`, none of them NULL.
fn texts(values: &[&[u8]]) -> OwnedColumn {
    let mut offsets = vec![0];
    for value in values {
        offsets.push(offsets[offsets.len() - 1] + value.len() as u32);
    }
    let bytes = values.concat();
    of(OwnedData::Utf8 { offsets, bytes }, &vec![1; values.len()])
}

/// A column's values as one text, with each row's part of it: NULL has none.
fn parts(column: OwnedColumn, ty: ResultType, form: Form) -> Vec<Option<String>> {
    let [valid, text, ends] = super::column(column, ty, form).unwrap();
    let units: Vec<u16> = text.text().encode_utf16().collect();
    let part = |span: &[u32]| String::from_utf16(&units[span[0] as usize..span[1] as usize]);
    let parts = ends.numbers::<u32>().windows(2).map(part);
    let valid = valid.numbers::<u8>().iter();
    let parts = parts
        .zip(valid)
        .map(|(part, valid)| (*valid != 0).then_some(part.unwrap()));
    parts.collect()
}

fn refused(column: OwnedColumn, ty: ResultType, form: Form) -> WcolError {
    super::column(column, ty, form).err().expect("refused")
}

#[test]
fn a_column_says_its_name_its_type_and_what_goes_with_it() {
    let types = [
        (ResultType::Boolean, r#"{"type":"boolean"}"#),
        (ResultType::Int32, r#"{"type":"int32"}"#),
        (ResultType::Int53, r#"{"type":"int53"}"#),
        (ResultType::Int64, r#"{"type":"int64"}"#),
        (ResultType::IntegerSum, r#"{"type":"int64"}"#),
        (ResultType::Float32, r#"{"type":"double"}"#),
        (ResultType::Float64, r#"{"type":"double"}"#),
        (
            ResultType::Decimal {
                precision: 18,
                scale: 3,
            },
            r#"{"type":"decimal","scale":3}"#,
        ),
        (ResultType::Text, r#"{"type":"text"}"#),
        (ResultType::Bytes, r#"{"type":"text"}"#),
        (ResultType::Uuid, r#"{"type":"uuid"}"#),
        (ResultType::Date, r#"{"type":"date"}"#),
        (
            ResultType::Time {
                unit: MICROS,
                utc: false,
            },
            r#"{"type":"time","unit":"us","utc":false}"#,
        ),
        (
            ResultType::Timestamp {
                unit: TimeUnit::Millis,
                utc: true,
            },
            r#"{"type":"timestamp","unit":"ms","utc":true}"#,
        ),
    ];
    for (ty, expected) in types {
        let name = "a \"name\"".to_string();
        let described: Value = serde_json::from_str(&describe(&[Column { name, ty }])).unwrap();
        let mut expected: Value = serde_json::from_str(expected).unwrap();
        expected["name"] = "a \"name\"".into();
        assert_eq!(described, Value::Array(vec![expected]), "{ty:?}");
    }
    let unit = |unit| {
        let ty = ResultType::Time { unit, utc: true };
        let name = String::new();
        let described: Value = serde_json::from_str(&describe(&[Column { name, ty }])).unwrap();
        described[0]["unit"].as_str().unwrap().to_string()
    };
    let units = [TimeUnit::Seconds, TimeUnit::Millis, MICROS, TimeUnit::Nanos].map(unit);
    assert_eq!(units, ["s", "ms", "us", "ns"]);
    assert_eq!(describe(&[]), "[]");
}

#[test]
fn integers_are_an_array_of_their_type_whatever_width_they_came_in() {
    for form in [Form::Rows, Form::Columns] {
        let narrow = of(OwnedData::I64(IntVec::I32(vec![-57, 0, 6])), &[1, 0, 1]);
        let [valid, values, ends] = column(narrow, ResultType::Int32, form).unwrap();
        assert_eq!(valid.numbers::<u8>(), [1, 0, 1]);
        assert_eq!(values.numbers::<i32>(), [-57, 0, 6]);
        assert!(matches!(ends, Js::Undefined));

        let [_, values, _] =
            column(wide(&[i32::MIN.into()], &[1]), ResultType::Int32, form).unwrap();
        assert_eq!(values.numbers::<i32>(), [i32::MIN]);

        let bools = of(OwnedData::I64(IntVec::Bools(vec![1, 0, 0])), &[1, 1, 0]);
        let [valid, values, _] = column(bools, ResultType::Boolean, form).unwrap();
        assert_eq!(valid.numbers::<u8>(), [1, 1, 0]);
        assert_eq!(values.numbers::<u8>(), [1, 0, 0]);

        let most = i64::MAX;
        for ty in [ResultType::Int64, ResultType::IntegerSum] {
            let [_, values, _] = column(wide(&[-88, most], &[1, 1]), ty, form).unwrap();
            assert_eq!(values.numbers::<i64>(), [-88, most], "{ty:?}");
            let narrow = of(OwnedData::I64(IntVec::I32(vec![4])), &[1]);
            let [_, values, _] = column(narrow, ty, form).unwrap();
            assert_eq!(values.numbers::<i64>(), [4], "{ty:?}");
        }
    }
}

#[test]
fn an_integer_within_2_to_the_53_is_a_double_and_one_past_it_is_a_bug() {
    let most = 1 << 53;
    let held = wide(&[50_000_000, -most, most], &[1, 1, 1]);
    let [_, values, _] = column(held, ResultType::Int53, Form::Columns).unwrap();
    assert_eq!(values.numbers::<f64>(), [5e7, -(most as f64), most as f64]);

    let past = refused(wide(&[most + 1], &[1]), ResultType::Int53, Form::Rows);
    assert_eq!(past.class(), ErrorClass::Bug);
    assert_eq!(past.as_str(), "a value that is not of Int53");
    let past = refused(wide(&[1 << 31], &[1]), ResultType::Int32, Form::Columns);
    assert_eq!(past.as_str(), "a value that is not of Int32");
    let past = refused(wide(&[2], &[1]), ResultType::Boolean, Form::Columns);
    assert_eq!(past.as_str(), "a value that is not of Boolean");

    // What a NULL row holds is nobody's value.
    let null = wide(&[most + 1, 7], &[0, 1]);
    let [valid, values, _] = column(null, ResultType::Int53, Form::Columns).unwrap();
    assert_eq!(valid.numbers::<u8>(), [0, 1]);
    assert_eq!(values.numbers::<f64>()[1], 7.0);
}

#[test]
fn doubles_are_doubles_from_either_width_and_keep_nan() {
    let floats = of(OwnedData::F64(FloatVec::F32(vec![0.25, -1.5])), &[1, 1]);
    let [_, values, ends] = column(floats, ResultType::Float32, Form::Rows).unwrap();
    assert_eq!(values.numbers::<f64>(), [0.25, -1.5]);
    assert!(matches!(ends, Js::Undefined));

    let doubles = of(
        OwnedData::F64(FloatVec::F64(vec![0.0, f64::NAN, 1e300])),
        &[1, 1, 1],
    );
    let [_, values, _] = column(doubles, ResultType::Float64, Form::Columns).unwrap();
    let values = values.numbers::<f64>();
    assert_eq!((values[0], values[2]), (0.0, 1e300));
    assert!(values[1].is_nan());

    let floats = of(OwnedData::F64(FloatVec::F64(vec![1.0])), &[1]);
    let other = refused(floats, ResultType::Int64, Form::Columns);
    assert_eq!(other.as_str(), "floats in a column of Int64");
}

#[test]
fn a_type_javascript_has_no_value_for_is_text_in_a_row_and_its_integers_in_a_typed_array() {
    let decimal = ResultType::Decimal {
        precision: 4,
        scale: 2,
    };
    let time = |utc| ResultType::Time { unit: MICROS, utc };
    let stamp = |unit, utc| ResultType::Timestamp { unit, utc };
    let types = [
        (decimal, -377, "-3.77"),
        (ResultType::Date, 393, "1971-01-29"),
        (time(false), 2_017_013_001, "00:33:37.013001"),
        (
            stamp(MICROS, false),
            8_380_799_500_007,
            "1970-04-07 23:59:59.500007",
        ),
        (
            stamp(TimeUnit::Millis, false),
            981_176_706_003,
            "2001-02-03 05:05:06.003",
        ),
        (
            stamp(MICROS, true),
            1_591_014_600_000_000,
            "2020-06-01 12:30:00+00",
        ),
    ];
    for (ty, units, printed) in types {
        let rows = parts(wide(&[units, 0], &[1, 0]), ty, Form::Rows);
        assert_eq!(rows, [Some(printed.to_string()), None], "{ty:?}");

        let [valid, values, ends] = column(wide(&[units, 0], &[1, 0]), ty, Form::Columns).unwrap();
        assert_eq!(valid.numbers::<u8>(), [1, 0], "{ty:?}");
        assert!(matches!(ends, Js::Undefined), "{ty:?}");
        match ty {
            ResultType::Date => assert_eq!(values.numbers::<i32>()[0], units as i32),
            _ => assert_eq!(values.numbers::<i64>()[0], units, "{ty:?}"),
        }
    }
}

#[test]
fn a_decimal_keeps_the_digits_of_its_scale() {
    let decimal = |scale| ResultType::Decimal {
        precision: 18,
        scale,
    };
    let units = [-432_098_766_543_210, 555_555_545_555_550, 5, 0];
    let rows = parts(wide(&units, &[1; 4]), decimal(3), Form::Rows);
    let printed = ["-432098766543.210", "555555545555.550", "0.005", "0.000"];
    assert_eq!(rows, printed.map(|printed| Some(printed.to_string())));
    let rows = parts(wide(&[-377], &[1]), decimal(0), Form::Rows);
    assert_eq!(rows, [Some("-377".to_string())]);
}

/// Typed arrays hold a TIME as the integer it is, and `column` does not look at it: the query
/// refuses a time outside the day before any batch of either form is made (`check` of
/// `wcol::query`, which `a_time_outside_the_day_is_refused` of its tests holds to).
#[test]
fn a_time_outside_the_day_is_the_files_error_in_a_row() {
    let ty = ResultType::Time {
        unit: MICROS,
        utc: false,
    };
    let outside = refused(wide(&[-3_600_000_000], &[1]), ty, Form::Rows);
    assert_eq!(outside.class(), ErrorClass::BadInput);
    assert!(outside
        .as_str()
        .contains("TIME -3600000000 in MICROS is not a time of day"));
    // 24:00:00 is the day's end, and the last TIME there is.
    let day = 86_400_000_000;
    assert!(column(wide(&[day + 1], &[1]), ty, Form::Rows).is_err());
    let last = parts(wide(&[day - 1, day], &[1, 1]), ty, Form::Rows);
    assert_eq!(
        last,
        ["23:59:59.999999", "24:00:00"].map(|time| Some(time.to_string()))
    );
    // A row that is NULL holds no time to refuse.
    assert_eq!(parts(wide(&[-1], &[0]), ty, Form::Rows), [None]);
    let [_, values, _] = column(wide(&[day + 1], &[1]), ty, Form::Columns).unwrap();
    assert_eq!(values.numbers::<i64>(), [day + 1]);
}

#[test]
fn a_uuid_is_its_hex_digits_in_both_forms() {
    let bytes = [
        0xc4, 0xca, 0x42, 0x38, 0xa0, 0xb9, 0x23, 0x82, 0x0d, 0xcc, 0x50, 0x9a, 0x6f, 0x75, 0x84,
        0x9b,
    ];
    for form in [Form::Rows, Form::Columns] {
        let mut uuids = texts(&[&bytes, &[0; 16]]);
        uuids.nulls[1] = 0;
        let rows = parts(uuids, ResultType::Uuid, form);
        let printed = "c4ca4238-a0b9-2382-0dcc-509a6f75849b".to_string();
        assert_eq!(rows, [Some(printed), None]);
    }
}

#[test]
fn text_is_one_string_and_where_each_row_begins_in_utf16_units() {
    let ascii = texts(&[b"apple", b"", b"cherry pie"]);
    let [valid, text, ends] = column(ascii, ResultType::Text, Form::Columns).unwrap();
    assert_eq!(valid.numbers::<u8>(), [1, 1, 1]);
    assert_eq!(text.text(), "applecherry pie");
    assert_eq!(ends.numbers::<u32>(), [0, 5, 5, 15]);

    // Ä and ï take two bytes and one unit; 𝄞 takes four bytes and two units.
    let other = texts(&[
        "Äpfel".as_bytes(),
        "naïve café".as_bytes(),
        "𝄞".as_bytes(),
        b"a",
    ]);
    let [_, text, ends] = column(other, ResultType::Text, Form::Rows).unwrap();
    assert_eq!(text.text(), "Äpfelnaïve café𝄞a");
    assert_eq!(ends.numbers::<u32>(), [0, 5, 15, 17, 18]);

    let mut null = texts(&[b"a", b"", b"b"]);
    null.nulls[1] = 0;
    let rows = parts(null, ResultType::Text, Form::Rows);
    assert_eq!(rows, [Some("a".to_string()), None, Some("b".to_string())]);
}

#[test]
fn bytes_that_are_not_utf8_read_as_u_fffd() {
    for form in [Form::Rows, Form::Columns] {
        let blobs = texts(&[&[4, 0], &[4, 0, 0x80], &[3, 0xff, 0, 0xff]]);
        let rows = parts(blobs, ResultType::Bytes, form);
        let read = ["\u{4}\0", "\u{4}\0\u{fffd}", "\u{3}\u{fffd}\0\u{fffd}"];
        assert_eq!(rows, read.map(|read| Some(read.to_string())));
    }
    // A value is read alone: the bytes of one character in two values are no character.
    let halves = texts(&[&[b'a', 0xc3], &[0x84]]);
    let rows = parts(halves, ResultType::Bytes, Form::Rows);
    assert_eq!(
        rows,
        ["a\u{fffd}", "\u{fffd}"].map(|read| Some(read.to_string()))
    );
}

#[test]
fn a_sum_past_64_bits_is_exact_in_a_row_and_refused_in_a_typed_array() {
    let digits = "170141183460469231731687303715884105727";
    let rows = parts(
        texts(&[digits.as_bytes()]),
        ResultType::IntegerSum,
        Form::Rows,
    );
    assert_eq!(rows, [Some(digits.to_string())]);

    let decimal = ResultType::Decimal {
        precision: 38,
        scale: 2,
    };
    for ty in [ResultType::IntegerSum, decimal] {
        let past = refused(texts(&[digits.as_bytes()]), ty, Form::Columns);
        assert_eq!(past.class(), ErrorClass::Refused, "{ty:?}");
        let why = "a sum is past 64 bits: read this answer's rows, or CAST what it adds to DOUBLE";
        assert_eq!(past.as_str(), why, "{ty:?}");
    }
    let other = refused(texts(&[b"1"]), ResultType::Int64, Form::Columns);
    assert_eq!(other.as_str(), "text in a column of Int64");
}

#[test]
fn a_column_of_nulls_that_came_as_integers_has_the_values_of_its_type() {
    for form in [Form::Rows, Form::Columns] {
        let [valid, values, _] = column(wide(&[0, 0], &[0, 0]), ResultType::Float64, form).unwrap();
        assert_eq!(valid.numbers::<u8>(), [0, 0]);
        assert_eq!(values.numbers::<f64>(), [0.0, 0.0]);

        for ty in [ResultType::Text, ResultType::Bytes, ResultType::Uuid] {
            let [valid, text, ends] = column(wide(&[0, 0], &[0, 0]), ty, form).unwrap();
            assert_eq!(valid.numbers::<u8>(), [0, 0], "{ty:?}");
            assert_eq!(text.text(), "", "{ty:?}");
            assert_eq!(ends.numbers::<u32>(), [0, 0, 0], "{ty:?}");
        }
    }
    let held = refused(wide(&[0, 0], &[0, 1]), ResultType::Float64, Form::Columns);
    assert_eq!(held.as_str(), "a value that is not of Float64");
    let held = refused(wide(&[0], &[1]), ResultType::Text, Form::Columns);
    assert_eq!(held.as_str(), "a value that is not of Text");
}

#[test]
fn an_answer_of_no_rows_has_empty_values_of_its_type() {
    let [valid, values, _] = column(wide(&[], &[]), ResultType::Int64, Form::Columns).unwrap();
    assert!(valid.numbers::<u8>().is_empty() && values.numbers::<i64>().is_empty());
    let [_, text, ends] = column(texts(&[]), ResultType::Text, Form::Columns).unwrap();
    assert_eq!((text.text(), ends.numbers::<u32>()), ("", &[0][..]));
    let [_, text, ends] = column(wide(&[], &[]), ResultType::Date, Form::Rows).unwrap();
    assert_eq!((text.text(), ends.numbers::<u32>()), ("", &[0][..]));
}
