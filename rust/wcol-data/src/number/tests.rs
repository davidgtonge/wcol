use super::*;

/// Texts with the BIGINT and the DOUBLE that DuckDB 2.0.1 casts each to.
const READ: &[(&str, Option<i64>, Option<f64>)] = &[
    ("", None, None),
    (" ", None, None),
    (" 12 ", Some(12), Some(12.0)),
    ("\t12\n", Some(12), Some(12.0)),
    ("\u{a0}12", None, None),
    ("+5", Some(5), Some(5.0)),
    ("-5", Some(-5), Some(-5.0)),
    ("- 5", None, None),
    ("--5", None, None),
    ("+", None, None),
    ("-", None, None),
    ("-0", Some(0), Some(-0.0)),
    ("007", Some(7), Some(7.0)),
    ("1.5", Some(2), Some(1.5)),
    ("2.5", Some(3), Some(2.5)),
    ("-1.5", Some(-2), Some(-1.5)),
    ("-2.5", Some(-3), Some(-2.5)),
    ("0.5", Some(1), Some(0.5)),
    ("1.4999999999999999999", Some(1), Some(1.5)),
    ("1.", Some(1), Some(1.0)),
    (".5", Some(1), Some(0.5)),
    (".", None, None),
    ("1e3", Some(1000), Some(1000.0)),
    ("1E3", Some(1000), Some(1000.0)),
    ("1e-1", Some(0), Some(0.1)),
    ("1.5e1", Some(15), Some(15.0)),
    ("25e-1", Some(3), Some(2.5)),
    ("1e", None, None),
    ("1e+2", Some(100), Some(100.0)),
    ("1e400", None, Some(f64::INFINITY)),
    ("1e-400", Some(0), Some(0.0)),
    ("inf", None, Some(f64::INFINITY)),
    ("-inf", None, Some(f64::NEG_INFINITY)),
    ("+inf", None, Some(f64::INFINITY)),
    ("Infinity", None, Some(f64::INFINITY)),
    ("INF", None, Some(f64::INFINITY)),
    ("nan", None, Some(f64::NAN)),
    ("-nan", None, Some(f64::NAN)),
    ("NaN", None, Some(f64::NAN)),
    ("1_000", Some(1000), Some(1000.0)),
    ("1__0", None, None),
    ("_1", None, None),
    ("1,000", None, None),
    ("0x10", Some(16), None),
    (" 0x10", Some(16), None),
    ("0x10 ", None, None),
    ("0b11\t", None, None),
    ("1e-32768", Some(0), Some(0.0)),
    ("1e-32769", None, Some(0.0)),
    ("0e32767", Some(0), Some(0.0)),
    ("0e32768", None, Some(0.0)),
    ("0b11", Some(3), None),
    ("12abc", None, None),
    ("true", None, None),
    ("2147483647", Some(2147483647), Some(2147483647.0)),
    ("2147483648", Some(2147483648), Some(2147483648.0)),
    ("2147483647.5", Some(2147483648), Some(2147483647.5)),
    (
        "9223372036854775807",
        Some(9223372036854775807),
        Some(9.223372036854776e+18),
    ),
    ("9223372036854775808", None, Some(9.223372036854776e+18)),
    (
        "-9223372036854775808",
        Some(-9223372036854775808),
        Some(-9.223372036854776e+18),
    ),
    (
        "9223372036854775807.4",
        Some(9223372036854775807),
        Some(9.223372036854776e+18),
    ),
    ("99999999999999999999", None, Some(1e+20)),
    (
        "123456789012345678901234567890",
        None,
        Some(1.2345678901234568e+29),
    ),
    ("0.1", Some(0), Some(0.1)),
    (
        "0.12345678901234567890123",
        Some(0),
        Some(0.12345678901234568),
    ),
    (
        "1.7976931348623157e308",
        None,
        Some(1.7976931348623157e+308),
    ),
    ("1.7976931348623159e308", None, Some(f64::INFINITY)),
    ("4.9e-324", Some(0), Some(5e-324)),
    ("3.5e38", None, Some(3.5e+38)),
    ("99999.99", Some(100000), Some(99999.99)),
    ("9999999.995", Some(10000000), Some(9999999.995)),
    ("1.005", Some(1), Some(1.005)),
    ("1.015", Some(1), Some(1.015)),
    ("１２", None, None),
    ("1 2", None, None),
    ("1e1000000000000", None, Some(f64::INFINITY)),
    ("-0x10", None, None),
    ("+0x10", None, None),
    ("0X1F", Some(31), None),
    ("0x", None, None),
    ("0xg", None, None),
    ("0x1_0", Some(16), None),
    ("0x7fffffffffffffff", Some(9223372036854775807), None),
    ("0x8000000000000000", None, None),
    ("-0x8000000000000000", None, None),
    ("0B11", Some(3), None),
    ("0b", None, None),
    ("0b12", None, None),
    ("-0b11", None, None),
    ("0x1.5", None, None),
    ("0x10e1", Some(4321), None),
    ("0x00000000000000000001", Some(1), None),
    ("1_000.5", Some(1001), Some(1000.5)),
    ("1._5", None, None),
    ("1_.5", None, None),
    ("1.5_0", Some(2), Some(1.5)),
    ("1.5_", None, None),
    ("1_", None, None),
    ("1e1_0", Some(10000000000), Some(10000000000.0)),
    ("1e1.5", None, None),
    ("00.5e1", Some(5), Some(5.0)),
    ("1e-", None, None),
    ("1e+", None, None),
    ("5e-1", Some(1), Some(0.5)),
    ("4e-1", Some(0), Some(0.4)),
    ("-5e-1", Some(-1), Some(-0.5)),
    ("49e-2", Some(0), Some(0.49)),
    ("1e18", Some(1000000000000000000), Some(1e+18)),
    ("1e19", None, Some(1e+19)),
    ("9e18", Some(9000000000000000000), Some(9e+18)),
    ("0e999", Some(0), Some(0.0)),
    ("0e99999999999", None, Some(0.0)),
    ("0.0000000005e10", Some(5), Some(5.0)),
    (
        "9223372036854775807e0",
        Some(9223372036854775807),
        Some(9.223372036854776e+18),
    ),
    (
        "922337203685477580.7e1",
        Some(9223372036854775807),
        Some(9.223372036854776e+18),
    ),
    ("922337203685477580.75e1", None, Some(9.223372036854776e+18)),
    ("-.5", Some(-1), Some(-0.5)),
    ("+.5", Some(1), Some(0.5)),
    ("-.4", Some(0), Some(-0.4)),
    ("15e-1", Some(2), Some(1.5)),
    ("149e-2", Some(1), Some(1.49)),
    ("14999e-4", Some(1), Some(1.4999)),
    ("1.25e1", Some(13), Some(12.5)),
    ("1.249e1", Some(12), Some(12.49)),
    ("1.49e0", Some(1), Some(1.49)),
    ("1.45e1", Some(15), Some(14.5)),
    ("1.44999999999999999999999e1", Some(14), Some(14.5)),
    ("12345e-10", Some(0), Some(1.2345e-06)),
    (
        "123456789012345678901234567890e-20",
        None,
        Some(1234567890.1234567),
    ),
    ("0.5e0", Some(1), Some(0.5)),
    ("0.49e1", Some(5), Some(4.9)),
    ("245e-2", Some(2), Some(2.45)),
    ("250e-2", Some(3), Some(2.5)),
    ("2.5e-1", Some(0), Some(0.25)),
    ("45e-2", Some(0), Some(0.45)),
    ("1e00000000001", Some(10), Some(10.0)),
    ("1e-99999999999", None, Some(0.0)),
    ("1e2147483648", None, Some(f64::INFINITY)),
    ("2147483647.4", Some(2147483647), Some(2147483647.4)),
    ("-2147483648.4", Some(-2147483648), Some(-2147483648.4)),
    ("-2147483648.5", Some(-2147483649), Some(-2147483648.5)),
    ("9223372036854775807.5", None, Some(9.223372036854776e+18)),
    (
        "-9223372036854775808.4",
        Some(-9223372036854775808),
        Some(-9.223372036854776e+18),
    ),
    ("-9223372036854775808.5", None, Some(-9.223372036854776e+18)),
    ("92233720368547758070", None, Some(9.223372036854776e+19)),
    (
        "9223372036854775807.49999999999999999999999",
        Some(9223372036854775807),
        Some(9.223372036854776e+18),
    ),
    ("infinityx", None, None),
    ("in", None, None),
    ("na", None, None),
    (" inf ", None, Some(f64::INFINITY)),
    ("+nan", None, Some(f64::NAN)),
    ("-infinity", None, Some(f64::NEG_INFINITY)),
    ("infi", None, None),
    ("0x1p3", None, None),
    ("1d", None, None),
    ("1f", None, None),
    ("1e5 x", None, None),
    ("1 000", None, None),
    ("1..2", None, None),
    ("1.2.3", None, None),
    ("..5", None, None),
    ("-.", None, None),
    ("e5", None, None),
    (".e5", None, None),
    ("1.e2", Some(100), Some(100.0)),
    ("\u{b}12", Some(12), Some(12.0)),
    ("\u{c}12", Some(12), Some(12.0)),
    ("12\r", Some(12), Some(12.0)),
    ("\u{1f}12", None, None),
    ("12\0", None, None),
    ("\0", None, None),
    ("1\x002", None, None),
    ("é", None, None),
    ("\u{200b}1", None, None),
    ("1%", None, None),
    ("$1", None, None),
    ("1,5", None, None),
    (
        "1.7976931348623158e308",
        None,
        Some(1.7976931348623157e+308),
    ),
    ("2.4703282292062327e-324", Some(0), Some(0.0)),
    ("2.4703282292062328e-324", Some(0), Some(5e-324)),
    (
        "9007199254740993",
        Some(9007199254740993),
        Some(9007199254740992.0),
    ),
    (
        "9007199254740993.0000000000000000000000001",
        Some(9007199254740993),
        Some(9007199254740994.0),
    ),
    ("1000000000000000000000000000000e-30", None, Some(1.0)),
    (
        "0000000000000000000000000000000000000000000000000000000000007",
        Some(7),
        Some(7.0),
    ),
    (
        "1.000000000000000000000000000000000000000000000000000000000000",
        Some(1),
        Some(1.0),
    ),
    ("  ", None, None),
    ("\n", None, None),
    ("1__0.5", None, None),
    ("1_0_0", Some(100), Some(100.0)),
    ("_", None, None),
    (".5_5", Some(1), Some(0.55)),
    ("1.0e0", Some(1), Some(1.0)),
    ("0.", Some(0), Some(0.0)),
    ("0.e0", Some(0), Some(0.0)),
    ("0,", None, None),
    ("+0", Some(0), Some(0.0)),
    ("-0.0", Some(0), Some(-0.0)),
    ("-0.4", Some(0), Some(-0.4)),
    ("tru", None, None),
    ("NULL", None, None),
    ("0o17", None, None),
    ("1e5_0", None, Some(1e+50)),
];

#[test]
fn a_text_is_the_number_duckdb_casts_it_to() {
    for &(text, whole, number) in READ {
        let read = text.as_bytes();
        assert_eq!(integer(read), whole, "{text:?} as an integer");
        let found = double(read);
        let same = match (found, number) {
            (Some(found), Some(number)) => {
                found.to_bits() == number.to_bits() || found.is_nan() && number.is_nan()
            }
            (found, number) => found.is_none() && number.is_none(),
        };
        assert!(same, "{text:?} as a double: {found:?}, not {number:?}");
    }
    for bytes in [&b"\xff12"[..], b"1\xff", b"\xc3"] {
        assert_eq!((integer(bytes), double(bytes)), (None, None), "{bytes:?}");
    }
}

/// Long division gives the bits Rust's parser gives, of texts that reach each of its steps:
/// random doubles, the ties between two and just past them, subnormals, and long digits.
#[test]
fn long_division_rounds_as_rusts_parser_does() {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let check = |text: &str| {
        let written = decimal(text.as_bytes()).unwrap();
        let expected: f64 = text.parse().unwrap();
        let divided = written.divided().copysign(expected);
        assert_eq!(divided.to_bits(), expected.to_bits(), "{text}");
        let read = double(text.as_bytes()).unwrap();
        assert_eq!(read.to_bits(), expected.to_bits(), "{text}");
    };
    for text in [
        "2.4703282292062327e-324",
        "2.4703282292062328e-324",
        "2.2250738585072011e-308",
        "1.7976931348623158e308",
        "1.7976931348623159e308",
        "9007199254740993",
        "1e-400",
        "1e400",
        "0e400",
    ] {
        check(text);
    }
    for exponent in -345..=310 {
        for digits in ["1", "7", "9", "999999999999999", "1000000000000001"] {
            check(&format!("{digits}e{exponent}"));
        }
    }
    let tie = format!("9007199254740993.{}", "0".repeat(900));
    check(&tie);
    check(&format!("{tie}1"));
    for _ in 0..20_000 {
        check(&format!(
            "{}e{}",
            next() % 1_000_000,
            (next() % 640) as i64 - 330
        ));
        let value = f64::from_bits(next());
        if value.is_finite() {
            check(&format!("{value}"));
            check(&format!("{value:e}"));
        }
        // Halfway between a double and the next: 2^53 to 2^54 holds the even integers alone.
        let odd = (1 << 53) | (next() >> 11) | 1;
        check(&format!("{odd}"));
        check(&format!("{odd}.{}1", "0".repeat((next() % 40) as usize)));
        let (whole, part, exponent) = (next(), next(), (next() % 640) as i64 - 320);
        check(&format!("{whole}.{part}e{exponent}"));
    }
}

/// Every integer and half around the limits of a BIGINT rounds or is refused as its digits say.
#[test]
fn an_integer_rounds_by_its_digits_alone() {
    let wide = |tenths: i128| {
        let away = (tenths.abs() + 5) / 10 * tenths.signum();
        i64::try_from(away).ok()
    };
    for around in [
        0,
        i128::from(i64::MAX),
        i128::from(i64::MIN),
        999_999,
        -1_000_000,
    ] {
        for tenths in around * 10 - 40..=around * 10 + 40 {
            let sign = if tenths < 0 { "-" } else { "" };
            let (whole, tenth) = (tenths.abs() / 10, tenths.abs() % 10);
            // A whole part past an i64 is refused, though what it rounds to is not.
            let expected = wide(tenths);
            for text in [
                format!("{sign}{whole}.{tenth}"),
                format!("{sign}{whole}.{tenth}99"),
                format!("{sign}0.{whole:020}{tenth}e20"),
            ] {
                assert_eq!(integer(text.as_bytes()), expected, "{text}");
            }
        }
    }
}
