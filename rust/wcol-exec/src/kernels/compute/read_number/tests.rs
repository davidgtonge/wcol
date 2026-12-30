use wcol_data::{DictEntries, DictRef, WcolBatch, WcolColumn};

use super::*;

const TEXTS: [&str; 6] = ["12", " 2.5 ", "x", "", "3000000000", "inf"];

/// `f` of column 0 holding `texts` as plain rows, as rows with lengths, and as a dictionary's
/// ids: NULL where `present` says so.
fn each_layout(texts: &[&[u8]], present: &[u8], mut f: impl FnMut(WcolColumn<'_>)) {
    let bytes = texts.concat();
    let mut offsets = vec![0u32];
    offsets.extend(texts.iter().scan(0u32, |end, text| {
        *end += text.len() as u32;
        Some(*end)
    }));
    let lengths: Vec<u32> = texts.iter().map(|text| text.len() as u32).collect();
    let lent = (&offsets[..texts.len()], Some(&lengths[..]));
    for (offsets, lengths) in [(&offsets[..], None), lent] {
        f(WcolColumn::Utf8 {
            column: 0,
            offsets,
            lengths,
            bytes: &bytes,
            present,
        });
    }
    let dictionary = DictEntries::byte_arrays(texts);
    let ids: Vec<u32> = (0..texts.len() as u32).collect();
    f(WcolColumn::DictId {
        column: 0,
        ids: &ids,
        present,
        dictionary: DictRef::Shared(&dictionary),
    });
}

/// Column 0 cast to `to` over its kept rows: each as an integer, or a double's bits.
fn cast(
    to: CastTo,
    input: WcolColumn<'_>,
    rows: usize,
    selected: Option<&[u32]>,
) -> WcolResult<Vec<Option<i64>>> {
    let mut read = ReadNumber::new(to, Some("t".into()), rows)?;
    let mut present = vec![1; rows];
    let columns = [input];
    let batch = WcolBatch::new(rows, 0, &columns).unwrap();
    read.compute(9, input, &batch, selected, &mut present)?;
    let bits: Vec<i64> = match read.view(9, rows, &present) {
        WcolColumn::I64 {
            values: IntValues::I64(values),
            ..
        } => values.to_vec(),
        WcolColumn::F64 {
            values: FloatValues::F64(values),
            ..
        } => values.iter().map(|value| value.to_bits() as i64).collect(),
        other => panic!("{other:?}"),
    };
    let valued = |(bits, &present)| (present != 0).then_some(bits);
    Ok(bits.into_iter().zip(&present).map(valued).collect())
}

#[test]
fn a_text_that_is_no_number_is_null_to_try_cast_in_each_layout() {
    let texts = TEXTS.map(str::as_bytes);
    let bits = |value: f64| Some(value.to_bits() as i64);
    each_layout(&texts, &[1; 6], |input| {
        let tried = |to| cast(to, input, 6, None).unwrap();
        assert_eq!(
            tried(CastTo::TryInt32),
            [Some(12), Some(3), None, None, None, None]
        );
        assert_eq!(
            tried(CastTo::TryInt64),
            [Some(12), Some(3), None, None, Some(3_000_000_000), None]
        );
        let infinity = bits(f64::INFINITY);
        assert_eq!(
            tried(CastTo::TryFloat),
            [bits(12.0), bits(2.5), None, None, bits(3e9), infinity]
        );
    });
}

/// A row the filter drops, a NULL one's text and a dictionary entry no kept row has are no
/// failure; the first kept row's that is one is quoted.
#[test]
fn a_cast_fails_on_a_kept_row_alone() {
    let texts = TEXTS.map(str::as_bytes);
    each_layout(&texts, &[1, 1, 0, 1, 1, 1], |input| {
        let kept = cast(CastTo::Int32, input, 6, Some(&[0b000111])).unwrap();
        assert_eq!(kept[..3], [Some(12), Some(3), None]);
        let error = cast(CastTo::Int32, input, 6, Some(&[0b110111])).unwrap_err();
        assert_eq!(error.class(), ErrorClass::BadInput);
        let why = "cannot cast '3000000000' in column \"t\" to INTEGER";
        assert!(error.as_str().contains(why), "{error}");
    });
}

#[test]
fn an_error_quotes_a_text_cut_short_and_bytes_that_are_no_text() {
    let long = "é".repeat(41);
    for (text, quoted) in [
        (long.as_bytes(), format!("'{}…'", "é".repeat(40))),
        (&b"1\xff"[..], "'1\u{fffd}'".to_string()),
    ] {
        each_layout(&[text], &[1], |input| {
            let error = cast(CastTo::Float, input, 1, None).unwrap_err();
            let why = format!("cannot cast {quoted} in column \"t\" to DOUBLE");
            assert!(error.as_str().contains(&why), "{error}");
        });
    }
}
