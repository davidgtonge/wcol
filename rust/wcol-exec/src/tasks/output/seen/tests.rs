use wcol_predicate::Bits;

use super::*;
use crate::program::native::NativeHost;

const LEAST: i64 = -40;

fn of(span: u64, most: u64) -> BitsOf {
    BitsOf {
        least: LEAST,
        span,
        most,
        host: NativeHost::HERE.unwrap(),
    }
}

/// `values`, NULL where `None`, as a batch of column 7 given to `add`.
fn add(seen: &mut Seen, values: &[Option<i64>], selected: Option<&[u32]>) -> WcolResult<()> {
    let present: Vec<u8> = values.iter().map(|one| u8::from(one.is_some())).collect();
    let values: Vec<i64> = values.iter().map(|one| one.unwrap_or(1 << 40)).collect();
    let column = WcolColumn::I64 {
        column: 7,
        values: IntValues::I64(&values),
        present: &present,
    };
    seen.add(&WcolBatch::new(values.len(), 0, &[column])?, selected)
}

/// The rows it ends with.
fn rows(seen: &Seen) -> Vec<Option<i64>> {
    let mut rows = Vec::new();
    seen.each_batch(|batch| {
        assert_eq!(batch.columns[0].column(), 7);
        batch.columns[0].each_int(batch.row_count, None, |_, row| rows.push(row))
    })
    .unwrap();
    rows
}

fn joined(span: u64, rows: &[Option<i64>]) -> Bits {
    let words = (rows.iter().flatten()).map(|row| ((row >> 32) as u32, *row as u32));
    Bits::joined(LEAST, span, words).unwrap()
}

/// Each integer once, whichever rows and tasks have it, and none that no row kept has.
#[test]
fn integers_go_as_bits_and_join_again() {
    let (first, last) = (LEAST, LEAST + 99);
    let [mut one, mut other] = [(); 2].map(|()| Seen::new(of(100, 9), &[7]).unwrap());
    add(&mut one, &[Some(first), Some(3), Some(3), Some(5)], None).unwrap();
    add(&mut one, &[Some(4), Some(last)], Some(&[0b10])).unwrap();
    add(&mut other, &[Some(3), Some(-9)], None).unwrap();
    let sent = [rows(&one), rows(&other)].concat();
    assert!(sent.len() < 8 && !sent.contains(&None), "{sent:?}");
    let numbers = [first, -9, 3, 5, last];
    let expected = Bits::of(numbers.into_iter(), 1 << 10).unwrap();
    let joined = joined(100, &sent);
    assert_eq!(joined.count(), 5);
    assert!(numbers
        .iter()
        .all(|&number| joined.count_within(number, number) == 1));
    assert_eq!(joined, expected);
}

#[test]
fn a_null_is_told_once_and_only_where_a_kept_row_has_it() {
    let mut seen = Seen::new(of(100, 9), &[7]).unwrap();
    add(&mut seen, &[Some(1), None], Some(&[0b01])).unwrap();
    assert!(!rows(&seen).contains(&None));
    add(&mut seen, &[None, None], None).unwrap();
    assert_eq!(rows(&seen).iter().filter(|row| row.is_none()).count(), 1);
}

#[test]
fn it_is_past_use_by_the_integers_it_has_not_the_rows() {
    let mut seen = Seen::new(of(100, 2), &[7]).unwrap();
    add(&mut seen, &[Some(1), Some(1), Some(2), Some(2)], None).unwrap();
    assert!(!seen.is_past_use());
    add(&mut seen, &[Some(3)], None).unwrap();
    assert!(seen.is_past_use());
}

/// Statistics that leave out an integer fail the query, which would lose it.
#[test]
fn an_integer_outside_the_span_fails() {
    for value in [LEAST - 1, LEAST + 128, i64::MIN, i64::MAX] {
        let mut seen = Seen::new(of(100, 9), &[7]).unwrap();
        assert!(add(&mut seen, &[Some(value)], None).is_err(), "{value}");
    }
}
