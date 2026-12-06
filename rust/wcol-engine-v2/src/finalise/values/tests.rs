use std::cmp::Ordering;

use wcol_reducer_v2::schema::Part;

use super::cmp_key;

#[test]
fn keys_order_null_first_then_by_value_part_by_part() {
    let sorted = [
        vec![Part::Null, Part::Bytes(b"b")],
        vec![Part::Int(-3), Part::Null],
        vec![Part::Int(-3), Part::Bytes(b"a")],
        vec![Part::Int(-3), Part::Bytes(b"ab")],
        vec![Part::Int(2), Part::Null],
    ];
    for (i, a) in sorted.iter().enumerate() {
        for (j, b) in sorted.iter().enumerate() {
            assert_eq!(cmp_key(a, b), i.cmp(&j), "{a:?} {b:?}");
        }
    }
    let floats = [-2.5, -0.0_f64.abs(), 1.0, f64::INFINITY];
    for pair in floats.windows(2) {
        let (a, b) = ([Part::Float(pair[0])], [Part::Float(pair[1])]);
        assert_eq!(cmp_key(&a, &b), Ordering::Less);
    }
}
