use super::*;
use crate::program::codec::{decode_literal, push_u32, push_var, push_var_signed};
use crate::program::stream_program::decode_catalog;
use wcol_predicate::Literal;

#[test]
fn varints_round_trip_at_the_edges() {
    let mut out = Vec::new();
    let unsigned = [
        0,
        1,
        127,
        128,
        16_383,
        16_384,
        u64::from(u32::MAX),
        u64::MAX,
    ];
    let signed = [0, -1, 1, -64, 64, i64::MIN, i64::MAX];
    unsigned.iter().for_each(|v| push_var(&mut out, *v));
    signed.iter().for_each(|v| push_var_signed(&mut out, *v));
    let mut cur = Cursor::new(&out);
    assert!(unsigned.iter().all(|v| cur.var() == Ok(*v)));
    assert!(signed.iter().all(|v| cur.var_signed() == Ok(*v)));
    assert!(cur.exhausted());
    assert_eq!(Cursor::new(&[0x80]).var(), Err(Malformed::CutShort));
}

#[test]
fn a_list_count_beyond_the_input_is_rejected_before_allocating() {
    let mut wire = u32::MAX.to_le_bytes().to_vec();
    wire.extend_from_slice(&[0; 8]);
    let refused = Err(Malformed::CutShort);
    assert_eq!(Cursor::new(&wire).list(Cursor::u32), refused);
    let varint = [0xff, 0xff, 0xff, 0xff, 0x0f, 0, 0];
    assert_eq!(Cursor::new(&varint).var_list(Cursor::u32), refused);
    assert!(decode_catalog(&mut Cursor::new(&wire)).is_err());
}

#[test]
fn a_list_reads_its_items() {
    let mut wire = Vec::new();
    push_u32(&mut wire, 2);
    push_u32(&mut wire, 7);
    push_u32(&mut wire, 9);
    assert_eq!(Cursor::new(&wire).list(Cursor::u32), Ok(vec![7, 9]));
}

/// A fixed-width read of fewer bytes than its width fails and leaves them where they were.
#[test]
fn a_fixed_width_read_cut_short_takes_nothing() {
    let end = Malformed::CutShort;
    let wire = [1, 2, 3, 4, 5, 6, 7, 8, 9];
    let mut cur = Cursor::new(&wire);
    assert_eq!(cur.u64(), Ok(0x0807_0605_0403_0201));
    assert_eq!((cur.u32(), cur.rest), (Err(end), &[9][..]));
    assert_eq!((cur.u64(), cur.rest), (Err(end), &[9][..]));
    assert_eq!(take::<2>(&mut cur.rest), None);
    assert_eq!((take(&mut cur.rest), cur.rest), (Some([9]), &[][..]));
    for tag in [1, 2] {
        let mut literal = vec![tag];
        literal.extend_from_slice(&7u64.to_le_bytes());
        let whole = match tag {
            1 => Literal::Int(7),
            _ => Literal::Float(7),
        };
        assert_eq!(decode_literal(&mut Cursor::new(&literal)), Ok(whole));
        let mut cur = Cursor::new(&literal[..8]);
        assert_eq!(decode_literal(&mut cur), Err(end));
        assert_eq!(cur.rest, &literal[1..8]);
    }
}
