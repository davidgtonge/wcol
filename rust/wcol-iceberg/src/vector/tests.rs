use super::*;

/// The reference: pyroaring's bytes of a list, a run, bits, and a row past the first 2^32
/// (`tests/fixtures/iceberg/make.py`).
const VECTOR: &[u8] = include_bytes!("../../../../tests/fixtures/iceberg/vector.bin");

fn rows() -> Vec<u64> {
    let bits = (131_072..141_072).step_by(2);
    let listed = [5, 100].into_iter().chain(65_536..66_000).chain(bits);
    listed.chain([(1 << 32) + 7]).collect()
}

/// `bitmap` as a blob, with the length and checksum it should have.
fn blob(bitmap: &[u8]) -> Vec<u8> {
    let body = [&MAGIC[..], bitmap].concat();
    let length = (body.len() as u32).to_be_bytes();
    [&length[..], &body, &crc32(&body).to_be_bytes()].concat()
}

#[test]
fn every_kind_of_container_is_read() {
    assert_eq!(vector_rows(VECTOR, rows().len() as u64), Ok(rows()));
    assert_eq!(vector_rows(&blob(&0u64.to_le_bytes()), 0), Ok(Vec::new()));
}

#[test]
fn a_vector_of_other_rows_than_counted_is_refused() {
    let counted = rows().len() as u64;
    for records in [0, counted - 1, counted + 1] {
        assert_eq!(vector_rows(VECTOR, records), Err(Rows::MISCOUNTED));
    }
}

#[test]
fn damage_is_an_error() {
    let records = rows().len() as u64;
    for len in 0..VECTOR.len() {
        assert!(vector_rows(&VECTOR[..len], records).is_err(), "{len} bytes");
    }
    for at in 0..VECTOR.len() {
        let mut damaged = VECTOR.to_vec();
        damaged[at] ^= 0x10;
        assert!(vector_rows(&damaged, records).is_err(), "byte {at}");
    }
    // Under a checksum that holds, no byte makes it panic.
    let bitmap = &VECTOR[8..VECTOR.len() - 4];
    for at in 0..bitmap.len().min(200) {
        for value in [0, 1, 0x7f, 0xff] {
            let mut damaged = bitmap.to_vec();
            damaged[at] = value;
            let _ = vector_rows(&blob(&damaged), records);
        }
    }
}
