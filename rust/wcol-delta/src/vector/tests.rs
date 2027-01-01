use super::*;
use serde_json::json;
use wcol_iceberg::bitmap_rows;

fn read(vector: Json) -> Result<DeletionVector, Error> {
    DeletionVector::of(&vector)
}

/// The protocol's own example of a vector in a file.
#[test]
fn a_vector_in_a_file_is_named_by_its_uuid() {
    let vector = |at: &str| {
        json!({
            "storageType": "u", "pathOrInlineDv": at, "offset": 4, "sizeInBytes": 40,
            "cardinality": 6,
        })
    };
    let of = |path: &str| {
        Ok(DeletionVector {
            records: 6,
            stored: Stored::File {
                path: path.into(),
                offset: 4,
                length: 48,
            },
        })
    };
    let uuid = "^-aqEH.-t@S}K{vb[*k^";
    let name = "deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin";
    assert_eq!(read(vector(uuid)), of(name));
    assert_eq!(
        read(vector(&format!("ab{uuid}"))),
        of(&format!("ab/{name}"))
    );
    for wrong in [
        "",
        &uuid[1..],
        &format!("../{uuid}"),
        &format!("/{uuid}"),
        &format!("é{}", &uuid[1..]),
        "~-aqEH.-t@S}K{vb[*k^",
        "#####EH.-t@S}K{vb[*k",
    ] {
        let read = read(vector(wrong));
        assert!(
            matches!(read, Err(Error::Malformed(_))),
            "{wrong}: {read:?}"
        );
    }
}

/// The magic and the bitmap of rows 3, 4, 7, 11, 18 and 29, in 44 bytes.
const INLINE: &str = "^Bg9^0rr910000000000iXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L";

fn inline_of(at: &str, size: u64) -> Json {
    json!({"storageType": "i", "pathOrInlineDv": at, "sizeInBytes": size, "cardinality": 6})
}

#[test]
fn a_vector_in_the_log_is_its_rows() {
    let vector = read(inline_of(INLINE, 44)).unwrap();
    let Stored::Log(bitmap) = &vector.stored else {
        panic!("{vector:?}");
    };
    let rows = bitmap_rows(bitmap, vector.records);
    assert_eq!(rows, Ok(vec![3, 4, 7, 11, 18, 29]));
    for (at, size) in [
        (INLINE, 40),
        (INLINE, 48),
        (INLINE, u64::MAX),
        (&INLINE[..INLINE.len() - 1], 44),
        ("", 1),
    ] {
        let read = read(inline_of(at, size));
        assert!(
            matches!(read, Err(Error::Malformed(_))),
            "{at} {size}: {read:?}"
        );
    }
}

/// Filled up to 4 bytes, as Z85 needs.
#[test]
fn a_vector_in_the_log_ends_where_it_says() {
    for (size, bytes) in [(4, &[0x86, 0x4f, 0xd2, 0x6f][..]), (1, &[0x86])] {
        let vector = read(inline_of("Hello", size)).unwrap();
        assert_eq!(vector.stored, Stored::Log(bytes.to_vec()));
    }
}

#[test]
fn a_vector_that_cannot_be_found_is_an_error() {
    let vector = |kind: &str, offset: Json, size: Json, cardinality: Json| {
        let at = match kind {
            "i" => INLINE,
            _ => "^-aqEH.-t@S}K{vb[*k^",
        };
        read(json!({
            "storageType": kind, "pathOrInlineDv": at, "offset": offset, "sizeInBytes": size,
            "cardinality": cardinality,
        }))
    };
    assert!(vector("u", json!(1), json!(40), json!(6)).is_ok());
    for wrong in [
        vector("u", Json::Null, json!(40), json!(6)),
        vector("u", json!(-1), json!(40), json!(6)),
        vector("u", json!(1), json!(u64::MAX), json!(6)),
        vector("u", json!(u64::MAX - 20), json!(40), json!(6)),
        vector("u", json!(1), json!(40), Json::Null),
        vector("i", json!(1), json!(40), json!(6)),
        vector("", json!(1), Json::Null, json!(6)),
    ] {
        assert!(matches!(wrong, Err(Error::Malformed(_))), "{wrong:?}");
    }
    for refused in [
        vector("p", json!(1), json!(40), json!(6)),
        vector("x", json!(1), json!(40), json!(6)),
    ] {
        assert!(matches!(refused, Err(Error::Unsupported(_))), "{refused:?}");
    }
}
