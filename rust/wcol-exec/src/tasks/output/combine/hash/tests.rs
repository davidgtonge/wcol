use super::*;
use wcol_aggregate::canonical_key_hash;
use wcol_aggregate::schema::{put_key, Part};
use wcol_data::catalog::{ColumnKind, PhysicalType};
use wcol_data::{IntValues, WcolColumn};

fn catalog() -> Vec<CatalogColumn> {
    let column = |name: &str, kind, physical| CatalogColumn {
        name: name.into(),
        kind,
        physical,
        type_length: 0,
        logical: wcol_data::catalog::Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    };
    vec![
        column("i", ColumnKind::Number, PhysicalType::Int64),
        column("s", ColumnKind::Text, PhysicalType::ByteArray),
    ]
}

/// A row's hash is the one its group's key has in the aggregate's tables, packed or canonical,
/// NULLs included.
#[test]
fn a_rows_hash_is_its_groups() {
    let ints = [7i64, -3, 0, 7, 1 << 40];
    let int_present = [1u8, 1, 0, 1, 1];
    let texts = ["ab", "", "zz", "ab", "q"];
    let text_present = [1u8, 1, 1, 0, 1];
    let mut offsets = vec![0u32];
    let mut bytes = Vec::new();
    for text in texts {
        bytes.extend_from_slice(text.as_bytes());
        offsets.push(bytes.len() as u32);
    }
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I64(&ints),
            present: &int_present,
        },
        WcolColumn::Utf8 {
            column: 1,
            offsets: &offsets,
            lengths: None,
            bytes: &bytes,
            present: &text_present,
        },
    ];
    let batch = WcolBatch {
        row_count: ints.len(),
        dict_scope: 0,
        columns: &columns,
    };
    let part = |r: usize, column: u32| match column {
        0 if int_present[r] != 0 => Part::Int(ints[r]),
        1 if text_present[r] != 0 => Part::Bytes(texts[r].as_bytes()),
        _ => Part::Null,
    };
    let rows = [0u32, 1, 2, 3, 4];
    for keys in [vec![0], vec![1], vec![0, 1], vec![1, 0]] {
        let mut hashes = RowHashes::new(&keys, &catalog()).unwrap();
        let got = hashes.hash(&batch, &rows).unwrap().to_vec();
        let schema = schema(&keys, &[], &catalog()).unwrap();
        let mut canonical = vec![0; schema.max_key_bytes()];
        for (&row, &hash) in rows.iter().zip(&got) {
            let r = row as usize;
            let parts: Vec<Part> = keys.iter().map(|&c| part(r, c)).collect();
            let len = put_key(&schema, &parts, &mut canonical).unwrap();
            assert_eq!(
                hash,
                canonical_key_hash(&schema, &canonical[..len]),
                "{keys:?} {r}"
            );
        }
    }
}

/// A batch's keys are written where each starts, whatever the batch before held: a batch of
/// short texts after one of long texts hashes as it would alone.
#[test]
fn a_batch_hashes_alike_after_another() {
    let text_batch = |texts: &[&str]| {
        let mut offsets = vec![0u32];
        let mut bytes = Vec::new();
        for text in texts {
            bytes.extend_from_slice(text.as_bytes());
            offsets.push(bytes.len() as u32);
        }
        (offsets, bytes, vec![1u8; texts.len()])
    };
    let long = "x".repeat(200);
    let mut hashers = [
        RowHashes::new(&[1], &catalog()).unwrap(),
        RowHashes::new(&[1], &catalog()).unwrap(),
    ];
    let mut got = Vec::new();
    for (texts, at) in [
        (vec![long.as_str(), "a", long.as_str()], 0),
        (vec!["b", "c"], 0),
        (vec!["b", "c"], 1),
    ] {
        let hashes = &mut hashers[at];
        let (offsets, bytes, present) = text_batch(&texts);
        let columns = [WcolColumn::Utf8 {
            column: 1,
            offsets: &offsets,
            lengths: None,
            bytes: &bytes,
            present: &present,
        }];
        let batch = WcolBatch {
            row_count: texts.len(),
            dict_scope: 0,
            columns: &columns,
        };
        let rows: Vec<u32> = (0..texts.len() as u32).collect();
        got.push(hashes.hash(&batch, &rows).unwrap().to_vec());
    }
    assert_eq!(got[1], got[2]);
}
