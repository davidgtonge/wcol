use super::*;
use wcol_aggregate::canonical_key_hash;
use wcol_aggregate::combine::{Combiner, Route};
use wcol_aggregate::schema::{put_key, Part};
use wcol_data::catalog::ColumnKind;
use wcol_data::{IntValues, WcolColumn};

use crate::tasks::reduce::{combiner_config, frame_bytes};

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
        column("i", ColumnKind::Number, 2),
        column("s", ColumnKind::Text, 6),
    ]
}

/// A row's hash is the one its group's key has in the aggregate's tables, packed or canonical,
/// NULLs included, and it routes to the partition the aggregate's exchange sends the group to.
#[test]
fn a_rows_hash_and_partition_are_its_groups() {
    let ints = [7i64, -3, 0, 7, 1 << 40];
    let int_nulls = [1u8, 1, 0, 1, 1];
    let texts = ["ab", "", "zz", "ab", "q"];
    let text_nulls = [1u8, 1, 1, 0, 1];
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
            nulls: &int_nulls,
        },
        WcolColumn::Utf8 {
            column: 1,
            offsets: &offsets,
            lengths: None,
            bytes: &bytes,
            nulls: &text_nulls,
        },
    ];
    let batch = WcolBatch {
        row_count: ints.len(),
        dict_scope: 0,
        columns: &columns,
    };
    let part = |r: usize, column: u32| match column {
        0 if int_nulls[r] != 0 => Part::Int(ints[r]),
        1 if text_nulls[r] != 0 => Part::Bytes(texts[r].as_bytes()),
        _ => Part::Null,
    };
    let rows = [0u32, 1, 2, 3, 4];
    for keys in [vec![0], vec![1], vec![0, 1], vec![1, 0]] {
        let mut hashes = RowHashes::new(&keys, &catalog()).unwrap();
        let got = hashes.hash(&batch, &rows).unwrap().to_vec();
        let schema = schema(&keys, &[], &catalog()).unwrap();
        let config = combiner_config(schema.clone(), 1 << 20, 8, Route::Key, frame_bytes(1 << 16));
        let combiner = Combiner::new(config.unwrap()).unwrap();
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
            // The key as the combiner's table stores it: packed, or canonical.
            let stored = match schema.string_keys() {
                0 => {
                    let len = schema.min_stored_key_bytes();
                    &hashes.keys[r * len..][..len]
                }
                _ => &canonical[..len],
            };
            assert_eq!(route(hash, 8), combiner.partition(stored), "{keys:?} {r}");
        }
    }
}
