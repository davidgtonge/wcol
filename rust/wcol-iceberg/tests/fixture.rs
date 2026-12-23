//! A table PyIceberg wrote (`tests/fixtures/iceberg/make.py`): four appends, a column renamed and
//! one added, a file deleted and one written again without a row.

use std::path::PathBuf;

use serde_json::Value;
use wcol_iceberg::{columns, manifests, Table, TableFiles};

fn read(name: &str) -> Vec<u8> {
    let fixtures = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg");
    std::fs::read(fixtures.join(name)).unwrap()
}

#[test]
fn a_table_gives_the_columns_and_live_files_pyiceberg_does() {
    let expected: Value = serde_json::from_slice(&read("expected.json")).unwrap();
    let at = |path: &str| read(expected["names"][path].as_str().unwrap());

    let table = Table::parse(&read("metadata.json")).unwrap();
    assert_eq!(Table::parse(&read("metadata.json.gz")).unwrap(), table);
    let columns = columns(&table.schema).unwrap();
    let columns: Vec<_> = (columns.iter())
        .map(|column| (column.id, column.name.as_str()))
        .collect();
    assert_eq!(columns, [(1, "id"), (2, "user_name"), (3, "country")]);

    let mut files = TableFiles::default();
    for manifest in manifests(&at(&table.manifest_list.unwrap())).unwrap() {
        let bytes = at(&manifest.path);
        assert_eq!(manifest.length, bytes.len() as u64);
        files.read(&manifest, &bytes).unwrap();
    }
    assert_eq!(files.deletes, []);
    let mut data: Vec<_> = (files.data.iter())
        .map(|file| serde_json::json!([file.path, file.length, file.records]))
        .collect();
    data.sort_by_key(|file| file[0].to_string());
    assert_eq!(Value::from(data), expected["files"]);
}
