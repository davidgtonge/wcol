//! A table PyIceberg wrote (`tests/fixtures/iceberg/make.py`): four appends, a column renamed and
//! one added, a file deleted and one written again without a row.

use std::path::PathBuf;

use serde_json::Value;
use wcol_iceberg::{manifests, Bounds, Constant, Room, Table, TableFiles};

fn read(name: &str) -> Vec<u8> {
    let fixtures = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg");
    std::fs::read(fixtures.join(name)).unwrap()
}

#[test]
fn a_table_gives_the_columns_and_live_files_pyiceberg_does() {
    let expected: Value = serde_json::from_slice(&read("expected.json")).unwrap();
    let at = |path: &str| read(expected["names"][path].as_str().unwrap());

    let mut room = Room::WHOLE;
    let table = Table::parse(&read("metadata.json"), &mut room).unwrap();
    let gzipped = Table::parse(&read("metadata.json.gz"), &mut room).unwrap();
    assert_eq!(gzipped, table);
    let columns = &table.columns;
    let names: Vec<_> = (columns.iter())
        .map(|column| (column.id, column.name.as_str()))
        .collect();
    assert_eq!(names, [(1, "id"), (2, "user_name"), (3, "country")]);

    let mut files = TableFiles::default();
    let list = at(table.manifest_list.as_ref().unwrap());
    for manifest in manifests(&table, &list, &[], &mut room).unwrap() {
        let bytes = at(&manifest.path);
        assert_eq!(manifest.length, bytes.len() as u64);
        let ranged = [&columns[0], &columns[1]];
        (files.read(&table, &manifest, &bytes, &ranged, &mut room)).unwrap();
    }
    assert_eq!(files.deletes, []);
    let mut ranges: Vec<_> = files.data.iter().flat_map(|file| &file.ranges).collect();
    ranges.sort_by_key(|range| format!("{range:?}"));
    let ids = |least, most| (1, Bounds::Int(least, most));
    let names = (2, Bounds::Text(b"user0".into(), b"user4".into()));
    assert_eq!(
        ranges,
        [
            &ids(100, 199),
            &ids(200, 299),
            &ids(300, 399),
            &names,
            &names,
            &names
        ]
    );
    let mut data: Vec<_> = files.data.iter().map(|file| file.path.as_str()).collect();
    data.sort_unstable();
    let named = expected["files"].as_array().unwrap().iter();
    let named: Vec<_> = named.map(|file| file[0].as_str().unwrap()).collect();
    assert_eq!(data, named);
}

/// A table partitioned by day and country, a manifest for each day, whose files have no bounds.
#[test]
fn partitions_bound_the_columns_of_manifests_and_files() {
    let expected: Value = serde_json::from_slice(&read("expected.json")).unwrap();
    let at = |path: &str| read(expected["names"][path].as_str().unwrap());
    let mut room = Room::WHOLE;
    let table = Table::parse(&read("partitioned/metadata.json"), &mut room).unwrap();
    let columns = &table.columns;
    let ranged: Vec<_> = columns.iter().collect();
    let list = at(table.manifest_list.as_ref().unwrap());
    let day = |day: i64| {
        let start = day * 86_400_000_000;
        (2, Bounds::Int(start, start + 86_400_000_000 - 1))
    };
    let countries = |least: &str, most: &str| (3, Bounds::Text(least.into(), most.into()));
    let mut days = Vec::new();
    for manifest in manifests(&table, &list, &ranged, &mut room).unwrap() {
        let mut files = TableFiles::default();
        let bytes = at(&manifest.path);
        (files.read(&table, &manifest, &bytes, &ranged, &mut room)).unwrap();
        let of_day = manifest.ranges[0].clone();
        assert_eq!(manifest.ranges[1], countries("DE", "GB"));
        for (file, country) in files.data.iter().zip(["GB", "DE"]) {
            assert_eq!(file.ranges, [of_day.clone(), countries(country, country)]);
            // The day is computed from its column, so says no value of it.
            assert_eq!(file.partitioned, [(3, Constant::Bytes(country.into()))]);
        }
        assert_eq!(files.data.len(), 2);
        days.push(of_day);
    }
    // 2026-03-03 and before.
    assert_eq!(days, [day(20515), day(20514), day(20513)]);
}
