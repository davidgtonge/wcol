use super::*;
use crate::FoundBy;
use serde_json::json;
use wcol_iceberg::{Bounds, ColumnType, Constant};

fn column(id: i32, name: &str, column_type: ColumnType) -> Column {
    Column {
        id,
        name: name.into(),
        required: false,
        column_type,
        initial_default: None,
    }
}

/// A table of `id`, `name` and `day`, which its files call otherwise, partitioned by the last.
fn table() -> Table {
    Table {
        columns: vec![
            column(1, "id", ColumnType::Long),
            column(2, "name", ColumnType::String),
            column(3, "day", ColumnType::Date),
        ],
        physical: ["c1", "c2", "c3"].map(String::from).into(),
        found_by: FoundBy::Name,
        partitions: vec![2],
        deletion_vectors: true,
    }
}

fn add(path: &str) -> Json {
    json!({"add": {
        "path": path, "partitionValues": {"c3": "2026-01-02"}, "size": 1, "dataChange": true,
    }})
}

fn remove(path: &str) -> Json {
    json!({"remove": {"path": path, "dataChange": true}})
}

/// `action` with a deletion vector, at `offset` of its file.
fn with_vector(mut action: Json, kind: &str, offset: u64) -> Json {
    action[kind]["deletionVector"] = json!({
        "storageType": "u", "pathOrInlineDv": "^-aqEH.-t@S}K{vb[*k^", "offset": offset,
        "sizeInBytes": 40, "cardinality": 6,
    });
    action
}

fn read(commits: &[&[Json]], ranged: &[&Column]) -> Result<Vec<DataFile>, Error> {
    let commits: Vec<String> = (commits.iter())
        .map(|actions| actions.iter().map(|action| format!("{action}\n")).collect())
        .collect();
    let commits: Vec<Commit<'_>> = (0..)
        .zip(&commits)
        .map(|(version, text)| Commit {
            version,
            bytes: text.as_bytes(),
        })
        .collect();
    table().files(&commits, ranged, &mut { Room::WHOLE })
}

/// The paths of the files, and where the deletion vector of each is, if it has one.
fn live(commits: &[&[Json]]) -> Vec<(String, Option<u64>)> {
    let files = read(commits, &[]).unwrap().into_iter();
    let offset = |file: &DataFile| match file.deleted.as_ref()?.stored {
        Stored::File { offset, .. } => Some(offset),
        Stored::Log(_) => None,
    };
    files
        .map(|file| (file.path.clone(), offset(&file)))
        .collect()
}

#[test]
fn files_are_those_added_and_not_removed_since() {
    let first = [add("a%20b"), add("c"), add("d")];
    let at = |path: &str| (path.to_string(), None);
    assert_eq!(live(&[&first]), [at("a b"), at("c"), at("d")]);
    // However its path is written.
    let without = [remove("%61 b"), add("e"), remove("never")];
    assert_eq!(live(&[&first, &without]), [at("c"), at("d"), at("e")]);
    // Again, as where statistics are made anew.
    let again = [add("c"), add("a%20b")];
    assert_eq!(live(&[&first, &without, &again]).len(), 4);
    let all = [remove("c"), remove("d"), remove("a b")];
    assert_eq!(live(&[&first, &all]), []);
    assert_eq!(live(&[]), []);
}

/// A delete removes a file and adds it with a vector, in one commit, whatever comes first.
#[test]
fn a_remove_is_of_a_path_with_its_deletion_vector() {
    let commits = [
        &[add("a")][..],
        &[with_vector(add("a"), "add", 1), remove("a")],
        &[
            with_vector(remove("a"), "remove", 1),
            with_vector(add("a"), "add", 99),
        ],
    ];
    assert_eq!(live(&commits[..2]), [("a".to_string(), Some(1))]);
    assert_eq!(live(&commits), [("a".to_string(), Some(99))]);
    // Of another vector, it is not the file there is.
    let other = [with_vector(remove("a"), "remove", 2)];
    assert_eq!(
        live(&[commits[0], commits[1], &other]),
        [("a".to_string(), Some(1))]
    );
}

#[test]
fn a_file_named_twice_is_an_error_and_is_never_read_twice() {
    let first = [add("a")];
    for twice in [
        &[add("b"), add("b")][..],
        &[add("b"), add("%62")],
        &[remove("a"), remove("a")],
        &[remove("a"), add("a")],
        &[add("a"), remove("a")],
        // Both would be read, each with the rows that the other deletes.
        &[with_vector(add("a"), "add", 1)],
        &[with_vector(add("b"), "add", 1), add("b")],
    ] {
        let read = read(&[&first, twice], &[]);
        assert!(
            matches!(read, Err(Error::Malformed(_))),
            "{twice:?}: {read:?}"
        );
    }
}

#[test]
fn a_file_has_the_ranges_of_the_columns_asked_for() {
    let table = table();
    let [id, name, day] = &table.columns[..] else {
        panic!("{table:?}");
    };
    let mut action = add("p");
    action["add"]["stats"] = json!(json!({
        "numRecords": 3, "minValues": {"c1": 1, "c2": "a"}, "maxValues": {"c1": 9, "c2": "b"},
        "nullCount": {"c1": 0, "c2": 1},
    })
    .to_string());
    let ranges = |action: &Json, ranged: &[&Column]| {
        let files = read(&[std::slice::from_ref(action)], ranged).unwrap();
        files[0].ranges.clone()
    };
    let text = Bounds::Text(b"a".to_vec(), b"b".to_vec());
    let of_day = (3, Bounds::Int(20_455, 20_455));
    assert_eq!(ranges(&action, &[]), []);
    assert_eq!(ranges(&action, &[id]), [(1, Bounds::Int(1, 9))]);
    let all = [(1, Bounds::Int(1, 9)), (2, text), of_day.clone()];
    assert_eq!(ranges(&action, &[day, name, id]), all);
    // What only rules files out may be wrong, and then rules out none.
    for stats in [
        Json::Null,
        json!(""),
        json!("{"),
        json!("[]"),
        json!({"minValues": 1}),
    ] {
        action["add"]["stats"] = stats;
        assert_eq!(ranges(&action, &[id, day]), std::slice::from_ref(&of_day));
    }
}

#[test]
fn a_partitions_value_is_told_from_null_and_from_none() {
    let of = |values: Json| {
        let mut action = add("p");
        action["add"]["partitionValues"] = values;
        read(&[&[action]], &[&table().columns[2]])
    };
    let file = &of(json!({"c3": "2026-01-02"})).unwrap()[0];
    assert_eq!(file.partitioned, [(3, Constant::Int(20_455))]);
    assert_eq!(file.ranges, [(3, Bounds::Int(20_455, 20_455))]);
    for none in [Json::Null, json!("")] {
        let file = &of(json!({ "c3": none })).unwrap()[0];
        assert_eq!(file.partitioned, [(3, Constant::Null)]);
        assert!(file.ranges.is_empty());
    }
    // Taken for NULL, a value its writer left out would be a wrong answer.
    for wrong in [
        json!({}),
        json!({"day": "2026-01-02"}),
        json!({"c3": 1}),
        json!({"c3": "2026-02-30"}),
        Json::Null,
    ] {
        let read = of(wrong.clone());
        assert!(
            matches!(read, Err(Error::Malformed(_))),
            "{wrong}: {read:?}"
        );
    }
}

#[test]
fn a_vector_is_read_only_if_the_protocol_allows_one() {
    let action = with_vector(add("a"), "add", 1).to_string();
    let commits = [Commit {
        version: 0,
        bytes: action.as_bytes(),
    }];
    let read = |deletion_vectors| {
        let table = Table {
            deletion_vectors,
            ..table()
        };
        table.files(&commits, &[], &mut { Room::WHOLE })
    };
    assert_eq!(read(true).unwrap()[0].deleted.as_ref().unwrap().records, 6);
    assert!(matches!(read(false), Err(Error::Malformed(_))));
}

/// The table was partitioned by another column, and had deletion vectors, before all its files were
/// written anew.
#[test]
fn a_file_long_gone_is_not_judged_by_what_the_table_is_now() {
    let mut old = with_vector(add("old"), "add", 1);
    old["add"]["partitionValues"] = json!({"c1": "7"});
    let mut anew = with_vector(remove("old"), "remove", 1);
    anew["remove"]["partitionValues"] = json!({"c1": "7"});
    let text = |actions: &[Json]| actions.iter().map(|action| format!("{action}\n")).collect();
    let commits: [String; 2] = [text(&[old]), text(&[anew, add("new")])];
    let commits = [0, 1].map(|at| Commit {
        version: at as u64,
        bytes: commits[at].as_bytes(),
    });
    let table = Table {
        deletion_vectors: false,
        ..table()
    };
    let read = |commits| table.files(commits, &[], &mut { Room::WHOLE });
    assert_eq!(read(&commits).unwrap()[0].path, "new");
    let error = read(&commits[..1]).unwrap_err();
    assert!(error.to_string().contains("version 0, line 1: "), "{error}");
}

/// Before any vector is read, a few bytes of which may stand for billions of rows.
#[test]
fn deleted_rows_take_of_the_room_that_metadata_has() {
    let of = |records: u64| {
        let mut action = with_vector(add("a"), "add", 1);
        action["add"]["deletionVector"]["cardinality"] = records.into();
        read(&[&[action]], &[])
    };
    assert!(of(2_000_000).is_ok());
    for records in [3_000_000, u64::MAX] {
        assert!(matches!(of(records), Err(Error::Unsupported(_))));
    }
}

#[test]
fn a_damaged_action_says_where_it_is() {
    let error = read(&[&[add("a")], &[add("b"), json!({"add": {}})]], &[]).unwrap_err();
    assert!(error.to_string().contains("version 1, line 2: "), "{error}");
    let commits = [Commit {
        version: 3,
        bytes: br#"{"add":{"path":"a","partitionVal"#,
    }];
    let cut = table().files(&commits, &[], &mut { Room::WHOLE });
    assert!(matches!(cut, Err(Error::Malformed(_))), "{cut:?}");
}

/// What a file took is given back once it is gone, so a long log of a small table is read.
#[test]
fn a_long_log_takes_the_room_of_its_files_alone() {
    let path = |at: usize| format!("{at:01000}");
    let commits: Vec<Vec<Json>> = (0..10_000)
        .map(|at| match at {
            0 => vec![add(&path(0))],
            _ => vec![remove(&path(at - 1)), add(&path(at))],
        })
        .collect();
    let commits: Vec<&[Json]> = commits.iter().map(Vec::as_slice).collect();
    assert_eq!(live(&commits), [(path(9_999), None)]);
}
