//! A table's log takes no more memory than its limit, whatever is in it: logs of each shape that
//! takes the most for its bytes, longer and longer until one is refused.

#[path = "../../wcol/tests/common/counting.rs"]
mod counting;

use counting::peak_of;
use serde_json::json;
use wcol_delta::{Commit, Error, Table};
use wcol_iceberg::Room;

/// The first commit's protocol, and its metadata with the schema `schema`.
fn first(schema: &str) -> String {
    let protocol =
        json!({"protocol": {"minReaderVersion": 3, "readerFeatures": ["deletionVectors"]}});
    let metadata = json!({"metaData": {
        "format": {"provider": "parquet"}, "schemaString": schema, "partitionColumns": [],
    }});
    format!("{protocol}\n{metadata}\n")
}

fn schema(columns: usize) -> String {
    let field = |at| json!({"name": format!("c{at}"), "type": "string", "nullable": true});
    let fields: Vec<_> = (0..columns).map(field).collect();
    json!({"type": "struct", "fields": fields}).to_string()
}

/// Read the table of one commit, its first lines `first`.
fn read(first: &str, rest: &str) -> Result<(), Error> {
    let bytes = [first, rest].concat();
    let commits = [Commit {
        version: 0,
        bytes: bytes.as_bytes(),
    }];
    let mut room = Room::WHOLE;
    let table = Table::read(&commits, &mut room)?;
    let ranged: Vec<_> = table.columns.iter().take(8).collect();
    table.files(&commits, &ranged, &mut room).map(drop)
}

/// Read logs of `make`, each twice as long as the one before, until one is refused.
#[track_caller]
fn refused_in_time(what: &str, make: impl Fn(usize) -> (String, String)) {
    let mut size = 1000;
    loop {
        let (first, rest) = make(size);
        let bytes = first.len() + rest.len();
        assert!(bytes < 128 << 20, "{what}: not refused");
        let (read, peak) = peak_of(|| read(&first, &rest));
        // The commit is put together as it is read, here alone.
        let peak = peak.saturating_sub(bytes);
        assert!(
            peak <= Room::MAX_BYTES as usize,
            "{what}: {peak} bytes for {bytes}"
        );
        match read {
            Err(Error::Unsupported(_)) => return,
            read => read.unwrap_or_else(|err| panic!("{what}: {err}")),
        }
        size *= 2;
    }
}

#[test]
fn a_log_takes_no_more_memory_than_its_limit() {
    refused_in_time("columns", |size| (first(&schema(size)), String::new()));
    let of_8 = || first(&schema(8));
    let lines = |size, path: &str| {
        let line = |at| format!("{{\"add\":{{\"path\":\"{at}{path}\"}}}}\n");
        (0..size).map(line).collect::<String>()
    };
    for path in ["", &"p".repeat(1000)] {
        refused_in_time("adds", |size| (of_8(), lines(size, path)));
    }
    refused_in_time("removes", |size| {
        (
            of_8(),
            lines(size, &"p".repeat(100)).replace("add", "remove"),
        )
    });
    let statistics = || {
        let values: serde_json::Map<_, _> =
            (0..8).map(|at| (format!("c{at}"), json!("x"))).collect();
        json!({"minValues": values, "maxValues": values}).to_string()
    };
    let add = |at| json!({"add": {"path": format!("{at}"), "stats": statistics()}});
    refused_in_time("statistics", |size| {
        (
            of_8(),
            (0..size).map(|at| format!("{}\n", add(at))).collect(),
        )
    });
    let z85 = |size: usize| {
        let vector = json!({
            "storageType": "i", "pathOrInlineDv": "0".repeat(5 * size), "sizeInBytes": 4 * size,
            "cardinality": 1,
        });
        json!({"add": {"path": "p", "deletionVector": vector}}).to_string()
    };
    refused_in_time("a deletion vector", |size| (of_8(), z85(size)));
    for item in ["[0]", r#"{"":0}"#, r#"{"a":{"b":[1]}}"#] {
        let list = |size| {
            format!(
                "{{\"commitInfo\":{{\"x\":[{}]}}}}",
                vec![item; size].join(",")
            )
        };
        refused_in_time(item, |size| (of_8(), list(size)));
    }
}
