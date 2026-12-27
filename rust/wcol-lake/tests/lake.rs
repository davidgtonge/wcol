//! Which files a table is of, by a catalog and an S3 in this process.

mod warehouse;

use std::sync::Arc;

use warehouse::{lake, name, warehouse, TOKEN};
use wcol_data::error::ErrorClass;
use wcol_data::stop::Until;
use wcol_lake::{Lake, Snapshot};

fn snapshot(lake: &Lake, table: &str) -> Snapshot {
    let of = name(table);
    let location = lake.metadata_location(&of, &Until::Never).unwrap();
    Snapshot {
        name: "t".into(),
        of,
        location,
    }
}

/// A query names fewer files than the table has where its filter says so. No data file is read for
/// it, and what is read of the metadata is read once.
#[test]
fn names_the_files_a_query_may_need() {
    let served = Arc::new(warehouse());
    let lake = lake(&served, TOKEN);
    let events = snapshot(&lake, "events");
    let files = |sql: Option<&str>| {
        let found = lake
            .find(&events, sql.map(Into::into), &Until::Never)
            .unwrap();
        found.files.len()
    };
    assert_eq!(files(None), 3);
    let asked = served.asked.lock().unwrap().len();
    assert_eq!(files(Some("SELECT COUNT(*) FROM t WHERE id >= 300")), 1);
    assert_eq!(files(Some("SELECT COUNT(*) FROM t WHERE id > 1000")), 0);

    let read = served.asked.lock().unwrap();
    assert_eq!(read.len(), asked, "all of it was kept");
    assert!(read.iter().all(|(path, _)| !path.contains("/data/")));
}

#[test]
fn a_table_moves_to_what_the_catalog_says() {
    let served = Arc::new(warehouse());
    let lake = lake(&served, TOKEN);
    let before = snapshot(&lake, "trimmed");
    let mut tables = served.tables.lock().unwrap();
    let events = tables["db/tables/events"].clone();
    tables.insert("db/tables/trimmed".into(), events.clone());
    drop(tables);
    let now = snapshot(&lake, "trimmed");
    assert_ne!(now, before);
    assert_eq!(now.location, events);

    let gone = lake
        .metadata_location(&name("nope"), &Until::Never)
        .unwrap_err();
    assert_eq!(gone.class(), ErrorClass::BadInput);
}
