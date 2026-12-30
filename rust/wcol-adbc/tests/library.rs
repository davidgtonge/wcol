//! The library itself, loaded from disk and unloaded, as a client in Rust does with it.

use std::path::PathBuf;
use std::thread;

use adbc_core::options::{AdbcVersion, OptionDatabase};
use adbc_core::{Connection, Database, Driver, Statement};
use adbc_driver_manager::ManagedDriver;
use arrow_array::RecordBatchReader;

/// Load the library, ask it a query and unload it.
fn ask_and_unload(library: &PathBuf) {
    let data = concat!(env!("CARGO_MANIFEST_DIR"), "/../../data");
    let mut driver =
        ManagedDriver::load_dynamic_from_filename(library, None, AdbcVersion::V110).unwrap();
    let database = driver
        .new_database_with_opts([(OptionDatabase::Uri, data.into())])
        .unwrap();
    let mut connection = database.new_connection().unwrap();
    let mut statement = connection.new_statement().unwrap();
    let sql =
        "SELECT URL, COUNT(*) AS c FROM hits_subset_500k GROUP BY URL ORDER BY c DESC LIMIT 3";
    statement.set_sql_query(sql).unwrap();
    let answer = statement.execute().unwrap();
    assert_eq!(answer.schema().field(1).name(), "c");
    assert_eq!(
        answer.map(|batch| batch.unwrap().num_rows()).sum::<usize>(),
        3
    );
}

/// What the library leaves to a thread's end, such as its allocator's part of it, must not be
/// gone by then: on the thread that loaded it, and on others.
#[test]
#[ignore = "it needs the release library, which `adbc.yml` builds and names in LIBRARY"]
fn a_client_may_unload_it_and_load_it_again() {
    let library = PathBuf::from(std::env::var_os("LIBRARY").expect("LIBRARY"));
    for _ in 0..3 {
        ask_and_unload(&library);
        let library = library.clone();
        thread::spawn(move || ask_and_unload(&library))
            .join()
            .unwrap();
    }
}
