//! A catalog and an S3 of the files in a folder, as slow as asked, to measure `wcol-server`
//! against: `fake_lake FOLDER PORT LATENCY_MS CONNECTION_MIB_PER_S`. `FOLDER/db/T/` is
//! `s3://lake/db/T/`, and holds table `db.T`, whose metadata is `metadata/v1.metadata.json`.
//! The catalog is at `/catalog`, its token `a-test-token`, and any key signs.

#[path = "../../wcol-lake/tests/warehouse/server.rs"]
mod server;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::{env, fs, io, thread};

fn main() -> io::Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    let [folder, port, latency, speed] = args.as_slice() else {
        return Err(io::Error::other(
            "usage: fake_lake FOLDER PORT LATENCY_MS CONNECTION_MIB_PER_S",
        ));
    };
    let number = |text: &str| text.parse::<f64>().map_err(io::Error::other);
    let mut objects = BTreeMap::new();
    list(Path::new(folder), "s3://lake", &mut objects)?;
    let tables = objects.keys().filter_map(|path| {
        let table = path.strip_suffix("/metadata/v1.metadata.json")?;
        let name = table.strip_prefix("s3://lake/db/")?;
        Some((format!("db/tables/{name}"), path.clone()))
    });
    let lake = server::Served {
        tables: Mutex::new(tables.collect()),
        objects,
        latency: Duration::from_secs_f64(number(latency)? / 1000.0),
        // A chunk is a sixteenth of a MiB.
        per_chunk: Duration::from_secs_f64(1.0 / 16.0 / number(speed)?),
        ..server::Served::default()
    };
    println!(
        "{}",
        server::serve(Arc::new(lake), &format!("127.0.0.1:{port}"))?
    );
    loop {
        thread::park();
    }
}

/// Add the files of `folder`, which is `path`, to `objects`.
fn list(folder: &Path, path: &str, objects: &mut BTreeMap<String, PathBuf>) -> io::Result<()> {
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        let path = format!("{path}/{}", entry.file_name().to_string_lossy());
        if entry.file_type()?.is_dir() {
            list(&entry.path(), &path, objects)?;
        } else {
            objects.insert(path, entry.path());
        }
    }
    Ok(())
}
