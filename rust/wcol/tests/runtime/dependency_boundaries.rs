//! I-07: `stream/` must not depend on `exec/` or `formats/`.

use std::fs;
use std::path::PathBuf;

#[test]
fn stream_module_has_no_exec_or_formats_imports() {
    let stream_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../wcol-engine/src/stream");
    let mut violations = Vec::new();
    for entry in fs::read_dir(&stream_dir).expect("stream dir") {
        let entry = entry.expect("dir entry");
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("rs") {
            continue;
        }
        let name = path.file_name().unwrap().to_string_lossy();
        let text = fs::read_to_string(&path).expect("read stream source");
        for (line_no, line) in text.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.starts_with("//") || trimmed.starts_with("///") || trimmed.starts_with("//!")
            {
                continue;
            }
            if line.contains("crate::exec::") || line.contains("crate::formats::") {
                violations.push(format!("{}:{}: {}", name, line_no + 1, trimmed));
            }
        }
    }
    assert!(
        violations.is_empty(),
        "I-07 stream layer must not import exec/ or formats/:\n{}",
        violations.join("\n")
    );
}

/// `wcol-engine-v2` reaches the engine only through `wcol_engine::for_v2`, so its coupling to
/// the old host is one file to read, and cut-over can delete the old host without touching it.
#[test]
fn engine_v2_reaches_the_engine_only_through_for_v2() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../wcol-engine-v2/src");
    let mut violations = Vec::new();
    let mut dirs = vec![root];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(&dir).expect("engine-v2 dir") {
            let path = entry.expect("dir entry").path();
            if path.is_dir() {
                dirs.push(path);
                continue;
            }
            if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            let text = fs::read_to_string(&path).expect("read engine-v2 source");
            for (line_no, line) in text.lines().enumerate() {
                let code = line.split("//").next().unwrap_or("");
                let outside = code
                    .match_indices("wcol_engine::")
                    .any(|(at, _)| !code[at..].starts_with("wcol_engine::for_v2::"));
                if outside {
                    violations.push(format!(
                        "{}:{}: {}",
                        path.display(),
                        line_no + 1,
                        line.trim()
                    ));
                }
            }
        }
    }
    assert!(
        violations.is_empty(),
        "wcol-engine-v2 must use the engine only through wcol_engine::for_v2:\n{}",
        violations.join("\n")
    );
}
