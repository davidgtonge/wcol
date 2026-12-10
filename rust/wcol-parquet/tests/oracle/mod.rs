//! What the scanner is checked against: columns of logical values (dictionary ids resolved),
//! compared row by row with what a test wrote, and whole-file decodes against DuckDB's cached
//! answers and recorded digests ([`Goldens`]).

pub mod planned;

use std::collections::HashSet;

/// A column's logical values. A NULL row holds zero, or an empty string.
#[derive(Debug, PartialEq)]
pub enum Values {
    Int(Vec<i64>),
    Float(Vec<f64>),
    Bytes { offsets: Vec<u32>, bytes: Vec<u8> },
}

#[derive(Debug, PartialEq)]
pub struct Column {
    pub name: String,
    pub values: Values,
    pub present: Vec<bool>,
}

/// The first row where `ours` and `want` differ, if any. Floats compare by bits.
pub fn first_difference(ours: &Column, want: &Column) -> Option<String> {
    let rows = ours.present.len().max(want.present.len());
    (0..rows).find_map(|row| {
        let ours = (ours.present.get(row), value(&ours.values, row));
        let want = (want.present.get(row), value(&want.values, row));
        (ours != want).then(|| format!("row {row}: ours {ours:?}, want {want:?}"))
    })
}

/// Row `row`'s value, comparable: floats by their bits.
pub fn value(values: &Values, row: usize) -> Option<String> {
    Some(match values {
        Values::Int(v) => v.get(row)?.to_string(),
        Values::Float(v) => format!("{:x}", v.get(row)?.to_bits()),
        Values::Bytes { offsets, bytes } => {
            let (start, end) = (*offsets.get(row)?, *offsets.get(row + 1)?);
            format!("{:?}", &bytes[start as usize..end as usize])
        }
    })
}

/// The fingerprint DuckDB's cached answers hold for a column (see `duckdb_answers.py`): its
/// non-NULL count, then an integer column's sum and XOR, a byte column's total length and
/// distinct values, or a float column's minimum and maximum.
pub fn fingerprint(column: &Column) -> String {
    let count = column.present.iter().filter(|&&p| p).count();
    match &column.values {
        Values::Int(v) => {
            let sum: i128 = v.iter().map(|&x| i128::from(x)).sum();
            let xor = v.iter().fold(0i64, |a, &x| a ^ x);
            format!("{}|int|{count}|{sum}|{xor}", column.name)
        }
        Values::Bytes { offsets, bytes } => {
            let strings = offsets.windows(2).zip(&column.present);
            let distinct: HashSet<&[u8]> = strings
                .filter(|(_, &p)| p)
                .map(|(w, _)| &bytes[w[0] as usize..w[1] as usize])
                .collect();
            format!(
                "{}|bytes|{count}|{}|{}",
                column.name,
                bytes.len(),
                distinct.len()
            )
        }
        Values::Float(v) => {
            let present = v
                .iter()
                .zip(&column.present)
                .filter(|(_, &p)| p)
                .map(|(&x, _)| x);
            let (min, max) = present.fold((None::<f64>, None::<f64>), |(lo, hi), x| {
                (
                    Some(lo.map_or(x, |l| l.min(x))),
                    Some(hi.map_or(x, |h| h.max(x))),
                )
            });
            let show = |x: Option<f64>| x.map_or(String::new(), |x| format!("{x:?}"));
            format!("{}|float|{count}|{}|{}", column.name, show(min), show(max))
        }
    }
}

/// A file's goldens, which the scanner's whole-file decodes are checked against column by
/// column: DuckDB's fingerprints (`answers/`, see `duckdb_answers.py`), and a digest of every row
/// (`digests/`). The digests were recorded from the scanner where it matched the old engine's
/// row for row; `WCOL_UPDATE_GOLDEN=1` records them again from the scanner.
pub struct Goldens {
    stem: String,
    answers: Vec<String>,
    digests: Vec<String>,
    recorded: Option<Vec<String>>,
}

impl Goldens {
    pub fn of(path: &std::path::Path) -> Self {
        let stem = path.file_stem().unwrap().to_str().unwrap().to_string();
        let lines = |dir: &str| -> Vec<String> {
            std::fs::read_to_string(golden_path(dir, &stem))
                .map(|text| {
                    let lines = text.lines().filter(|line| !line.starts_with('#'));
                    lines.map(str::to_string).collect()
                })
                .unwrap_or_default()
        };
        let recording = std::env::var_os("WCOL_UPDATE_GOLDEN").is_some();
        Self {
            answers: lines("answers"),
            digests: lines("digests"),
            recorded: recording.then(Vec::new),
            stem,
        }
    }

    /// The longest byte value of leaf `leaf`, from its digest; zero for other columns.
    pub fn longest(&self, leaf: usize) -> usize {
        let digest = self.digests.get(leaf).expect("a digest per column");
        digest.split('|').nth(2).unwrap().parse().unwrap()
    }

    /// Leaf `leaf` of the file, decoded whole, against both goldens. When recording, its digest
    /// is kept for [`Goldens::finish`] instead.
    pub fn check(&mut self, leaf: usize, column: &Column) {
        let answer = self.answers.get(leaf).expect("a DuckDB answer per column");
        assert_eq!(
            fingerprint(column),
            *answer,
            "{}: DuckDB's answer",
            self.stem
        );
        let digest = digest(column);
        match &mut self.recorded {
            Some(recorded) => recorded.push(digest),
            None => assert_eq!(Some(&digest), self.digests.get(leaf), "{}", self.stem),
        }
    }

    /// Write the digests when recording, once every column has been checked.
    pub fn finish(self) {
        let Some(recorded) = self.recorded else {
            return;
        };
        assert_eq!(recorded.len(), self.answers.len(), "{}: columns", self.stem);
        let header = "# name|rows|longest byte value|FNV-1a of every row; see oracle/mod.rs.";
        let text = std::iter::once(header.to_string()).chain(recorded);
        let text: String = text.map(|line| line + "\n").collect();
        std::fs::write(golden_path("digests", &self.stem), text).unwrap();
    }
}

fn golden_path(dir: &str, stem: &str) -> std::path::PathBuf {
    let here = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    here.join(format!("tests/oracle/{dir}/{stem}.txt"))
}

/// A column's rows, its longest byte value, and FNV-1a over every row in order: its presence,
/// then a present row's value (an integer, or a float's bits, as 8 little-endian bytes; a byte
/// array as its 4-byte length, then its bytes).
fn digest(column: &Column) -> String {
    fn fnv(hash: u64, bytes: &[u8]) -> u64 {
        let step = |hash: u64, &byte: &u8| (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3);
        bytes.iter().fold(hash, step)
    }
    let mut hash = 0xcbf2_9ce4_8422_2325;
    let mut longest = 0;
    for (row, &present) in column.present.iter().enumerate() {
        hash = fnv(hash, &[u8::from(present)]);
        if !present {
            continue;
        }
        hash = match &column.values {
            Values::Int(v) => fnv(hash, &v[row].to_le_bytes()),
            Values::Float(v) => fnv(hash, &v[row].to_bits().to_le_bytes()),
            Values::Bytes { offsets, bytes } => {
                let value = &bytes[offsets[row] as usize..offsets[row + 1] as usize];
                longest = longest.max(value.len());
                fnv(fnv(hash, &(value.len() as u32).to_le_bytes()), value)
            }
        };
    }
    let rows = column.present.len();
    format!("{}|{rows}|{longest}|{hash:016x}", column.name)
}
