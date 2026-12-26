//! What a seed names: a small Parquet file and a query over it, and the numbers it draws.

use std::fmt::Write as _;
use std::io::Write as _;
use wcol_data::catalog::PhysicalType;

use wcol_data::{DictEntries, DictionaryValues, OwnedWcolBatch};
use wcol_parquet::{ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};

/// Text a file holds at most, in bytes.
const TEXT_BYTES: usize = 32 << 20;

// --- Its table ---------------------------------------------------------------------------------

/// Table `t`: `id`, unique; `k` (INT64), `j` (INT32) and `s` (text), keys with NULLs; `d`, a
/// dictionary's text; and the numbers `v` and `f`, whole and small so that a sum is exact in any
/// order.
#[derive(Debug)]
pub struct Table {
    rows: usize,
    group_rows: usize,
    k: Keys,
    j: Keys,
    s: Keys,
    text: Text,
    /// One key in this many is NULL; 0: none.
    null_every: usize,
}

/// How a key column's values repeat.
#[derive(Clone, Copy, Debug)]
enum Keys {
    /// Evenly, among this many.
    Among(usize),
    /// Among this many, the first far more often.
    Skewed(usize),
    /// In runs of this many rows.
    Runs(usize),
}

/// The lengths of `s`, each value's its own.
#[derive(Clone, Copy, Debug)]
enum Text {
    UpTo(usize),
    /// Short, but for one value in `every`, of up to `long` bytes.
    Tailed {
        every: usize,
        long: usize,
    },
}

impl Keys {
    fn pick(rng: &mut Rng, rows: usize) -> Self {
        // Half the time about as many as the rows, which a small table must spill.
        let least = if rng.one_in(2) { 1 } else { rows.div_ceil(4) };
        let among = rng.between(least as u64, 2 * rows as u64) as usize;
        match rng.below(3) {
            0 => Self::Among(among),
            1 => Self::Skewed(among),
            _ => Self::Runs(1 + rng.below(100)),
        }
    }

    fn at(self, rng: &mut Rng, row: usize) -> usize {
        match self {
            Self::Among(n) => rng.below(n),
            Self::Skewed(n) => rng.between(1, n as u64) as usize - 1,
            Self::Runs(rows) => row / rows,
        }
    }
}

impl Text {
    fn pick(rng: &mut Rng) -> Self {
        if rng.one_in(2) {
            return Self::UpTo(rng.between(1, 400) as usize);
        }
        Self::Tailed {
            every: rng.between(10, 10_000) as usize,
            long: rng.between(1 << 10, 1 << 20) as usize,
        }
    }

    /// Key `key`'s text: the same whenever the key comes again.
    fn push(self, key: usize, out: &mut Vec<u8>) {
        let mut rng = Rng(key as u64);
        let len = match self {
            Self::UpTo(most) => rng.below(most + 1),
            Self::Tailed { every, long } if rng.one_in(every) => rng.below(long + 1),
            Self::Tailed { .. } => rng.below(20),
        };
        // The key first, so that long texts differ early or, where cut short, are one text.
        let start = out.len();
        write!(out, "{key}-").expect("a write to memory");
        out.resize(start + len, b'a' + (key % 26) as u8);
    }
}

impl Table {
    pub fn pick(rng: &mut Rng) -> Self {
        let least = if rng.one_in(2) { 1 } else { 50_000 };
        let rows = rng.between(least, 400_000) as usize;
        Self {
            rows,
            group_rows: rows.div_ceil(1 + rng.below(12)),
            k: Keys::pick(rng, rows),
            j: Keys::pick(rng, rows),
            s: Keys::pick(rng, rows),
            text: Text::pick(rng),
            null_every: [0, 2, 50][rng.below(3)],
        }
    }

    pub fn parquet(&self, rng: &mut Rng) -> Result<Vec<u8>, String> {
        let column = |name: &str, physical| ParquetSinkColumn {
            name: name.to_string(),
            optional: ["k", "j", "s"].contains(&name),
            physical,
            type_length: 0,
            logical: wcol_data::catalog::Logical::None,
            field_id: None,
        };
        let schema = vec![
            column("id", PhysicalType::Int64),
            column("k", PhysicalType::Int64),
            column("j", PhysicalType::Int32),
            column("v", PhysicalType::Int64),
            column("f", PhysicalType::Double),
            column("s", PhysicalType::ByteArray),
            column("d", PhysicalType::ByteArray),
        ];
        let config = ParquetEncodeConfig {
            max_row_group_rows: self.group_rows,
            ..ParquetEncodeConfig::FULL_FILE
        };
        let mut encode =
            ParquetEncode::open_typed(schema, config).map_err(|err| err.to_string())?;
        let words: Vec<String> = (0..1 + rng.below(200))
            .map(|n| format!("word {n}"))
            .collect();
        let words: Vec<&[u8]> = words.iter().map(|word| word.as_bytes()).collect();
        let (word_count, words) = (words.len(), DictEntries::byte_arrays(&words));
        let mut out = Vec::new();
        let mut text_bytes = 0;
        for start in (0..self.rows).step_by(8192) {
            let rows = start..self.rows.min(start + 8192);
            let n = rows.len();
            let mut present = || -> Vec<u8> {
                let null = |rng: &mut Rng| self.null_every > 0 && rng.one_in(self.null_every);
                (0..n).map(|_| u8::from(!null(rng))).collect()
            };
            let nulls = [present(), present(), present()];
            let [k_nulls, j_nulls, s_nulls] = nulls;
            let mut keys = |keys: Keys| -> Vec<i64> {
                rows.clone().map(|row| keys.at(rng, row) as i64).collect()
            };
            // Spread over all 64 bits, as hashes and ids are; an odd factor keeps keys apart.
            let spread = |key: i64| key.wrapping_mul(0x9e37_79b9_7f4a_7c15_u64 as i64);
            let k = keys(self.k).into_iter().map(spread).collect();
            let j = keys(self.j);
            let s_keys = keys(self.s);
            let (mut offsets, mut text) = (vec![0], Vec::new());
            for (&key, &present) in s_keys.iter().zip(&s_nulls) {
                if present != 0 && text_bytes + text.len() < TEXT_BYTES {
                    self.text.push(key as usize, &mut text);
                }
                offsets.push(text.len() as u32);
            }
            text_bytes += text.len();

            let all = || vec![1; n];
            let mut batch = OwnedWcolBatch::empty();
            batch.push_i64_column(0, rows.clone().map(|row| row as i64).collect(), all());
            batch.push_i64_column(1, k, k_nulls);
            batch.push_i64_column(2, j, j_nulls);
            let v = (0..n).map(|_| rng.below(2001) as i64 - 1000).collect();
            batch.push_i64_column(3, v, all());
            let f = (0..n).map(|_| rng.below(2001) as f64 - 1000.0).collect();
            batch.push_f64_column(4, f, all());
            batch.push_utf8_column(5, offsets, text, s_nulls);
            let ids = (0..n).map(|_| rng.below(word_count) as u32).collect();
            let words = DictionaryValues {
                scope: 0,
                column: 6,
                entries: words.clone(),
            };
            batch.push_dict_id_column(6, ids, all(), words);
            batch.set_row_count(n).map_err(|err| err.to_string())?;
            encode.push_rows(&batch).map_err(|err| err.to_string())?;
            encode.take_output(&mut out);
        }
        encode.finish_file().map_err(|err| err.to_string())?;
        encode.take_output(&mut out);
        Ok(out)
    }
}

// --- Its query ---------------------------------------------------------------------------------

/// A query of one right answer, whatever order its rows come in: each LIMIT follows an ORDER BY
/// that no two rows tie on.
pub fn query(rng: &mut Rng) -> String {
    let filter = filter(rng);
    match rng.below(11) {
        0..=2 => {
            let keys = keys(rng);
            let aggregates = aggregates(rng);
            let tail = match rng.below(4) {
                0 => format!(" ORDER BY {keys} LIMIT {}", 1 + rng.below(1000)),
                1 => format!(" HAVING COUNT(*) > {}", 1 + rng.below(4)),
                _ => String::new(),
            };
            format!("SELECT {keys}, {aggregates} FROM t{filter} GROUP BY {keys}{tail}")
        }
        3 => format!("SELECT {} FROM t{filter}", aggregates(rng)),
        4 => {
            let key = rng.of(&["id", "s, id", "k, id", "v DESC, id"]);
            let (limit, offset) = (rng.between(1, 100_000), rng.below(3) * rng.below(10_000));
            format!(
                "SELECT id, {}, s FROM t{filter} ORDER BY {key} LIMIT {limit} OFFSET {offset}",
                rng.of(&["k", "j", "d", "f"])
            )
        }
        5 => {
            let key = rng.of(&["k", "j", "s", "d"]);
            let side = format!(
                "(SELECT {key}, {} AS a FROM t{filter} GROUP BY {key})",
                rng.of(&["COUNT(*)", "SUM(v)", "MIN(s)"])
            );
            let join = rng.of(&["JOIN", "LEFT JOIN"]);
            format!(
                "SELECT a.d, COUNT(*) AS c, SUM(a.v) AS v, MAX(b.a) AS m FROM t a \
                 {join} {side} b ON a.{key} = b.{key} GROUP BY a.d"
            )
        }
        6 => {
            let key = rng.of(&["k", "j", "s", "d"]);
            let over = format!("PARTITION BY {key} ORDER BY id");
            format!(
                "SELECT rn, COUNT(*) AS c, SUM(id) AS i, SUM(w) AS w FROM (SELECT id, \
                 ROW_NUMBER() OVER ({over}) AS rn, SUM(v) OVER ({over}) AS w FROM t{filter}) q \
                 GROUP BY rn"
            )
        }
        7 => {
            let keys = keys(rng);
            format!(
                "WITH g AS (SELECT {keys}, COUNT(*) AS c, MAX(id) AS m FROM t{filter} GROUP BY {keys}) \
                 SELECT c, COUNT(*) AS n, SUM(m) AS m FROM g GROUP BY c"
            )
        }
        8 => {
            // Rows with their text on both sides, `id` a row's own, so no more rows than the file.
            let join = rng.of(&["JOIN", "LEFT JOIN"]);
            format!(
                "SELECT a.id, a.s AS s, b.s AS t, b.v AS v FROM t a \
                 {join} (SELECT * FROM t{filter}) b ON a.id = b.id ORDER BY a.id LIMIT {}",
                rng.between(1, 100_000)
            )
        }
        9 => {
            // A few rows, long texts among them, each joined to a good part of the file.
            let few = format!(
                "(SELECT * FROM t WHERE id < {} AND LENGTH(s) > {})",
                rng.between(1, 1000),
                rng.of(&["100", "1000", "8000"])
            );
            let from = match rng.below(2) {
                0 => format!("t a LEFT JOIN {few} b"),
                _ => format!("{few} b JOIN t a"),
            };
            let on = format!("a.id % {m} = b.id % {m}", m = rng.between(1, 8));
            match rng.below(2) {
                0 => format!(
                    "SELECT a.id, b.id AS i, b.s AS s FROM {from} ON {on} \
                     ORDER BY a.id, i LIMIT {}",
                    rng.between(1, 1000)
                ),
                _ => format!(
                    "SELECT a.d, COUNT(*) AS c, SUM(LENGTH(b.s)) AS n FROM {from} \
                     ON {on} GROUP BY a.d"
                ),
            }
        }
        _ => {
            let key = rng.of(&["k", "j", "s", "id"]);
            format!(
                "SELECT d, COUNT(*) AS c, SUM(v) AS v FROM t WHERE {key} IN \
                 (SELECT {key} FROM t{filter} GROUP BY {key}) GROUP BY d"
            )
        }
    }
}

fn filter(rng: &mut Rng) -> String {
    match rng.below(6) {
        0 => format!(" WHERE v > {}", rng.below(2000) as i64 - 1000),
        1 => format!(" WHERE id % {} = 0", 2 + rng.below(50)),
        2 => " WHERE s <> ''".into(),
        _ => String::new(),
    }
}

fn keys(rng: &mut Rng) -> &'static str {
    rng.of(&[
        "k",
        "j",
        "s",
        "d",
        "id",
        "k, s",
        "k, j",
        "s, d",
        "k, j, s, d",
    ])
}

fn aggregates(rng: &mut Rng) -> String {
    const ALL: [&str; 11] = [
        "COUNT(*)",
        "COUNT(k)",
        "SUM(v)",
        "AVG(f)",
        "MIN(k)",
        "MAX(f)",
        "MIN(s)",
        "MAX(s)",
        "MAX(d)",
        "COUNT(DISTINCT k)",
        "COUNT(DISTINCT s)",
    ];
    let mut out = String::new();
    for n in 0..1 + rng.below(4) {
        let comma = if n > 0 { ", " } else { "" };
        write!(out, "{comma}{} AS a{n}", rng.of(&ALL)).expect("a write to memory");
    }
    out
}

/// SplitMix64: a seed's numbers, the same on every machine.
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    pub fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    fn of<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())]
    }

    /// From `low` to `high`, each doubling as likely as the next.
    pub fn between(&mut self, low: u64, high: u64) -> u64 {
        let part = (self.next() >> 11) as f64 / (1u64 << 53) as f64;
        let drawn = low as f64 * (high as f64 / low as f64).powf(part);
        (drawn.round() as u64).clamp(low, high)
    }
}
