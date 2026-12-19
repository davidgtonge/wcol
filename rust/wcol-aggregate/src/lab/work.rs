//! The lab's workloads: a job's rows, a batch at a time, keyed as a scan keys them ([`Keyed`]),
//! made by a generator ([`Synth`]) or read from a capture of a ClickBench query's rows
//! ([`read_capture`]).

use core::ops::Range;
use std::io::{self, Read, Write};

use crate::agg::{Agg, Input, IntRows};
use crate::pack::Packing;
use crate::schema::{key_hash, put_key, AggSpec, Part, Proofs, Schema, COUNT_DISTINCT};

/// An integer input column, a value a row, at the width the scan holds it.
pub enum Column {
    I64(Vec<i64>),
    I32(Vec<i32>),
}

impl Column {
    fn at(&self, rows: Range<usize>) -> IntRows<'_> {
        match self {
            Column::I64(v) => IntRows::I64(&v[rows]),
            Column::I32(v) => IntRows::I32(&v[rows]),
        }
    }

    pub fn get(&self, i: usize) -> i64 {
        match self {
            Column::I64(v) => v[i],
            Column::I32(v) => i64::from(v[i]),
        }
    }
}

/// One batch of a scan's rows, keyed as the scan keys them: a key a run of equal keys, in row
/// order, as the schema's tables store it, with its hash; each row's key; and the aggregates'
/// input columns, each with a byte a row, 0 for NULL. Key `k`'s rows are `heads[k]` up to the
/// next key's head.
pub struct Keyed {
    pub key_offsets: Vec<u32>,
    pub keys: Vec<u8>,
    pub hashes: Vec<u64>,
    pub heads: Vec<u32>,
    pub refs: Vec<u32>,
    pub values: Vec<Column>,
    pub present: Vec<Vec<u8>>,
}

impl Keyed {
    pub fn rows(&self) -> usize {
        self.refs.len()
    }

    pub fn keys(&self) -> usize {
        self.hashes.len()
    }

    pub fn key(&self, k: usize) -> &[u8] {
        &self.keys[self.key_offsets[k] as usize..self.key_offsets[k + 1] as usize]
    }

    /// Key `k`'s rows.
    pub fn rows_of(&self, k: usize) -> Range<usize> {
        let end = self.heads.get(k + 1).map_or(self.rows(), |&h| h as usize);
        self.heads[k] as usize..end
    }
}

/// A job's rows: its schema, each aggregate's input, and each scan's batches.
pub struct Work {
    pub schema: Schema,
    /// Each aggregate's input column, `None` for one that reads none (COUNT(*), COUNT(DISTINCT)).
    pub inputs: Vec<Option<usize>>,
    pub scans: Vec<Vec<Keyed>>,
}

impl Work {
    /// `batch`'s inputs over `rows`, in the schema's order, as the scan lends them.
    pub fn inputs<'a>(&self, batch: &'a Keyed, rows: Range<usize>) -> Vec<(Input<'a>, i8)> {
        let input = |i: &Option<usize>| match *i {
            None => Input::Rows,
            Some(c) => Input::Int {
                values: batch.values[c].at(rows.clone()),
                present: &batch.present[c][rows.clone()],
            },
        };
        self.inputs.iter().map(|i| (input(i), 0)).collect()
    }

    pub fn rows(&self) -> u64 {
        self.scans.iter().flatten().map(|b| b.rows() as u64).sum()
    }

    /// The largest batch.
    pub fn batch_rows(&self) -> usize {
        let rows = self.scans.iter().flatten().map(Keyed::rows);
        rows.max().unwrap_or(0)
    }
}

/// Builds a scan's batches a row at a time: a row whose key equals the row before's, in the
/// same batch, joins its run.
struct Batcher {
    batch: usize,
    columns: usize,
    widths: Vec<u8>,
    done: Vec<Keyed>,
    open: Option<Keyed>,
}

impl Batcher {
    fn new(batch: usize, widths: Vec<u8>) -> Self {
        Self {
            batch,
            columns: widths.len(),
            widths,
            done: Vec::new(),
            open: None,
        }
    }

    /// A row: its key, as the schema stores it, its hash, and its inputs' values, `None` for
    /// NULL.
    fn push(&mut self, key: &[u8], hash: u64, values: &[Option<i64>]) {
        let widths = &self.widths;
        let b = self.open.get_or_insert_with(|| Keyed {
            key_offsets: vec![0],
            keys: Vec::new(),
            hashes: Vec::new(),
            heads: Vec::new(),
            refs: Vec::new(),
            values: widths
                .iter()
                .map(|&w| match w {
                    4 => Column::I32(Vec::new()),
                    _ => Column::I64(Vec::new()),
                })
                .collect(),
            present: vec![Vec::new(); widths.len()],
        });
        let k = b.keys();
        if k == 0 || b.hashes[k - 1] != hash || b.key(k - 1) != key {
            b.keys.extend_from_slice(key);
            b.key_offsets.push(b.keys.len() as u32);
            b.hashes.push(hash);
            b.heads.push(b.refs.len() as u32);
        }
        b.refs.push((b.keys() - 1) as u32);
        let columns = b.values.iter_mut().zip(&mut b.present);
        for ((column, present), &v) in columns.zip(&values[..self.columns]) {
            present.push(u8::from(v.is_some()));
            let v = v.unwrap_or(0);
            match column {
                Column::I64(c) => c.push(v),
                Column::I32(c) => c.push(v as i32),
            }
        }
        if b.rows() == self.batch {
            self.done.extend(self.open.take());
        }
    }

    fn finish(mut self) -> Vec<Keyed> {
        self.done.extend(self.open.take());
        self.done
    }
}

/// How keys are drawn.
#[derive(Clone, Copy, Debug)]
pub enum Dist {
    Uniform,
    /// Rank `r` of the groups with weight `1 / r^s`.
    Zipf(f64),
    /// One row in `1 - card` from `hot` keys, uniformly; the rest each a key of its own.
    Mixed {
        hot: usize,
    },
}

/// How drawn keys are ordered.
#[derive(Clone, Copy, Debug)]
pub enum Order {
    Random,
    /// Each drawn key repeated for a run of about this many rows.
    Runs(usize),
    /// Keys drawn from a window of this many groups that moves through them over the rows.
    Clustered(usize),
}

/// A key's parts.
#[derive(Clone, Copy, Debug)]
pub enum KeyKind {
    /// One 8-byte integer.
    Int,
    /// An 8-byte and a 4-byte integer, as Q32's WatchID and ClientIP.
    Pair,
    /// A URL of about 60 bytes.
    Text,
}

/// A synthetic job: `rows` rows of COUNT(*) and SUM of a small integer, over about `card ·
/// rows` groups.
#[derive(Clone, Copy, Debug)]
pub struct Synth {
    pub rows: usize,
    pub card: f64,
    pub dist: Dist,
    pub order: Order,
    pub key: KeyKind,
    pub scans: usize,
    pub batch: usize,
    pub seed: u64,
}

/// A xorshift generator.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (((self.next() >> 11) as u128 * n as u128) >> 53) as usize
    }

    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// Ranks below `n` with weight `1 / (r + 1)^s`, drawn by inverting the cumulative weights.
struct Zipf {
    cdf: Vec<f64>,
}

impl Zipf {
    fn new(n: usize, s: f64) -> Self {
        let mut cdf = Vec::with_capacity(n);
        let mut sum = 0.0;
        for r in 0..n {
            sum += 1.0 / ((r + 1) as f64).powf(s);
            cdf.push(sum);
        }
        for c in &mut cdf {
            *c /= sum;
        }
        Self { cdf }
    }

    fn draw(&self, rng: &mut Rng) -> usize {
        let u = rng.unit();
        self.cdf.partition_point(|&c| c < u).min(self.cdf.len() - 1)
    }
}

fn spec(kind: u8, column: u32, agg: Agg) -> AggSpec {
    AggSpec { kind, column, agg }
}

impl Synth {
    pub fn schema(&self) -> Schema {
        let aggs = vec![spec(0, 0, Agg::Count), spec(2, 1, Agg::SumInt)];
        let (parts, strings, widths) = match self.key {
            KeyKind::Int => (1, 0, vec![8]),
            KeyKind::Pair => (2, 0, vec![8, 4]),
            KeyKind::Text => (1, 1, vec![8]),
        };
        let proofs = Proofs {
            key_widths: widths,
            nullable_keys: 0,
            counts_rows: vec![true, true],
        };
        let schema = Schema::new(parts, 0, strings, aggs).expect("a lab schema");
        schema.with_proofs(proofs).expect("its proofs")
    }

    /// The groups the generator draws from.
    pub fn groups(&self) -> usize {
        ((self.rows as f64 * self.card).round() as usize).max(1)
    }

    pub fn work(&self) -> Work {
        let schema = self.schema();
        let groups = self.groups();
        let mut rng = Rng(self.seed | 1);
        let window = match self.order {
            Order::Clustered(w) => w.min(groups),
            _ => groups,
        };
        let zipf = match self.dist {
            Dist::Zipf(s) => Some(Zipf::new(window, s)),
            _ => None,
        };
        let mut scans: Vec<Batcher> = (0..self.scans)
            .map(|_| Batcher::new(self.batch, vec![4]))
            .collect();
        let (mut canonical, mut stored) = (vec![0u8; schema.max_key_bytes()], vec![0u8; 512]);
        let mut url = String::new();
        let (mut unique, mut run_key, mut run_left) = (0usize, 0usize, 0usize);
        for row in 0..self.rows {
            let id = match (run_left, self.order) {
                (left, Order::Runs(_)) if left > 0 => {
                    run_left -= 1;
                    run_key
                }
                _ => {
                    let id = match self.dist {
                        Dist::Uniform => rng.below(window),
                        Dist::Zipf(_) => zipf.as_ref().expect("a zipf").draw(&mut rng),
                        Dist::Mixed { hot } => match rng.unit() < self.card {
                            true => {
                                unique += 1;
                                hot + unique
                            }
                            false => rng.below(hot),
                        },
                    };
                    let id = match (self.order, self.dist) {
                        (Order::Clustered(_), Dist::Uniform | Dist::Zipf(_)) => {
                            let windows = groups.div_ceil(window);
                            let w = row * windows / self.rows;
                            (w * window + id) % groups
                        }
                        _ => id,
                    };
                    if let Order::Runs(mean) = self.order {
                        // A geometric run of mean `mean`.
                        let mut left = 0;
                        while rng.below(mean) != 0 {
                            left += 1;
                        }
                        (run_key, run_left) = (id, left);
                    }
                    id
                }
            };
            let len = match self.key {
                KeyKind::Int => put_key(&schema, &[Part::Int(id as i64)], &mut canonical),
                KeyKind::Pair => put_key(
                    &schema,
                    &[Part::Int(id as i64), Part::Int((id % 1_000_003) as i64)],
                    &mut canonical,
                ),
                KeyKind::Text => {
                    url.clear();
                    use core::fmt::Write as _;
                    let _ = write!(
                        url,
                        "https://www.example.com/catalog/{}/item-{id}.html?ref={}",
                        id % 997,
                        id % 13
                    );
                    put_key(&schema, &[Part::Bytes(url.as_bytes())], &mut canonical)
                }
            }
            .expect("a lab key");
            let key = store(&schema, &canonical[..len], &mut stored);
            let hash = key_hash(&schema, key);
            let value = ((id * 7 + row) % 100) as i64;
            let scan = (row / self.batch) % self.scans;
            scans[scan].push(key, hash, &[Some(value)]);
        }
        Work {
            schema,
            inputs: vec![None, Some(0)],
            scans: scans.into_iter().map(Batcher::finish).collect(),
        }
    }
}

/// `canonical` as `schema`'s tables store it, in `out`.
fn store<'a>(schema: &Schema, canonical: &'a [u8], out: &'a mut [u8]) -> &'a [u8] {
    match schema.packing() {
        Packing::Fixed(fixed) => {
            fixed.pack(canonical, out).expect("a key that packs");
            &out[..fixed.key_len()]
        }
        Packing::Canonical => canonical,
    }
}

// --- Captures ---------------------------------------------------------------------------------

/// A ClickBench query's rows as the lab captures them: its key parts and aggregates.
pub struct Query {
    pub name: &'static str,
    /// Each key part: its proven width (1, 2, 4 or 8) or 0 for a string.
    pub parts: &'static [u8],
    /// Each aggregate: wire kind, and the input column it reads (`None`: none).
    pub aggs: &'static [(u8, Option<usize>)],
    /// Each input column's width: 4 or 8.
    pub columns: &'static [u8],
}

/// The captured queries. Their keys and inputs are the columns DuckDB exports, in this order:
/// key parts, then input columns (`scripts/export.sh`), after the query's filter. Q9 is its
/// pairs' computation; its region groups combine in a table of a few hundred.
pub const QUERIES: &[Query] = &[
    Query {
        name: "Q4",
        parts: &[8],
        aggs: &[(COUNT_DISTINCT, None)],
        columns: &[],
    },
    Query {
        name: "Q8",
        parts: &[4, 8],
        aggs: &[(COUNT_DISTINCT, None)],
        columns: &[],
    },
    Query {
        name: "Q9",
        parts: &[4, 8],
        aggs: &[(COUNT_DISTINCT, None)],
        columns: &[],
    },
    Query {
        name: "Q13",
        parts: &[0, 8],
        aggs: &[(COUNT_DISTINCT, None)],
        columns: &[],
    },
    Query {
        name: "Q15",
        parts: &[8],
        aggs: &[(0, None)],
        columns: &[],
    },
    Query {
        name: "Q16",
        parts: &[8, 0],
        aggs: &[(0, None)],
        columns: &[],
    },
    Query {
        name: "Q32",
        parts: &[8, 4],
        aggs: &[(0, None), (2, Some(0)), (3, Some(1))],
        columns: &[4, 4],
    },
    Query {
        name: "Q33",
        parts: &[0],
        aggs: &[(0, None)],
        columns: &[],
    },
    Query {
        name: "Q34",
        parts: &[4, 0],
        aggs: &[(0, None)],
        columns: &[],
    },
    Query {
        name: "Q39",
        parts: &[4, 4, 4, 0, 0],
        aggs: &[(0, None)],
        columns: &[],
    },
];

impl Query {
    pub fn named(name: &str) -> Option<&'static Query> {
        QUERIES.iter().find(|q| q.name == name)
    }

    /// The schema a scan of the 2M sample combines in: every column may be NULL there, so
    /// every key part may be, and only COUNT(*) counts every row.
    pub fn schema(&self) -> Schema {
        let specs: Vec<AggSpec> = self
            .aggs
            .iter()
            .enumerate()
            .map(|(a, &(kind, _))| {
                let agg = match kind {
                    2 | 3 => Agg::SumInt,
                    _ => Agg::Count,
                };
                spec(kind, a as u32, agg)
            })
            .collect();
        let strings = self
            .parts
            .iter()
            .enumerate()
            .filter(|&(_, &w)| w == 0)
            .fold(0u32, |m, (p, _)| m | 1 << p);
        let proofs = Proofs {
            // A string part's width is not read.
            key_widths: self
                .parts
                .iter()
                .map(|&w| if w == 0 { 8 } else { w })
                .collect(),
            nullable_keys: (1u32 << self.parts.len()) - 1,
            counts_rows: self.aggs.iter().map(|&(kind, _)| kind == 0).collect(),
        };
        let schema = Schema::new(self.parts.len(), 0, strings, specs).expect("a query schema");
        schema.with_proofs(proofs).expect("its proofs")
    }
}

const MAGIC: &[u8; 8] = b"AGCAP02\0";

/// Turn DuckDB's export of `query`, a CSV line a row of its key parts then its input columns,
/// strings hex-encoded and NULL as an empty field, into a capture: each row's key as the
/// schema's tables store it, its hash and its inputs.
pub fn import(query: &Query, csv: impl io::BufRead, mut out: impl Write) -> io::Result<u64> {
    let schema = query.schema();
    let (mut canonical, mut stored) = (vec![0u8; schema.max_key_bytes()], vec![0u8; 512]);
    let mut bytes: Vec<Vec<u8>> = vec![Vec::new(); query.parts.len()];
    let mut rows = 0u64;
    out.write_all(MAGIC)?;
    out.write_all(query.name.as_bytes())?;
    out.write_all(b"\n")?;
    for line in csv.lines() {
        let line = line?;
        // DuckDB quotes an empty string, to tell it from NULL.
        let fields: Vec<&str> = line.split(',').map(|f| f.trim_matches('"')).collect();
        let bad = || io::Error::new(io::ErrorKind::InvalidData, format!("row {rows}: {line}"));
        if fields.len() != query.parts.len() + query.columns.len() {
            return Err(bad());
        }
        let mut parts = Vec::with_capacity(query.parts.len());
        for (p, (&w, field)) in query.parts.iter().zip(&fields).enumerate() {
            bytes[p].clear();
            if w == 0 && !field.is_empty() {
                let hex = field.as_bytes();
                for pair in hex.chunks_exact(2) {
                    let digit = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
                    bytes[p].push(
                        digit(pair[0]).ok_or_else(bad)? << 4 | digit(pair[1]).ok_or_else(bad)?,
                    );
                }
            }
        }
        for (p, (&w, field)) in query.parts.iter().zip(&fields).enumerate() {
            parts.push(match (w, field.is_empty()) {
                (0, _) => Part::Bytes(&bytes[p]),
                (_, true) => Part::Null,
                (_, false) => Part::Int(field.parse().map_err(|_| bad())?),
            });
        }
        let len = put_key(&schema, &parts, &mut canonical).map_err(|_| bad())?;
        let key = store(&schema, &canonical[..len], &mut stored);
        out.write_all(&(key.len() as u32).to_le_bytes())?;
        out.write_all(key)?;
        out.write_all(&key_hash(&schema, key).to_le_bytes())?;
        for field in &fields[query.parts.len()..] {
            let v: Option<i64> = match field.is_empty() {
                true => None,
                false => Some(field.parse().map_err(|_| bad())?),
            };
            out.write_all(&v.unwrap_or(0).to_le_bytes())?;
            out.write_all(&[u8::from(v.is_some())])?;
        }
        rows += 1;
    }
    Ok(rows)
}

/// A capture's rows, as `scans` scans read them: row groups of `group` rows dealt to the scans
/// in turn, each scan's batches a row group's rows.
pub fn read_capture(mut file: impl Read, scans: usize, group: usize) -> io::Result<Work> {
    let mut all = Vec::new();
    file.read_to_end(&mut all)?;
    let bad = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_string());
    if all.len() < 8 || &all[..8] != MAGIC {
        return Err(bad("not a capture"));
    }
    let end = all[8..]
        .iter()
        .position(|&b| b == b'\n')
        .ok_or_else(|| bad("no name"))?;
    let name = core::str::from_utf8(&all[8..8 + end]).map_err(|_| bad("name"))?;
    let query = Query::named(name).ok_or_else(|| bad("an unknown query"))?;
    let schema = query.schema();
    let columns = query.columns.len();
    let mut batchers: Vec<Batcher> = (0..scans)
        .map(|_| Batcher::new(group, query.columns.to_vec()))
        .collect();
    let (mut at, mut row, mut values) = (9 + end, 0usize, vec![None; columns]);
    let u32_at = |at: usize| u32::from_le_bytes(all[at..at + 4].try_into().expect("4 bytes"));
    let u64_at = |at: usize| u64::from_le_bytes(all[at..at + 8].try_into().expect("8 bytes"));
    while at < all.len() {
        let len = u32_at(at) as usize;
        let key = &all[at + 4..at + 4 + len];
        let hash = u64_at(at + 4 + len);
        at += 12 + len;
        for v in &mut values {
            *v = (all[at + 8] == 1).then_some(u64_at(at) as i64);
            at += 9;
        }
        batchers[(row / group) % scans].push(key, hash, &values);
        row += 1;
    }
    let inputs = query.aggs.iter().map(|&(_, input)| input).collect();
    Ok(Work {
        schema,
        inputs,
        scans: batchers.into_iter().map(Batcher::finish).collect(),
    })
}
