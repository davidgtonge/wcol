//! A CSV file as a table: its dialect, columns and types, from samples of it, and its splits,
//! each from a row's start to another's. What a sample does not show fails the scan that meets
//! it: a field of another type, a row of another width, or a split that starts inside a field.

use crate::plan::refusal::bad_input;
use std::collections::HashMap;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::tasks::scan::csv::bare;
use wcol_exec::tasks::scan::csv::lines::{find_rows, Found, Malformed, Spans, QUOTE};
use wcol_exec::tasks::scan::csv::values::Kind;
use wcol_exec::tasks::scan::program::csv::{batch_rows, CsvInput, Dialect, Split};
use wcol_parquet::footer_plan::Leaf;

/// The bytes read of the file's start, and at each place it may be cut.
const HEAD_BYTES: u64 = SPLIT_BYTES;
const CUT_BYTES: u64 = 64 << 10;
/// The rows after a cut that must be of the dialect for it to be a row's start.
const CUT_ROWS: usize = 8;
/// About the most rows of a sample whose fields say the columns' types: as many as DuckDB's.
const SAMPLE_ROWS: usize = 20_480;

/// A file is cut into splits of at least the first, and into no more than the second, so that
/// planning a large file reads and holds no more than planning any.
const SPLIT_BYTES: u64 = 4 << 20;
const MAX_SPLITS: u64 = 512;

/// The first of those that give a file's rows the most fields is its delimiter.
const DELIMITERS: [u8; 4] = [b',', b'|', b';', b'\t'];

/// What files that are no CSV start with.
const OTHER_FILES: [(&[u8], &str); 5] = [
    (b"\x1F\x8B", "gzip-compressed CSV"),
    (b"\x28\xB5\x2F\xFD", "ZSTD-compressed CSV"),
    (b"PK\x03\x04", "a zip file"),
    (b"\xFF\xFE", "UTF-16 text"),
    (b"\xFE\xFF", "UTF-16 text"),
];
const BYTE_ORDER_MARK: &[u8] = b"\xEF\xBB\xBF";

/// What planning reads of a CSV file. It has no statistics.
#[derive(Clone, Debug, PartialEq)]
pub struct CsvFile {
    pub leaves: Vec<Leaf>,
    /// The columns by the file's start alone.
    start_leaves: Vec<Leaf>,
    dialect: Dialect,
    splits: Vec<Split>,
    /// The bytes of a row, by the file's first.
    row_bytes: u64,
    most_rows: u64,
}

impl CsvFile {
    /// The file of `file_bytes` bytes that `read` reads at an offset.
    pub fn open(
        file_bytes: u64,
        read: impl Fn(u64, usize) -> WcolResult<Vec<u8>>,
    ) -> WcolResult<Self> {
        let split_bytes = SPLIT_BYTES.max(file_bytes.div_ceil(MAX_SPLITS));
        Self::cut(file_bytes, split_bytes, read)
    }

    fn cut(
        file_bytes: u64,
        split_bytes: u64,
        read: impl Fn(u64, usize) -> WcolResult<Vec<u8>>,
    ) -> WcolResult<Self> {
        let sample = |at: u64, most: u64| read(at, most.min(file_bytes - at) as usize);
        let mut bytes = sample(0, HEAD_BYTES)?;
        check_text(&bytes)?;
        if bytes.len() as u64 == file_bytes && bytes.last() != Some(&b'\n') {
            bytes.push(b'\n');
        }
        let mut head = Head::read(&mut bytes)?;
        if head.rows_at < file_bytes && head.rows_at == bytes.len() as u64 {
            return Err(refused(format!(
                "its first {} bytes have no row",
                bytes.len()
            )));
        }
        let start_leaves = leaves(&head.names, &head.kinds);
        let mut starts = vec![head.rows_at];
        let mut place = head.rows_at + split_bytes;
        while place < file_bytes {
            let mut bytes = sample(place, CUT_BYTES)?;
            if let Some(at) = row_start(&bytes, &head.dialect) {
                starts.push(place + at as u64);
                head.kinds.sample(&mut bytes[at..], &head.dialect);
            }
            place += split_bytes;
        }
        let ends = starts[1..].iter().copied().chain([file_bytes]);
        Ok(Self {
            leaves: leaves(&head.names, &head.kinds),
            start_leaves,
            dialect: head.dialect,
            splits: (starts.iter().zip(ends))
                .map(|(&start, end)| Split { start, end })
                .filter(|split| split.start < split.end)
                .collect(),
            row_bytes: head.row_bytes,
            most_rows: head.rows
                + (file_bytes.saturating_sub(head.rows_end))
                    .div_ceil(u64::from(head.dialect.columns).max(1)),
        })
    }

    /// The file as one split. A cut may be inside quoted text whose lines look like rows, so its
    /// samples say nothing of the types either.
    pub fn uncut(self) -> Self {
        let ends = self.splits.first().zip(self.splits.last());
        let whole = ends.map(|(first, last)| Split {
            start: first.start,
            end: last.end,
        });
        Self {
            leaves: self.start_leaves.clone(),
            splits: whole.into_iter().collect(),
            ..self
        }
    }

    /// The rows it may have.
    pub fn rows(&self) -> u64 {
        self.splits().map(|(_, rows)| rows).sum()
    }

    /// The most rows it can have, its titles among them: those of its first bytes, and of the rest
    /// one for each byte a column, as a row has a delimiter or an end after each of its fields.
    pub fn most_rows(&self) -> u64 {
        self.most_rows
    }

    pub fn bytes(&self) -> u64 {
        self.splits().map(|(bytes, _)| bytes).sum()
    }

    /// Each split's bytes, and the rows it may have.
    pub fn splits(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        let sizes = self.splits.iter().map(|split| split.end - split.start);
        sizes.map(|bytes| (bytes, bytes.div_ceil(self.row_bytes)))
    }

    /// The input of a scan of `columns`, which may claim any split.
    pub fn input(&self, columns: &[u32]) -> CsvInput {
        CsvInput {
            source: 0,
            dialect: self.dialect,
            columns: columns.to_vec(),
            splits: self.splits.clone(),
        }
    }
}

fn refused(why: impl std::fmt::Display) -> WcolError {
    WcolError::new(ErrorClass::Refused, format!("CSV: {why}"))
}

/// Refuse a file whose first bytes are of another format, or of rows that never end.
fn check_text(head: &[u8]) -> WcolResult<()> {
    if let Some((_, what)) = (OTHER_FILES.iter()).find(|(magic, _)| head.starts_with(magic)) {
        return Err(refused(format!("{what} is not read")));
    }
    let head = head.trim_ascii_start();
    let mut quoted = false;
    let first_end = head.iter().position(|&byte| {
        quoted ^= byte == QUOTE;
        !quoted && matches!(byte, b'\n' | b'\r')
    });
    if first_end.is_some_and(|end| matches!(head[end..], [b'\r', next, ..] if next != b'\n')) {
        return Err(refused(
            "rows that end in a carriage return alone are not read",
        ));
    }
    Ok(())
}

/// What a file's first bytes say of it.
struct Head {
    dialect: Dialect,
    names: Vec<String>,
    kinds: Kinds,
    /// Where its rows start, after a byte order mark and the titles.
    rows_at: u64,
    row_bytes: u64,
    /// The whole rows of its first bytes, and where they end.
    rows: u64,
    rows_end: u64,
}

impl Head {
    /// What `bytes` say, whose fields sampled lose their quotes.
    fn read(bytes: &mut [u8]) -> WcolResult<Self> {
        let mark = match bytes.starts_with(BYTE_ORDER_MARK) {
            true => BYTE_ORDER_MARK.len(),
            false => 0,
        };
        let line_end = |byte: &&u8| matches!(byte, b'\n' | b'\r');
        let start = mark + bytes[mark..].iter().take_while(line_end).count();
        let bytes = &mut bytes[start..];
        let bad = |(at, what)| {
            let message = format!("CSV: byte {} of the file: {what}", start + at);
            bad_input(message)
        };
        let (dialect, whole) = dialect(bytes).map_err(bad)?;
        let mut first = Vec::new();
        let first_bytes = each_field(bytes, &dialect, 1, |_, field| {
            first.push(field.map(<[u8]>::to_vec));
        });
        let first: Result<Vec<Vec<u8>>, Malformed> = first.into_iter().collect();
        let first = first.map_err(|why| bad(why.describe(bytes, &dialect)))?;

        let mut kinds = Kinds(vec![None; dialect.columns as usize]);
        match whole.rows {
            0 | 1 => kinds.widen(&first),
            _ => kinds.sample(&mut bytes[first_bytes..], &dialect),
        }
        let titled = kinds.titled(&first);
        if !titled {
            kinds.widen(&first);
        }
        Ok(Self {
            dialect,
            names: names(if titled { &first } else { &[] }, dialect.columns as usize)?,
            kinds,
            rows_at: (start + if titled { first_bytes } else { 0 }) as u64,
            row_bytes: (whole.bytes / whole.rows.max(1)).max(1) as u64,
            rows: whole.rows as u64,
            rows_end: (start + whole.bytes) as u64,
        })
    }
}

/// The dialect that gives every whole row of `head` the same fields, and the most of them, and
/// those rows: or where the one that gives the first row the most fails.
fn dialect(head: &[u8]) -> Result<(Dialect, Found), (usize, String)> {
    let none = &mut Spans::new(0, 0);
    // The fields of the first row, as a dialect of none finds it malformed.
    let mut dialects = DELIMITERS.map(|delimiter| {
        let row = find_rows(
            head,
            &Dialect {
                delimiter,
                columns: 0,
            },
            &[],
            none,
            1,
        );
        let columns = match row {
            Err(Malformed::Fields { found, .. }) => found,
            _ => 1,
        };
        Dialect { delimiter, columns }
    });
    dialects.sort_by_key(|dialect| std::cmp::Reverse(dialect.columns));
    let mut first_error = None;
    for dialect in dialects {
        // One field a row is what a file of one column has, and of every other delimiter's.
        if dialect.columns == 1 && first_error.is_some() {
            break;
        }
        match find_rows(head, &dialect, &[], none, usize::MAX) {
            Ok(found) if found.bytes > 0 || head.is_empty() => return Ok((dialect, found)),
            Ok(_) => {
                let what = format!(
                    "a row of more than {} bytes, or a quote that does not close",
                    head.len()
                );
                first_error.get_or_insert((0, what));
            }
            Err(why) => {
                first_error.get_or_insert_with(|| why.describe(head, &dialect));
            }
        }
    }
    Err(first_error.unwrap_or_default())
}

/// Give `take` the fields of the first rows of `bytes`, about `most` at most, as a scan reads
/// them, each with its column, or once what is wrong with a column's: and the bytes of the rows.
fn each_field(
    bytes: &mut [u8],
    dialect: &Dialect,
    most: usize,
    mut take: impl FnMut(usize, Result<&[u8], Malformed>),
) -> usize {
    let wanted: Vec<u32> = (0..dialect.columns).collect();
    // A row has at least a byte a column.
    let rows = most.min(bytes.len() / wanted.len() + 1);
    let batch = batch_rows(wanted.len(), rows as u32) as usize;
    let mut spans = Spans::new(wanted.len(), batch);
    let (mut at, mut rows) = (0, 0);
    while rows < most {
        let bytes = &mut bytes[at..];
        let found = find_rows(bytes, dialect, &wanted, &mut spans, batch);
        let Ok(found @ Found { rows: 1.., .. }) = found else {
            break;
        };
        for (column, id) in wanted.iter().enumerate() {
            let starts = &mut spans.starts[column][..found.rows];
            let lengths = &mut spans.lengths[column][..found.rows];
            if let Err(why) = bare(bytes, dialect, *id, starts, lengths) {
                take(column, Err(why));
                continue;
            }
            for (&start, &length) in starts.iter().zip(&*lengths) {
                take(column, Ok(&bytes[start as usize..][..length as usize]));
            }
        }
        at += found.bytes;
        rows += found.rows;
    }
    at
}

/// The kind that reads the fields sampled of each column: `None` of a column of empty fields
/// alone, which are NULL, of any kind.
struct Kinds(Vec<Option<Kind>>);

impl Kinds {
    /// Read the first rows of `bytes` too. A column whose quotes a scan refuses is text.
    fn sample(&mut self, bytes: &mut [u8], dialect: &Dialect) {
        each_field(bytes, dialect, SAMPLE_ROWS, |column, field| {
            self.widen_column(column, field.unwrap_or(&[QUOTE]));
        });
    }

    /// Read the fields of `row` too.
    fn widen(&mut self, row: &[Vec<u8>]) {
        for (column, field) in row.iter().enumerate() {
            self.widen_column(column, field);
        }
    }

    fn widen_column(&mut self, column: usize, field: &[u8]) {
        let kind = &mut self.0[column];
        if field.is_empty() || kind.is_some_and(|kind| kind.reads(field)) {
            return;
        }
        let of_field = Kind::of_field(field);
        *kind = Some(kind.map_or(of_field, |kind| kind.with(of_field)));
    }

    /// Whether `first` names the columns, whose kinds are those of the rows after it, or its own
    /// if there is none: one of its fields is text where its column is not, or the column's only
    /// value; or every column is text; or it is empty.
    fn titled(&self, first: &[Vec<u8>]) -> bool {
        let text = |kind: &Option<Kind>| *kind == Some(Kind::Text);
        let names = |(kind, field): (&Option<Kind>, &Vec<u8>)| {
            let with = |kind: Kind| kind.with(Kind::of_field(field));
            !field.is_empty() && !text(kind) && kind.is_none_or(|kind| with(kind) == Kind::Text)
        };
        self.0.iter().zip(first).any(names)
            || self.0.iter().all(text)
            || first.iter().all(Vec::is_empty)
    }
}

/// The names of `columns` columns: a column without a title is `column` and its number, and a
/// name seen before, whatever its case, gets how often after it, as DuckDB has it.
fn names(titles: &[Vec<u8>], columns: usize) -> WcolResult<Vec<String>> {
    let mut seen: HashMap<String, usize> = HashMap::new();
    let name = |column: usize| {
        let title = titles
            .get(column)
            .map_or(&[][..], |title| title.trim_ascii());
        let title = std::str::from_utf8(title)
            .map_err(|_| refused("text that is not UTF-8 is not read"))?;
        let mut name = match title {
            "" => format!("column{column}"),
            title => title.to_owned(),
        };
        while let Some(times) = seen.get_mut(&name.to_ascii_lowercase()) {
            *times += 1;
            name = format!("{name}_{times}");
        }
        seen.insert(name.to_ascii_lowercase(), 0);
        Ok(name)
    };
    (0..columns).map(name).collect()
}

/// The first line of `bytes` after a newline, and not a blank one, from where its rows are of
/// `dialect`.
fn row_start(bytes: &[u8], dialect: &Dialect) -> Option<usize> {
    let line = |&at: &usize| bytes[at - 1] == b'\n' && !matches!(bytes[at], b'\n' | b'\r');
    (1..bytes.len()).filter(line).find(|&at| {
        let found = find_rows(&bytes[at..], dialect, &[], &mut Spans::new(0, 0), CUT_ROWS);
        found.is_ok_and(|found| found.rows > 0)
    })
}

/// The columns, of text where no sample has a value.
fn leaves(names: &[String], kinds: &Kinds) -> Vec<Leaf> {
    let leaf = |(name, kind): (&String, &Option<Kind>)| {
        let (physical, logical) = kind.unwrap_or(Kind::Text).types();
        Leaf {
            name: name.clone(),
            physical,
            type_length: None,
            logical,
            max_def: 1,
            max_rep: 0,
        }
    };
    names.iter().zip(&kinds.0).map(leaf).collect()
}

#[cfg(test)]
mod tests;
