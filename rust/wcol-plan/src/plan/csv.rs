//! A CSV file as a table: its dialect, columns and types, from samples of it, and its splits,
//! each from a row's start to another's. What a sample does not show fails the scan that meets
//! it: a field of another type, a row of another width, or a split that starts inside a field.

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::tasks::scan::csv::lines::{find_rows, Found, Malformed, Spans};
use wcol_exec::tasks::scan::csv::values::Kind;
use wcol_exec::tasks::scan::program::csv::{CsvInput, Dialect, Split};
use wcol_parquet::footer_plan::Leaf;

/// The bytes read of the file's start, and at each place it may be cut.
const HEAD_BYTES: u64 = 1 << 20;
const CUT_BYTES: u64 = 64 << 10;
/// The rows after a cut that must be of the dialect for it to be a row's start.
const CUT_ROWS: usize = 8;
/// The most rows of a sample whose fields say the columns' types.
const SAMPLE_ROWS: usize = 2048;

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
    dialect: Dialect,
    splits: Vec<Split>,
    /// The bytes of a row, by the file's first.
    row_bytes: u64,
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
        let mut head = Head::read(&bytes)?;
        let mut starts = vec![head.rows_at];
        let mut place = head.rows_at + split_bytes;
        while place < file_bytes {
            let bytes = sample(place, CUT_BYTES)?;
            if let Some(at) = row_start(&bytes, &head.dialect) {
                starts.push(place + at as u64);
                head.kinds.widen(&fields(&bytes[at..], &head.dialect));
            }
            place += split_bytes;
        }
        let ends = starts[1..].iter().copied().chain([file_bytes]);
        Ok(Self {
            leaves: leaves(head.names, head.kinds),
            dialect: head.dialect,
            splits: (starts.iter().zip(ends))
                .map(|(&start, end)| Split { start, end })
                .filter(|split| split.start < split.end)
                .collect(),
            row_bytes: head.row_bytes,
        })
    }

    /// The rows it may have.
    pub fn rows(&self) -> u64 {
        self.splits().map(|(_, rows)| rows).sum()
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
    if !head.contains(&b'\n') && head.contains(&b'\r') {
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
}

impl Head {
    fn read(bytes: &[u8]) -> WcolResult<Self> {
        let mark = match bytes.starts_with(BYTE_ORDER_MARK) {
            true => BYTE_ORDER_MARK.len(),
            false => 0,
        };
        let bytes = &bytes[mark..];
        let (dialect, whole) = dialect(bytes).map_err(|(at, what)| {
            let message = format!("CSV: byte {} of the file: {what}", mark + at);
            WcolError::new(ErrorClass::BadInput, message)
        })?;
        let rows = fields(bytes, &dialect);
        let (first, rest) = rows.split_at(rows.len().min(1));
        let mut kinds = Kinds(vec![None; dialect.columns as usize]);
        kinds.widen(rest);
        let titles = first.first().filter(|first| kinds.titled(first, rest));
        let titles_bytes = match titles {
            None => 0,
            Some(_) => {
                find_rows(bytes, &dialect, &[], &mut Spans::new(0, 0), 1).map_or(0, |row| row.bytes)
            }
        };
        if titles.is_none() {
            kinds.widen(first);
        }
        Ok(Self {
            dialect,
            names: names(titles, dialect.columns as usize)?,
            kinds,
            rows_at: (mark + titles_bytes) as u64,
            row_bytes: (whole.bytes / whole.rows.max(1)).max(1) as u64,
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

/// The fields of the first rows of `bytes`, without their quotes.
fn fields<'a>(bytes: &'a [u8], dialect: &Dialect) -> Vec<Vec<&'a [u8]>> {
    let wanted: Vec<u32> = (0..dialect.columns).collect();
    let mut spans = Spans::new(wanted.len(), SAMPLE_ROWS);
    let Ok(found) = find_rows(bytes, dialect, &wanted, &mut spans, SAMPLE_ROWS) else {
        return Vec::new();
    };
    let field = |row: usize, column: usize| {
        let start = spans.starts[column][row] as usize;
        let field = &bytes[start..start + spans.lengths[column][row] as usize];
        match field.strip_suffix(b"\r").unwrap_or(field) {
            [b'"', inner @ .., b'"'] => inner,
            field => field,
        }
    };
    let row = |row| (0..wanted.len()).map(|column| field(row, column)).collect();
    (0..found.rows).map(row).collect()
}

/// The kind that reads the fields sampled of each column: `None` of a column of empty fields
/// alone, which are NULL, of any kind.
struct Kinds(Vec<Option<Kind>>);

impl Kinds {
    /// Read the fields of `rows` too.
    fn widen(&mut self, rows: &[Vec<&[u8]>]) {
        for row in rows {
            for (kind, field) in self.0.iter_mut().zip(row) {
                if field.is_empty() || kind.is_some_and(|kind| kind.reads(field)) {
                    continue;
                }
                let of_field = Kind::of_field(field);
                *kind = Some(kind.map_or(of_field, |kind| kind.with(of_field)));
            }
        }
    }

    /// Whether `first` names the columns, whose kinds are those of `rest`: one of its fields
    /// does not read as its column's kind, or every column is text. Without another row,
    /// whether it is all text itself.
    fn titled(&self, first: &[&[u8]], rest: &[Vec<&[u8]>]) -> bool {
        let text = |kind: &Option<Kind>| kind.is_none_or(|kind| kind == Kind::Text);
        let reads = |(kind, field): (&Option<Kind>, &&[u8])| {
            field.is_empty() || kind.is_none_or(|kind| kind.reads(field))
        };
        match rest {
            [] => (first.iter()).all(|field| Kind::of_field(field) == Kind::Text),
            _ => self.0.iter().all(text) || !self.0.iter().zip(first).all(reads),
        }
    }
}

/// The names of `columns` columns: a title seen before gets `_1`, `_2` after it, whatever its
/// case, and a column without one is `column` and its number.
fn names(titles: Option<&Vec<&[u8]>>, columns: usize) -> WcolResult<Vec<String>> {
    let mut names: Vec<String> = Vec::new();
    for column in 0..columns {
        let title = titles.map_or(&[][..], |titles| titles[column].trim_ascii());
        let title = std::str::from_utf8(title)
            .map_err(|_| refused("text that is not UTF-8 is not read"))?;
        let name = match title.replace("\"\"", "\"") {
            title if title.is_empty() => format!("column{column}"),
            title => title,
        };
        let free = |name: &String| !names.iter().any(|other| other.eq_ignore_ascii_case(name));
        let numbered = (1..).map(|n| format!("{name}_{n}"));
        let name = std::iter::once(name.clone()).chain(numbered).find(free);
        names.extend(name);
    }
    Ok(names)
}

/// The first place in `bytes` after a newline from where its rows are of `dialect`.
fn row_start(bytes: &[u8], dialect: &Dialect) -> Option<usize> {
    let newlines = bytes.iter().enumerate().filter(|(_, &byte)| byte == b'\n');
    newlines.map(|(at, _)| at + 1).find(|&at| {
        let found = find_rows(&bytes[at..], dialect, &[], &mut Spans::new(0, 0), CUT_ROWS);
        found.is_ok_and(|found| found.rows > 0)
    })
}

/// The columns, of text where no sample has a value.
fn leaves(names: Vec<String>, kinds: Kinds) -> Vec<Leaf> {
    let leaf = |(name, kind): (String, Option<Kind>)| {
        let (physical, logical) = kind.unwrap_or(Kind::Text).types();
        Leaf {
            name,
            physical,
            type_length: None,
            logical,
            max_def: 1,
            max_rep: 0,
        }
    };
    names.into_iter().zip(kinds.0).map(leaf).collect()
}

#[cfg(test)]
mod tests;
