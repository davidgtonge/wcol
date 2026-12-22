//! A CSV file as a table of row groups: its dialect, columns and types from samples of it, and
//! its splits, each from a row's start to another's. A split is planned as a row group whose
//! every column chunk is the whole split, so units, claims and shapes are as for Parquet. It has
//! no statistics, and its rows are an estimate: a footer answer must not count them.

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::tasks::scan::csv::lines::{find_rows, Dialect, Spans};
use wcol_exec::tasks::scan::csv::values::Kind;
use wcol_parquet::footer;
use wcol_parquet::footer_plan::{Chunk, Leaf};
use wcol_parquet::Plan;

/// The bytes read from the file's start, and from each place it may be cut.
const HEAD_BYTES: u64 = 1 << 20;
const CUT_BYTES: u64 = 64 << 10;
/// The most rows of a sample whose fields say the columns' types.
const SAMPLE_ROWS: usize = 2048;
/// The rows after a cut that must be of the dialect for it to be a row's start.
const CUT_ROWS: usize = 8;

const DELIMITERS: [u8; 4] = [b',', b'|', b';', b'\t'];
const QUOTE: u8 = b'"';

/// Whether `table` is of a CSV file. Lab: a chunk of one declares no encodings; for main, a
/// table should say its format.
pub fn is_csv(table: &Plan) -> bool {
    (table.chunks.first()).is_some_and(|chunk| chunk.pages.encodings.is_none())
}

/// The table of the CSV file of `file_bytes` bytes that `read` reads at an offset, cut into
/// splits of about `split_bytes`.
pub fn plan_csv(
    file_bytes: u64,
    split_bytes: u64,
    mut read: impl FnMut(u64, usize) -> WcolResult<Vec<u8>>,
) -> WcolResult<(Plan, Dialect)> {
    let mut sample = |at: u64, most: u64| {
        let len = most.min(file_bytes - at);
        read(at, len as usize)
    };
    let mut head = sample(0, HEAD_BYTES)?;
    if head.len() as u64 == file_bytes && head.last() != Some(&b'\n') {
        head.push(b'\n');
    }
    let bom = head.starts_with(b"\xEF\xBB\xBF");
    let first = if bom { 3 } else { 0 };
    let dialect = dialect(&head[first..], file_bytes)
        .ok_or_else(|| bad_input("CSV: no delimiter gives its first rows the same fields"))?;
    let rows = fields(&head[first..], &dialect);
    let (names, rows) = match rows.as_slice() {
        [titles, rest @ ..] if titled(titles, rest) => (Some(titles), rest),
        rows => (None, rows),
    };
    let mut start = first as u64;
    if names.is_some() {
        let mut none = Spans::new(0, 0);
        let row = find_rows(&head[first..], &dialect, &[], &mut none, 1);
        start += row.map_or(0, |row| row.bytes) as u64;
    }
    let mut kinds = vec![Candidates::default(); dialect.columns as usize];
    narrow(&mut kinds, rows);
    let mut starts = vec![start];
    let mut place = start + split_bytes;
    while place < file_bytes {
        let window = sample(place, CUT_BYTES)?;
        if let Some(at) = row_start(&window, &dialect) {
            starts.push(place + at as u64);
            narrow(&mut kinds, &fields(&window[at..], &dialect));
        }
        place += split_bytes;
    }
    let row_bytes = (head.len() as u64 / (rows.len() as u64).max(1)).max(1);
    let ends = starts[1..].iter().copied().chain([file_bytes]);
    let splits: Vec<(u64, u64)> = (starts.iter().zip(ends))
        .map(|(&start, end)| (start, end - start))
        .filter(|&(_, len)| len > 0)
        .collect();
    Ok((
        table(&column_names(names, &dialect), &kinds, &splits, row_bytes),
        dialect,
    ))
}

fn bad_input(why: &'static str) -> WcolError {
    WcolError::new(ErrorClass::BadInput, why)
}

/// The dialect that gives every whole row of `head` the same fields, and the most of them.
fn dialect(head: &[u8], file_bytes: u64) -> Option<Dialect> {
    DELIMITERS
        .into_iter()
        .filter_map(|delimiter| {
            let of = |columns| Dialect {
                delimiter,
                quote: QUOTE,
                columns,
                file_bytes,
            };
            let mut spans = Spans::new(0, 0);
            // Its first row's fields, as a dialect of no fields finds it malformed.
            let columns = match find_rows(head, &of(0), &[], &mut spans, 1) {
                Err(wcol_exec::tasks::scan::csv::lines::Malformed::Fields { found, .. }) => found,
                _ => return None,
            };
            let rows = find_rows(head, &of(columns), &[], &mut spans, usize::MAX).ok()?;
            (rows.rows > 0).then_some(of(columns))
        })
        // The first of the most.
        .reduce(|best, next| {
            if next.columns > best.columns {
                next
            } else {
                best
            }
        })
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
        let field = field.strip_suffix(b"\r").unwrap_or(field);
        match field {
            [b'"', inner @ .., b'"'] => inner,
            field => field,
        }
    };
    let row = |row| (0..wanted.len()).map(|column| field(row, column)).collect();
    (0..found.rows).map(row).collect()
}

/// The kinds that read every field of a column so far, by [`Kind::ALL`], and whether it had any.
#[derive(Clone, Copy)]
struct Candidates {
    reads: [bool; Kind::ALL.len()],
    seen: bool,
}

impl Default for Candidates {
    fn default() -> Self {
        Self {
            reads: [true; Kind::ALL.len()],
            seen: false,
        }
    }
}

impl Candidates {
    fn kind(&self) -> Kind {
        let mut kinds = Kind::ALL.into_iter().zip(self.reads);
        match kinds.find(|&(_, reads)| reads) {
            Some((kind, _)) if self.seen => kind,
            _ => Kind::Text,
        }
    }
}

fn narrow(columns: &mut [Candidates], rows: &[Vec<&[u8]>]) {
    for row in rows {
        for (column, field) in columns.iter_mut().zip(row) {
            if field.is_empty() {
                continue;
            }
            column.seen = true;
            for (reads, kind) in column.reads.iter_mut().zip(Kind::ALL) {
                *reads = *reads && kind.reads(field);
            }
        }
    }
}

/// Whether `first` names the columns of `rest`: one of its fields does not read as its column's
/// kind, or every column is text.
fn titled(first: &[&[u8]], rest: &[Vec<&[u8]>]) -> bool {
    let mut columns = vec![Candidates::default(); first.len()];
    narrow(&mut columns, rest);
    let kinds: Vec<Kind> = columns.iter().map(Candidates::kind).collect();
    let mistyped = (kinds.iter().zip(first)).any(|(kind, field)| !kind.reads(field));
    mistyped || kinds.iter().all(|&kind| kind == Kind::Text)
}

/// The columns' names: a title seen before gets `_1`, `_2` after it, and a column without one is
/// `column` and its number.
fn column_names(titles: Option<&Vec<&[u8]>>, dialect: &Dialect) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for column in 0..dialect.columns as usize {
        let title = titles.map_or(&[][..], |titles| titles[column]);
        let name = match title {
            [] => format!("column{column}"),
            title => String::from_utf8_lossy(title).into_owned(),
        };
        let free = |name: &String| !names.contains(name);
        let numbered = (1..).map(|n| format!("{name}_{n}"));
        let name = std::iter::once(name.clone()).chain(numbered).find(free);
        names.extend(name);
    }
    names
}

/// The first place in `window` after a newline from where its rows are of `dialect`.
fn row_start(window: &[u8], dialect: &Dialect) -> Option<usize> {
    let newlines = window.iter().enumerate().filter(|(_, &byte)| byte == b'\n');
    newlines.map(|(at, _)| at + 1).find(|&at| {
        let found = find_rows(&window[at..], dialect, &[], &mut Spans::new(0, 0), CUT_ROWS);
        found.is_ok_and(|found| found.rows > 0)
    })
}

fn table(names: &[String], kinds: &[Candidates], splits: &[(u64, u64)], row_bytes: u64) -> Plan {
    let leaves: Vec<Leaf> = (names.iter().zip(kinds))
        .map(|(name, candidates)| {
            let (physical, logical) = candidates.kind().types();
            Leaf {
                name: name.clone(),
                physical,
                type_length: None,
                logical,
                max_def: 1,
                max_rep: 0,
            }
        })
        .collect();
    let row_groups: Vec<u64> = splits
        .iter()
        .map(|&(_, len)| len.div_ceil(row_bytes))
        .collect();
    let chunk = |row_group: usize, leaf: usize| Chunk {
        leaf: leaf as u32,
        row_group: row_group as u32,
        pages: footer::Chunk {
            start: splits[row_group].0,
            len: splits[row_group].1,
            uncompressed: splits[row_group].1,
            dictionary: None,
            codec: 0,
            encodings: None,
        },
        has_page_index: false,
        min_i64: None,
        max_i64: None,
        distinct_count: None,
        null_count: None,
    };
    Plan {
        rows: row_groups.iter().sum(),
        chunks: (0..splits.len())
            .flat_map(|group| (0..leaves.len()).map(move |leaf| (group, leaf)))
            .map(|(group, leaf)| chunk(group, leaf))
            .collect(),
        min_bytes: Default::default(),
        max_bytes: Default::default(),
        leaves,
        row_groups,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan(text: &str, split_bytes: u64) -> (Plan, Dialect) {
        let read = |at: u64, len: usize| Ok(text.as_bytes()[at as usize..][..len].to_vec());
        plan_csv(text.len() as u64, split_bytes, read).unwrap()
    }

    fn columns(text: &str) -> Vec<(String, i32)> {
        let (plan, _) = plan(text, 1 << 20);
        let leaves = plan.leaves.into_iter();
        leaves.map(|leaf| (leaf.name, leaf.physical)).collect()
    }

    /// A first row that does not read as its columns' types names them, as DuckDB has it.
    #[test]
    fn titles_delimiter_and_types_come_from_the_rows() {
        let named = |names: [(&str, i32); 3]| names.map(|(name, ty)| (name.to_string(), ty));
        assert_eq!(
            columns("a;b;b\n1;1,5;2020-01-02\n;x;\n"),
            named([("a", 2), ("b", 6), ("b_1", 1)])
        );
        assert_eq!(
            columns("1,2,007\n2,3.5,008\n"),
            named([("column0", 2), ("column1", 5), ("column2", 6)])
        );
    }

    /// Splits cover the file after its titles, each from a row's start, none from a line break
    /// inside quotes.
    #[test]
    fn splits_start_at_rows() {
        let row = |i: usize| match i % 3 {
            0 => format!("{i},\"two\nlines, and a comma\"\n"),
            _ => format!("{i},plain\n"),
        };
        let rows: Vec<String> = (0..500).map(row).collect();
        let text = format!("n,text\n{}", rows.concat());
        let (plan, _) = plan(&text, 100);
        let splits: Vec<(u64, u64)> = (plan.chunks.iter())
            .filter(|chunk| chunk.leaf == 0)
            .map(|chunk| (chunk.pages.start, chunk.pages.len))
            .collect();
        assert!(splits.len() > 50);
        let mut at = "n,text\n".len() as u64;
        let starts: Vec<u64> = rows
            .iter()
            .scan(at, |at, row| {
                let start = *at;
                *at += row.len() as u64;
                Some(start)
            })
            .collect();
        for (start, len) in splits {
            assert_eq!(start, at);
            assert!(starts.contains(&start));
            at += len;
        }
        assert_eq!(at, text.len() as u64);
    }
}
