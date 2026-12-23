//! The rows and fields of CSV bytes. Each 64-byte block becomes a bit mask for each character
//! that matters; the wanted fields are then found by counting delimiters, not by visiting them,
//! so a column no query reads costs a share of a population count.

use memchr::memrchr;

use crate::tasks::scan::program::csv::Dialect;

pub const QUOTE: u8 = b'"';

const BLOCK: usize = 64;

/// Where the wanted fields of a batch's rows are, by wanted field: each row's first byte and
/// length, quotes included.
pub struct Spans {
    pub starts: Vec<Vec<u32>>,
    pub lengths: Vec<Vec<u32>>,
}

impl Spans {
    pub fn new(wanted: usize, rows: usize) -> Self {
        let column = vec![0; rows];
        Self {
            starts: vec![column.clone(); wanted],
            lengths: vec![column; wanted],
        }
    }
}

/// The whole rows found, and the bytes they take.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Found {
    pub rows: usize,
    pub bytes: usize,
}

/// A row that is not of the dialect, and where it starts or its quote is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Malformed {
    Fields {
        at: usize,
        found: u32,
    },
    /// A quote inside a field, neither doubled nor around it.
    Quote {
        at: usize,
    },
}

impl Malformed {
    /// Where it is in `bytes`, whose rows are `dialect`'s, and what is wrong there.
    pub fn describe(self, bytes: &[u8], dialect: &Dialect) -> (usize, String) {
        match self {
            Self::Fields { at, found } => {
                let columns = dialect.columns;
                let row = format!("a row of {found} fields, where rows have {columns}");
                (at, row)
            }
            Self::Quote { at } => {
                // It may be the quote that opens again after one that closed too soon.
                let quotes = [Some(at), memrchr(QUOTE, &bytes[..at])];
                let mut before = quotes.into_iter().flatten().map(|at| &bytes[..at]);
                let escaped = before.any(|bytes| bytes.ends_with(b"\\"));
                let quote = match escaped {
                    true => "a quote after a backslash: a quote in a field must be doubled",
                    false => "a quote inside a field, neither doubled nor around it",
                };
                (at, quote.into())
            }
        }
    }
}

/// The first rows of `bytes`, at most `most`, which start at a row's start: the spans of their
/// `wanted` fields, ascending. A line of nothing is no row, unless rows have one field.
pub fn find_rows(
    bytes: &[u8],
    dialect: &Dialect,
    wanted: &[u32],
    spans: &mut Spans,
    most: usize,
) -> Result<Found, Malformed> {
    let mut found = Found { rows: 0, bytes: 0 };
    // All ones inside quotes.
    let mut inside = 0u64;
    // Bit 0: whether the byte before the block may stand before a field's opening quote.
    let mut before = 1u64;
    let mut row = Row::new(wanted, 0);
    for at in (0..bytes.len()).step_by(BLOCK) {
        let mut tail = [0; BLOCK];
        let block = match bytes[at..].first_chunk() {
            Some(block) => block,
            None => {
                tail[..bytes.len() - at].copy_from_slice(&bytes[at..]);
                &tail
            }
        };
        let quotes = equal(block, QUOTE);
        let mut delimiters = equal(block, dialect.delimiter);
        let mut newlines = equal(block, b'\n');
        if quotes | inside != 0 {
            let quoted = prefix_xor(quotes) ^ inside;
            delimiters &= !quoted;
            newlines &= !quoted;
            // A quote opens after a field's end, or after the quote it escapes.
            let may_open = ((delimiters | newlines | quotes) << 1) | before;
            let stray = quotes & quoted & !may_open;
            if stray != 0 {
                let at = at + stray.trailing_zeros() as usize;
                return Err(Malformed::Quote { at });
            }
            inside = ((quoted as i64) >> 63) as u64;
        }
        before = (delimiters | newlines | quotes) >> 63;
        loop {
            // The newline that ends the row, if the block has it, and the row's delimiters.
            let newline = newlines & newlines.wrapping_neg();
            let ends = delimiters & newline.wrapping_sub(1);
            row.take(at, ends, newline, wanted, spans, found.rows);
            if newline == 0 {
                break;
            }
            let end = at + newline.trailing_zeros() as usize;
            if row.delimiters + 1 == dialect.columns {
                found.rows += 1;
            } else if !blank(&bytes[row.start..end]) {
                return Err(Malformed::Fields {
                    at: row.start,
                    found: row.delimiters + 1,
                });
            }
            found.bytes = end + 1;
            if found.rows == most {
                return Ok(found);
            }
            row = Row::new(wanted, end + 1);
            delimiters &= !newline.wrapping_sub(1);
            newlines &= newlines - 1;
        }
    }
    Ok(found)
}

fn blank(line: &[u8]) -> bool {
    matches!(line, [] | [b'\r'])
}

/// The row being read: how far its delimiters have been counted, and the wanted field looked
/// for.
struct Row {
    start: usize,
    delimiters: u32,
    next: usize,
    /// Where the wanted field starts, once its start is found.
    field: Option<usize>,
}

impl Row {
    #[inline(always)]
    fn new(wanted: &[u32], start: usize) -> Self {
        Self {
            start,
            delimiters: 0,
            next: 0,
            field: (wanted.first() == Some(&0)).then_some(start),
        }
    }

    /// Count the row's delimiters in the block at `at`, up to its `newline` if that is not 0,
    /// and keep the spans of the wanted fields that end there, as row `out`.
    #[inline(always)]
    fn take(
        &mut self,
        at: usize,
        mut ends: u64,
        newline: u64,
        wanted: &[u32],
        spans: &mut Spans,
        out: usize,
    ) {
        let total = self.delimiters + ends.count_ones();
        let place = |bits: u64| at + bits.trailing_zeros() as usize;
        while let Some(&field) = wanted.get(self.next) {
            let start = match self.field {
                Some(start) => start,
                None => {
                    // It starts after delimiter `field - 1`.
                    if field > total {
                        break;
                    }
                    for _ in self.delimiters + 1..field {
                        ends &= ends - 1;
                    }
                    let start = place(ends) + 1;
                    ends &= ends - 1;
                    self.delimiters = field;
                    self.field = Some(start);
                    start
                }
            };
            let end = match (ends, newline) {
                (0, 0) => break,
                (0, newline) => place(newline),
                (ends, _) => place(ends),
            };
            spans.starts[self.next][out] = start as u32;
            spans.lengths[self.next][out] = (end - start) as u32;
            self.next += 1;
            self.field = None;
        }
        self.delimiters = total;
    }
}

/// Bit `i` set where `block[i]` is `byte`: a compare of the bytes, which compiles to vectors on
/// every target, then each eight bytes of 0 or 1 gathered into a byte by a multiply.
#[inline(always)]
fn equal(block: &[u8; BLOCK], byte: u8) -> u64 {
    let same: [u8; BLOCK] = std::array::from_fn(|i| u8::from(block[i] == byte));
    let (words, _) = same.as_chunks::<8>();
    words.iter().enumerate().fold(0, |mask, (i, word)| {
        let bits = u64::from_le_bytes(*word).wrapping_mul(0x0102_0408_1020_4080) >> 56;
        mask | (bits << (8 * i))
    })
}

/// Bit `i` set where `bits` has an odd number of bits up to and including `i`.
#[inline(always)]
fn prefix_xor(bits: u64) -> u64 {
    [1, 2, 4, 8, 16, 32]
        .into_iter()
        .fold(bits, |bits, by| bits ^ (bits << by))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str, columns: u32, wanted: &[u32]) -> Result<Vec<Vec<String>>, Malformed> {
        let dialect = Dialect {
            delimiter: b',',
            columns,
        };
        let mut spans = Spans::new(wanted.len(), 100);
        let found = find_rows(text.as_bytes(), &dialect, wanted, &mut spans, 100)?;
        let field = |row: usize, k: usize| {
            let start = spans.starts[k][row] as usize;
            text[start..start + spans.lengths[k][row] as usize].to_string()
        };
        let row = |row| (0..wanted.len()).map(|k| field(row, k)).collect();
        Ok((0..found.rows).map(row).collect())
    }

    /// Every field of rows of many widths, so that rows, fields and quotes cross blocks at
    /// every place, against a parser that reads a byte at a time.
    #[test]
    fn every_choice_of_columns_reads_the_fields_a_plain_parser_does() {
        let fields = [
            "",
            "7",
            "\"a,b\"",
            "\"x\"\"y\"",
            "\"\n\"",
            "long enough to cross",
        ];
        let mut text = String::new();
        let mut rows: Vec<Vec<&str>> = Vec::new();
        for r in 0..90 {
            let row: Vec<&str> = (0..4)
                .map(|c| fields[(r * 5 + c * c + r / 7) % 6])
                .collect();
            text.push_str(&row.join(","));
            text.push('\n');
            rows.push(row);
        }
        for choice in 0..16u32 {
            let wanted: Vec<u32> = (0..4).filter(|c| choice >> c & 1 == 1).collect();
            let expected: Vec<Vec<&str>> = rows
                .iter()
                .map(|row| wanted.iter().map(|&c| row[c as usize]).collect())
                .collect();
            assert_eq!(read(&text, 4, &wanted).unwrap(), expected, "{wanted:?}");
        }
    }

    #[test]
    fn rows_of_other_widths_and_stray_quotes_are_malformed() {
        let short = Malformed::Fields { at: 4, found: 1 };
        assert_eq!(read("1,2\n3\n", 2, &[0]), Err(short));
        assert_eq!(read("1,x\"y\n", 2, &[1]), Err(Malformed::Quote { at: 3 }));
        assert_eq!(
            read("1,2\n\n3,4\n", 2, &[0]).unwrap().len(),
            2,
            "a blank line"
        );
        assert_eq!(
            read("1\n\n3\n", 1, &[0]).unwrap().len(),
            3,
            "an empty field"
        );
        assert_eq!(
            read("1,2\n3,4", 2, &[0]).unwrap().len(),
            1,
            "no newline yet"
        );
    }
}
