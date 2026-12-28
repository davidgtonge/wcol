//! Text computed columns, each value mapped ([`TextMap`]): `REGEXP_REPLACE`, compiled once when
//! its scan opens, `LOWER`, `UPPER`, `TRIM`, `REPLACE`, `SUBSTRING` and `MD5`. A dictionary column's
//! rows keep a dictionary: a map is applied once an entry, the rows keeping their ids. Plain
//! rows are written, a batch at a time, into buffers that are sized once a batch for the most
//! it can write, so no row grows them; a replacement the automata run runs once on each value a
//! batch's plain rows repeat, and the later rows copy what it wrote. A replacement and a regex
//! search bytes, UTF-8 or not, as LIKE does, and MD5 is of bytes; the other maps need UTF-8 text.

use std::sync::Arc;

use wcol_aggregate::Fold;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::mask::is_set;
use wcol_data::{text_end, utf8_span, DictEntries, DictionaryId, Entries, WcolBatch, WcolColumn};

use crate::program::compute::{Ends, Matches, TextMap};
pub(crate) use regex::REGEX_BYTES;
pub use regex::{parses, Regex, RegexError, Replace};

/// The most a map writes for values of `len` bytes in all: `len` times `times / per`, plus
/// `text` a value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Growth {
    times: usize,
    per: usize,
    text: usize,
}

impl Growth {
    /// The bound of `map`. A replacement writes the value's bytes outside the match, each
    /// group the rewrite names, at most the match, and the rewrite's own bytes: so with `n`
    /// groups named, at most `max(1, n)` times the value besides the rewrite. It counts each
    /// backslash as a group, so it holds whether or not the rewrite parses. Of all matches, there
    /// is at most one for each byte and one more, each writing the rewrite's bytes. A code point's
    /// other case is at most half again as long, two bytes for three, `REPLACE` writes at most
    /// `to` for each `from` of a value, an affix its own bytes once a value, and MD5 its digits
    /// alone.
    pub fn of(map: &TextMap) -> Self {
        let times = |times, per| Self {
            times,
            per,
            text: 0,
        };
        match map {
            TextMap::RegexpReplace {
                replacement,
                matches,
                ..
            } => {
                let groups = replacement.bytes().filter(|&b| b == b'\\').count();
                let each = match matches {
                    Matches::First => 0,
                    Matches::All => replacement.len(),
                };
                Self {
                    text: replacement.len(),
                    ..times(groups.max(1) + each, 1)
                }
            }
            TextMap::Lower | TextMap::Upper => times(3, 2),
            TextMap::Replace { from, to } if to.len() > from.len() && !from.is_empty() => {
                times(to.len(), from.len())
            }
            TextMap::Md5 => Self {
                text: md5::DIGITS,
                ..times(0, 1)
            },
            TextMap::Trim { .. }
            | TextMap::Replace { .. }
            | TextMap::Substring { .. }
            | TextMap::SplitPart { .. } => times(1, 1),
            TextMap::Affix { before, after } => Self {
                text: before.len() + after.len(),
                ..times(1, 1)
            },
        }
    }

    /// The most `rows` values of `len` bytes in all become.
    pub fn most(self, len: usize, rows: usize) -> Option<usize> {
        (len.checked_mul(self.times)?.div_ceil(self.per)).checked_add(rows.checked_mul(self.text)?)
    }
}

/// A text column: what it computes, and the buffers its rows go to, kept across batches.
pub struct Text {
    map: Map,
    growth: Growth,
    /// Plain rows: a leading 0, then each row's end in `bytes`.
    offsets: Vec<u32>,
    bytes: Vec<u8>,
    /// A replacement's plain rows: the first row of each value in the batch ([`first_seen`]);
    /// none for a map cheaper than finding a value's first row ([`Map::repeats_cost`]).
    seen: Vec<u32>,
    held: Held,
}

/// A [`TextMap`], its pattern compiled.
enum Map {
    /// The first match. Boxed: its two engines and their caches are large.
    ReplaceFirst(Box<Replace>),
    /// Each match.
    ReplaceAll(Box<Replace>),
    Lower,
    Upper,
    Md5,
    Trim {
        ends: Ends,
        of: CharSet,
    },
    Replace {
        from: String,
        to: String,
    },
    Substring {
        skip: usize,
        length: Option<usize>,
    },
    SplitPart {
        separator: String,
        part: i64,
    },
    Affix {
        before: String,
        after: String,
    },
}

impl Map {
    fn new(map: &TextMap) -> WcolResult<Self> {
        Ok(match map {
            TextMap::RegexpReplace {
                pattern,
                replacement,
                matches,
            } => {
                let replace = Box::new(Replace::new(pattern, replacement)?);
                match matches {
                    Matches::First => Self::ReplaceFirst(replace),
                    Matches::All => Self::ReplaceAll(replace),
                }
            }
            TextMap::Lower => Self::Lower,
            TextMap::Upper => Self::Upper,
            TextMap::Md5 => Self::Md5,
            TextMap::Trim { ends, of } => Self::Trim {
                ends: *ends,
                of: CharSet::new(of),
            },
            TextMap::Replace { from, to } => Self::Replace {
                from: from.clone(),
                to: to.clone(),
            },
            &TextMap::Substring { start, length } => Self::Substring {
                skip: (start.checked_sub(1)).ok_or("SUBSTRING from before the first code point")?
                    as usize,
                length: length.map(|length| length as usize),
            },
            TextMap::SplitPart { separator, part } => Self::SplitPart {
                separator: separator.clone(),
                part: *part,
            },
            TextMap::Affix { before, after } => Self::Affix {
                before: before.clone(),
                after: after.clone(),
            },
        })
    }

    /// Whether mapping a value costs more than finding the batch's row that mapped it before
    /// ([`first_seen`]): only for a replacement the automata run, about five times the cost
    /// of a planned one.
    fn repeats_cost(&self) -> bool {
        matches!(self, Self::ReplaceFirst(replace) | Self::ReplaceAll(replace)
            if !replace.regex.planned())
    }

    /// `value` mapped, onto `out`: the map is matched once a value, and its loop over the
    /// value's bytes is its own. A replacement and MD5 take any bytes; the others need UTF-8.
    fn map_into(&mut self, value: &[u8], out: &mut Vec<u8>) -> WcolResult<()> {
        match self {
            Self::ReplaceFirst(replace) => replace.replace_first(value, out),
            Self::ReplaceAll(replace) => replace.replace_all(value, out),
            Self::Lower => cased_into(utf8(value)?, out, u8::to_ascii_lowercase, lower),
            Self::Upper => cased_into(utf8(value)?, out, u8::to_ascii_uppercase, upper),
            Self::Md5 => out.extend_from_slice(&md5::hex(value)),
            Self::Trim { ends, of } => {
                let (value, stripped) = (utf8(value)?, |c| of.contains(c));
                let kept = match ends {
                    Ends::Both => value.trim_matches(stripped),
                    Ends::Start => value.trim_start_matches(stripped),
                    Ends::End => value.trim_end_matches(stripped),
                };
                out.extend_from_slice(kept.as_bytes());
            }
            Self::Replace { from, to } => replaced_into(utf8(value)?, from, to, out),
            &mut Self::Substring { skip, length } => {
                let value = utf8(value)?;
                let rest = &value[char_start(value, skip)..];
                let end = length.map_or(rest.len(), |length| char_start(rest, length));
                out.extend_from_slice(&rest.as_bytes()[..end]);
            }
            Self::SplitPart { separator, part } => {
                let piece = split_part(utf8(value)?, separator, *part);
                out.extend_from_slice(piece.as_bytes());
            }
            Self::Affix { before, after } => {
                out.extend_from_slice(before.as_bytes());
                out.extend_from_slice(utf8(value)?.as_bytes());
                out.extend_from_slice(after.as_bytes());
            }
        }
        Ok(())
    }
}

/// `value` with each code point cased by `wide`, and an ASCII one by `ascii`, onto `out`.
fn cased_into(value: &str, out: &mut Vec<u8>, ascii: fn(&u8) -> u8, wide: fn(char) -> char) {
    let mut rest = value;
    while !rest.is_empty() {
        let plain = (rest.bytes()).position(|byte| !byte.is_ascii());
        let plain = plain.unwrap_or(rest.len());
        out.extend(rest.as_bytes()[..plain].iter().map(ascii));
        let mut chars = rest[plain..].chars();
        if let Some(c) = chars.next() {
            out.extend_from_slice(wide(c).encode_utf8(&mut [0; 4]).as_bytes());
        }
        rest = chars.as_str();
    }
}

/// `c` in upper case as DuckDB gives it: one code point, Unicode's simple mapping. Rust's full
/// mapping is it where it is one code point. Of those it expands, ß takes ẞ, as DuckDB's does,
/// a Greek letter with ypogegrammeni its title case, Unicode's simple upper case, and the rest
/// themselves.
fn upper(c: char) -> char {
    let mut upper = c.to_uppercase();
    match (upper.next(), upper.next()) {
        (Some(one), None) => one,
        _ => match c {
            'ß' => 'ẞ',
            '\u{1F80}'..='\u{1F87}' | '\u{1F90}'..='\u{1F97}' | '\u{1FA0}'..='\u{1FA7}' => {
                char::from_u32(c as u32 + 8).unwrap_or(c)
            }
            'ᾳ' | 'ῃ' | 'ῳ' => char::from_u32(c as u32 + 9).unwrap_or(c),
            _ => c,
        },
    }
}

/// `c` in lower case as DuckDB gives it: Rust's full mapping, which expands İ alone, to i and
/// a combining dot, where Unicode's simple mapping is i.
fn lower(c: char) -> char {
    let mut lower = c.to_lowercase();
    lower.next().unwrap_or(c)
}

/// The code points a TRIM strips. An ASCII one is a bit to test; the others are searched as
/// `char`s, a tenth of what decoding them from a text costs a value.
struct CharSet {
    ascii: u128,
    others: Vec<char>,
}

impl CharSet {
    fn new(of: &str) -> Self {
        let (ascii, others): (Vec<char>, _) = of.chars().partition(char::is_ascii);
        let ascii = (ascii.into_iter()).fold(0, |bits, c| bits | 1u128 << c as u32);
        Self { ascii, others }
    }

    fn contains(&self, c: char) -> bool {
        match c.is_ascii() {
            true => self.ascii >> c as u32 & 1 != 0,
            false => self.others.contains(&c),
        }
    }
}

/// `value` with each `from`, left to right, replaced by `to`, onto `out`: an empty `from`
/// replaces nothing.
fn replaced_into(value: &str, from: &str, to: &str, out: &mut Vec<u8>) {
    let mut done = 0;
    if !from.is_empty() {
        for (at, _) in value.match_indices(from) {
            out.extend_from_slice(&value.as_bytes()[done..at]);
            out.extend_from_slice(to.as_bytes());
            done = at + from.len();
        }
    }
    out.extend_from_slice(&value.as_bytes()[done..]);
}

/// The piece of `value` that [`TextMap::SplitPart`] of `separator` and `part` gives.
fn split_part<'a>(value: &'a str, separator: &str, part: i64) -> &'a str {
    // Past `usize`, past every value's pieces.
    let nth = usize::try_from(part.unsigned_abs()).unwrap_or(usize::MAX);
    let Some(skip) = nth.checked_sub(1) else {
        return "";
    };
    if separator.is_empty() {
        let mut chars = value.char_indices();
        let found = match part > 0 {
            true => chars.nth(skip),
            false => chars.nth_back(skip),
        };
        return found.map_or("", |(at, c)| &value[at..at + c.len_utf8()]);
    }
    // Counted from the first, as `rsplit` would pair overlapping separators from the end.
    let skip = match part > 0 {
        true => Some(skip),
        false => value.split(separator).count().checked_sub(nth),
    };
    let piece = skip.and_then(|skip| value.split(separator).nth(skip));
    piece.unwrap_or("")
}

/// Where `value`'s code point after the first `skip` starts: its end if it has no more.
fn char_start(value: &str, skip: usize) -> usize {
    (value.char_indices().nth(skip)).map_or(value.len(), |(at, _)| at)
}

/// How a text column holds the last batch's rows.
enum Held {
    /// In its offsets and bytes.
    Plain,
    /// Over `dictionary` by the input's ids, derived from the input dictionary `from` and
    /// kept while the input's batches have it.
    Mapped {
        from: DictionaryId,
        dictionary: DictEntries,
    },
}

/// A text column's last batch, as a batch lends it.
pub(crate) enum TextView<'a> {
    Plain {
        offsets: &'a [u32],
        bytes: &'a [u8],
    },
    /// Over `dictionary`, by the input's ids.
    Mapped {
        dictionary: &'a DictEntries,
    },
}

impl Text {
    /// `map` over batches of up to `batch_rows` rows.
    pub fn new(map: &TextMap, batch_rows: usize) -> WcolResult<Self> {
        let (growth, map) = (Growth::of(map), Map::new(map)?);
        let seen = match map.repeats_cost() {
            true => seen_slots(batch_rows),
            false => 0,
        };
        Ok(Self {
            map,
            growth,
            offsets: vec![0; batch_rows + 1],
            bytes: Vec::new(),
            seen: vec![0; seen],
            held: Held::Plain,
        })
    }

    /// The last batch's `rows` rows.
    pub fn view(&self, rows: usize) -> TextView<'_> {
        match &self.held {
            Held::Plain => TextView::Plain {
                offsets: &self.offsets[..rows + 1],
                bytes: &self.bytes,
            },
            Held::Mapped { dictionary, .. } => TextView::Mapped { dictionary },
        }
    }

    /// Compute `batch`'s rows that `selected` keeps (all without) from `input`, column
    /// `column`'s input, their presence into `present`; a mapped dictionary's rows are its input's
    /// ids and presence, so it writes neither.
    pub fn compute(
        &mut self,
        column: u32,
        input: WcolColumn<'_>,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
        present: &mut [u8],
    ) -> WcolResult<()> {
        let rows = batch.row_count;
        match input {
            WcolColumn::DictId {
                column, dictionary, ..
            } => {
                let from = batch.dictionary_id(column, dictionary);
                if !matches!(self.held, Held::Mapped { from: had, .. } if had == from) {
                    self.held = Held::Plain;
                    let dictionary = mapped(&mut self.map, self.growth, dictionary.as_entries())?;
                    self.held = Held::Mapped { from, dictionary };
                }
                Ok(())
            }
            WcolColumn::Utf8 {
                offsets,
                lengths,
                bytes,
                present: valued,
                ..
            } => {
                self.held = Held::Plain;
                let span = |row: usize| utf8_span(offsets, lengths, bytes, row);
                let (map, growth) = (&mut self.map, self.growth);
                let keep = |row: usize| {
                    valued[row] != 0 && selected.is_none_or(|words| is_set(words, row))
                };
                let len = sum((0..rows)
                    .filter(|&row| keep(row))
                    .map(|row| span(row).len()));
                let past = "a batch's mapped text past memory";
                let most = len
                    .and_then(|len| growth.most(len, rows))
                    .ok_or(WcolError::new(ErrorClass::Refused, past))?;
                let seen = &mut self.seen;
                seen.fill(0);
                write_rows(
                    &mut self.offsets,
                    &mut self.bytes,
                    rows,
                    most,
                    |row, out, ends| {
                        if !keep(row) {
                            return Ok(());
                        }
                        let value = span(row);
                        let first = match seen.is_empty() {
                            true => None,
                            false => first_seen(seen, value, row, span),
                        };
                        match first {
                            Some(first) => out
                                .extend_from_within(ends[first] as usize..ends[first + 1] as usize),
                            None => map.map_into(value, out)?,
                        }
                        Ok(())
                    },
                )?;
                present[..rows].copy_from_slice(&valued[..rows]);
                Ok(())
            }
            WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => {
                Err(format!("computed column {column} needs text").into())
            }
        }
    }
}

fn sum(lens: impl Iterator<Item = usize>) -> Option<usize> {
    lens.into_iter().try_fold(0usize, usize::checked_add)
}

fn utf8(bytes: &[u8]) -> WcolResult<&str> {
    std::str::from_utf8(bytes).map_err(|_| {
        WcolError::new(
            ErrorClass::BadInput,
            "a text function of text that is not UTF-8",
        )
    })
}

/// Empty `bytes` with room for `most`: a batch larger than any before takes a new buffer, so
/// its bytes are never copied, and the old one is freed first, so the two are never held at
/// once. The room is at least a byte, so a batch of empty values points into the buffer: an
/// unallocated one's address dangles, and glibc's AVX-512 memcmp, comparing two rows' values,
/// faults on it even for no bytes, suppressed but slowly.
pub(super) fn make_room(bytes: &mut Vec<u8>, most: usize) {
    let room = most.max(1);
    bytes.clear();
    if bytes.capacity() < room {
        *bytes = Vec::new();
        *bytes = Vec::with_capacity(room);
    }
}

/// Each of `rows` rows' bytes from `write` into `bytes`, its ends after a 0 into `offsets`:
/// `write` has the offsets of the rows before it. Room for `most` is made first.
fn write_rows(
    offsets: &mut [u32],
    bytes: &mut Vec<u8>,
    rows: usize,
    most: usize,
    mut write: impl FnMut(usize, &mut Vec<u8>, &[u32]) -> WcolResult<()>,
) -> WcolResult<()> {
    text_end(most, "a batch of text past 4 GiB")?;
    make_room(bytes, most);
    offsets[0] = 0;
    for row in 0..rows {
        let (ends, next) = offsets.split_at_mut(row + 1);
        write(row, bytes, ends)?;
        // At most `most`, which fits a u32.
        next[0] = bytes.len() as u32;
    }
    Ok(())
}

/// The slots of a table of the first rows of each value in batches of `batch_rows` rows: at
/// least twice the rows, so a probe ends soon, and a power of two.
fn seen_slots(batch_rows: usize) -> usize {
    (2 * batch_rows).next_power_of_two()
}

/// Bytes [`first_seen`]'s table takes for batches of `batch_rows` rows.
pub(crate) fn seen_bytes(batch_rows: usize) -> usize {
    seen_slots(batch_rows) * size_of::<u32>()
}

/// The first row before `row` of the batch whose value, as `span` gives it, is `value`; else
/// `None`, and `row` is `value`'s first. `seen` is [`seen_slots`] for the batch's rows, empty
/// (0) or a first row plus one, by the value's hash and then the next slots in turn.
fn first_seen<'a>(
    seen: &mut [u32],
    value: &[u8],
    row: usize,
    span: impl Fn(usize) -> &'a [u8],
) -> Option<usize> {
    let mask = seen.len() - 1;
    let mut at = Fold::START.string(value).finish() as usize & mask;
    loop {
        match seen[at] as usize {
            0 => {
                // A batch's rows fit the offsets' u32.
                seen[at] = row as u32 + 1;
                return None;
            }
            first if span(first - 1) == value => return Some(first - 1),
            _ => at = (at + 1) & mask,
        }
    }
}

/// `entries`, each mapped by `map`, which `growth` bounds, as dictionary entries.
fn mapped(map: &mut Map, growth: Growth, entries: Entries<'_>) -> WcolResult<DictEntries> {
    let Entries::Bytes(ends, _) = entries else {
        return Err("a text function of a column that is not text".into());
    };
    let len = ends.last().map_or(0, |&end| end as usize);
    let past = "a dictionary's mapped text past 4 GiB";
    let most = (growth.most(len, ends.len())).ok_or(WcolError::new(ErrorClass::Refused, past))?;
    text_end(most, past)?;
    let mut out_ends = Vec::with_capacity(ends.len());
    let mut out = Vec::with_capacity(most);
    for at in 0..ends.len() {
        let value = entries
            .bytes(at)
            .ok_or("a dictionary entry past its bytes")?;
        map.map_into(value, &mut out)?;
        // At most `most`, which fits a u32.
        out_ends.push(out.len() as u32);
    }
    Ok(DictEntries::Bytes {
        ends: Arc::new(out_ends),
        bytes: Arc::new(out),
    })
}

mod md5;
mod plan;
mod regex;
#[cfg(test)]
mod tests;
