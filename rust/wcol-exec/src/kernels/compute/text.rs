//! Text computed columns: `REGEXP_REPLACE` and `CASE WHEN`, each compiled once when its scan
//! opens. A dictionary column's rows keep a dictionary: a replacement is applied once an
//! entry, the rows keeping their ids, and a `CASE` adds its `ELSE` as one more entry and picks
//! each row's id. Plain rows are written, a batch at a time, into buffers that are sized once
//! a batch for the most it can write, so no row grows them; a replacement runs once on each
//! value a batch's plain rows repeat, and the later rows copy what it wrote.

use std::sync::Arc;

use regex_lite::{CaptureLocations, Regex, RegexBuilder};
use wcol_aggregate::Fold;
use wcol_data::catalog::CatalogColumn;
use wcol_data::mask::{clear_tail, is_set, words_for};
use wcol_data::{
    utf8_span, DictEntries, DictionaryId, DictionaryValues, Entries, WcolBatch, WcolColumn,
};
use wcol_predicate::Predicate;

use crate::kernels::filter::BatchFilter;

/// The most a pattern compiles to, as `regex-lite` counts it: its states, each at least 24
/// bytes, and their ranges and splits.
const PATTERN_BYTES: usize = 8 * 1024;
/// The most groups a pattern has, the match included: those a rewrite can name, `\0` to `\9`.
const MAX_GROUPS: usize = 10;
/// The most a compiled pattern holds: [`PATTERN_BYTES`], and its match cache, two sets of its
/// states holding two slots a group each and a stack of states, at most `(1 + groups) * 4 / 3`
/// times that.
pub const REGEX_BYTES: usize = 2 * MAX_GROUPS * PATTERN_BYTES;

/// `REGEXP_REPLACE(text, pattern, replacement)`: the first match replaced, as RE2 rewrites it.
pub struct Replace {
    regex: Regex,
    locations: CaptureLocations,
    rewrite: Vec<Part>,
    growth: Growth,
}

/// A piece of a rewrite: text as written, or a group of the match (0 is the whole match).
#[derive(Debug, PartialEq, Eq)]
enum Part {
    Text(Box<[u8]>),
    Group(usize),
}

/// The most a replacement writes for a value of `len` bytes: `len` times `times`, plus
/// `text`. It writes the value's bytes outside the match, each group the rewrite names, at
/// most the match, and the rewrite's own bytes, at most `text`: so with `n` groups named, at
/// most `max(1, n)` times the value besides `text`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Growth {
    times: usize,
    text: usize,
}

impl Growth {
    /// The bound of `replacement`, which counts each backslash as a group: so it holds
    /// whether or not `replacement` parses.
    pub fn of(replacement: &str) -> Self {
        let groups = replacement.bytes().filter(|&b| b == b'\\').count();
        Self {
            times: groups.max(1),
            text: replacement.len(),
        }
    }

    /// The most `rows` values of `len` bytes in all become.
    pub fn most(self, len: usize, rows: usize) -> Option<usize> {
        len.checked_mul(self.times)?
            .checked_add(rows.checked_mul(self.text)?)
    }
}

impl Replace {
    /// Compile `pattern` and parse `replacement`. A pattern `regex-lite` cannot compile, or
    /// whose matches could differ from RE2's (`regex-lite` folds ASCII case alone), is an
    /// error, as is one past [`PATTERN_BYTES`] or [`MAX_GROUPS`], so it holds at most
    /// [`REGEX_BYTES`]. So is a rewrite naming a group the pattern does not have, or a
    /// backslash before anything but a digit or a backslash: DuckDB then leaves every value as
    /// it is, and a replacement that does nothing is refused rather than run. The match cache
    /// is made here, by a first search, so matching rows allocates nothing.
    pub fn new(pattern: &str, replacement: &str) -> Result<Self, String> {
        if folds_case(pattern) {
            return Err("REGEXP_REPLACE ignoring case: only ASCII case would fold".into());
        }
        let regex = RegexBuilder::new(pattern)
            .size_limit(PATTERN_BYTES)
            .build()
            .map_err(|err| format!("REGEXP_REPLACE pattern: {err}"))?;
        if regex.captures_len() > MAX_GROUPS {
            return Err(format!(
                "REGEXP_REPLACE pattern with more than {} groups",
                MAX_GROUPS - 1
            ));
        }
        let mut locations = regex.capture_locations();
        regex.captures_read(&mut locations, "");
        Ok(Self {
            rewrite: rewrite(replacement, regex.captures_len())?,
            locations,
            regex,
            growth: Growth::of(replacement),
        })
    }

    /// `value` with its first match replaced, onto `out`; `value` itself when none matches.
    fn replace_into(&mut self, value: &str, out: &mut Vec<u8>) {
        let bytes = value.as_bytes();
        let Some(found) = self.regex.captures_read(&mut self.locations, value) else {
            out.extend_from_slice(bytes);
            return;
        };
        out.extend_from_slice(&bytes[..found.start()]);
        for part in &self.rewrite {
            match *part {
                Part::Text(ref text) => out.extend_from_slice(text),
                // A group the match leaves out is empty.
                Part::Group(group) => {
                    if let Some((start, end)) = self.locations.get(group) {
                        out.extend_from_slice(&bytes[start..end]);
                    }
                }
            }
        }
        out.extend_from_slice(&bytes[found.end()..]);
    }
}

/// Whether `pattern` sets the case-insensitive flag: `(?i)`, or `i` among other flags.
fn folds_case(pattern: &str) -> bool {
    pattern.match_indices("(?").any(|(at, _)| {
        pattern[at + 2..]
            .bytes()
            .take_while(|b| b.is_ascii_alphabetic())
            .any(|b| b == b'i')
    })
}

/// `replacement` as RE2 reads a rewrite: `\0` to `\9` name the match and its groups, of which
/// the pattern has `groups` (the match included), and `\\` is a backslash.
fn rewrite(replacement: &str, groups: usize) -> Result<Vec<Part>, String> {
    let mut parts = Vec::new();
    let mut text = Vec::new();
    let mut bytes = replacement.bytes();
    while let Some(byte) = bytes.next() {
        if byte != b'\\' {
            text.push(byte);
            continue;
        }
        match bytes.next() {
            Some(b'\\') => text.push(b'\\'),
            Some(digit @ b'0'..=b'9') => {
                let group = usize::from(digit - b'0');
                if group >= groups {
                    return Err(format!(
                        "REGEXP_REPLACE rewrite names group {group} of a pattern with {}",
                        groups - 1
                    ));
                }
                if !text.is_empty() {
                    parts.push(Part::Text(std::mem::take(&mut text).into()));
                }
                parts.push(Part::Group(group));
            }
            _ => {
                return Err(
                    "a backslash in a REGEXP_REPLACE rewrite comes before a digit or a backslash"
                        .into(),
                )
            }
        }
    }
    if !text.is_empty() {
        parts.push(Part::Text(text.into()));
    }
    Ok(parts)
}

/// `CASE WHEN when THEN ... ELSE otherwise END`: its predicates, the rows on which they all
/// held in the last batch, and its `ELSE`.
struct Case {
    when: BatchFilter,
    mask: Vec<u32>,
    otherwise: Option<Box<[u8]>>,
}

impl Case {
    /// Mark the rows `selected` keeps (all without) on which every predicate holds.
    fn mark(&mut self, batch: &WcolBatch<'_>, selected: Option<&[u32]>) -> Result<(), String> {
        let mask = &mut self.mask[..words_for(batch.row_count)];
        match selected {
            Some(words) => mask.copy_from_slice(&words[..mask.len()]),
            None => mask.fill(u32::MAX),
        }
        clear_tail(mask, batch.row_count);
        self.when.retain(batch, mask)
    }

    fn otherwise(&self) -> &[u8] {
        self.otherwise.as_deref().unwrap_or_default()
    }

    /// Each row's presence where the predicates hold, else whether there is an `ELSE`.
    fn nulls(&self, present: &[u8], out: &mut [u8]) {
        let otherwise = u8::from(self.otherwise.is_some());
        for (row, null) in out.iter_mut().enumerate() {
            *null = if is_set(&self.mask, row) {
                present[row]
            } else {
                otherwise
            };
        }
    }
}

enum Rule {
    Replace(Replace),
    Case(Case),
}

/// A text column: what it computes, and the buffers its rows go to, kept across batches.
pub struct Text {
    rule: Rule,
    /// Plain rows: a leading 0, then each row's end in `bytes`.
    offsets: Vec<u32>,
    bytes: Vec<u8>,
    /// A `CASE` over a dictionary: each row's id in the dictionary it derives.
    ids: Vec<u32>,
    /// A replacement's plain rows: the first row of each value in the batch ([`first_seen`]).
    seen: Vec<u32>,
    held: Held,
}

/// How a text column holds the last batch's rows.
enum Held {
    /// In its offsets and bytes.
    Plain,
    /// Over `dictionary`, derived from the input dictionary `from` and kept while the
    /// input's batches have it: by the input's ids when replaced, by its own when chosen.
    Replaced {
        from: DictionaryId,
        dictionary: DictionaryValues,
    },
    Chosen {
        from: DictionaryId,
        dictionary: DictionaryValues,
    },
}

/// A text column's last batch, as a batch lends it.
pub enum TextView<'a> {
    Plain {
        offsets: &'a [u32],
        bytes: &'a [u8],
    },
    /// Over `dictionary`, by the input's ids.
    Replaced {
        dictionary: &'a DictionaryValues,
    },
    Chosen {
        ids: &'a [u32],
        dictionary: &'a DictionaryValues,
    },
}

impl Text {
    /// `REGEXP_REPLACE(.., pattern, replacement)` over batches of up to `batch_rows` rows.
    pub fn replace(pattern: &str, replacement: &str, batch_rows: usize) -> Result<Self, String> {
        let replace = Replace::new(pattern, replacement)?;
        let seen = seen_slots(batch_rows);
        Ok(Self::with(Rule::Replace(replace), batch_rows, 0, seen))
    }

    /// `CASE`, its predicates on `catalog`'s columns.
    pub fn case(
        when: &[Predicate],
        otherwise: Option<&str>,
        catalog: &[CatalogColumn],
        batch_rows: usize,
    ) -> Result<Self, String> {
        let when = BatchFilter::from_predicates(when, catalog)?
            .ok_or("a CASE predicate the batch kernel does not run")?;
        let case = Case {
            when,
            mask: vec![0; words_for(batch_rows)],
            otherwise: otherwise.map(|text| text.as_bytes().into()),
        };
        Ok(Self::with(Rule::Case(case), batch_rows, batch_rows, 0))
    }

    fn with(rule: Rule, batch_rows: usize, ids: usize, seen: usize) -> Self {
        Self {
            rule,
            offsets: vec![0; batch_rows + 1],
            bytes: Vec::new(),
            ids: vec![0; ids],
            seen: vec![0; seen],
            held: Held::Plain,
        }
    }

    /// The last batch's `rows` rows.
    pub fn view(&self, rows: usize) -> TextView<'_> {
        match &self.held {
            Held::Plain => TextView::Plain {
                offsets: &self.offsets[..rows + 1],
                bytes: &self.bytes,
            },
            Held::Replaced { dictionary, .. } => TextView::Replaced { dictionary },
            Held::Chosen { dictionary, .. } => TextView::Chosen {
                ids: &self.ids[..rows],
                dictionary,
            },
        }
    }

    /// Compute `batch`'s rows that `selected` keeps (all without) from `input`, column
    /// `column`'s input, their nulls into `nulls`; a replaced dictionary's rows are its
    /// input's ids and nulls, so it writes neither.
    pub fn compute(
        &mut self,
        column: u32,
        input: WcolColumn<'_>,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
        nulls: &mut [u8],
    ) -> Result<(), String> {
        let rows = batch.row_count;
        if let Rule::Case(case) = &mut self.rule {
            case.mark(batch, selected)?;
        }
        match input {
            WcolColumn::DictId {
                ids,
                nulls: present,
                dictionary,
                ..
            } => {
                let from = dictionary.id();
                let entries = dictionary.as_entries();
                let derived = |dictionary| DictionaryValues {
                    scope: from.0,
                    column,
                    entries: dictionary,
                };
                match &mut self.rule {
                    Rule::Replace(replace) => {
                        if !matches!(self.held, Held::Replaced { from: had, .. } if had == from) {
                            self.held = Held::Plain;
                            let dictionary = derived(replaced(replace, entries)?);
                            self.held = Held::Replaced { from, dictionary };
                        }
                    }
                    Rule::Case(case) => {
                        if !matches!(self.held, Held::Chosen { from: had, .. } if had == from) {
                            self.held = Held::Plain;
                            let dictionary = derived(appended(entries, case.otherwise())?);
                            self.held = Held::Chosen { from, dictionary };
                        }
                        // The `ELSE` is the entry after the input's.
                        let otherwise = entries.len() as u32;
                        for (row, id) in self.ids[..rows].iter_mut().enumerate() {
                            *id = if is_set(&case.mask, row) {
                                ids[row]
                            } else {
                                otherwise
                            };
                        }
                        case.nulls(present, &mut nulls[..rows]);
                    }
                }
                Ok(())
            }
            WcolColumn::Utf8 {
                offsets,
                lengths,
                bytes,
                nulls: present,
                ..
            } => {
                self.held = Held::Plain;
                let span = |row: usize| utf8_span(offsets, lengths, bytes, row);
                match &mut self.rule {
                    Rule::Replace(replace) => {
                        let keep = |row: usize| {
                            present[row] != 0 && selected.is_none_or(|words| is_set(words, row))
                        };
                        let len = sum((0..rows)
                            .filter(|&row| keep(row))
                            .map(|row| span(row).len()));
                        let most = len
                            .and_then(|len| replace.growth.most(len, rows))
                            .ok_or("a batch's replaced text past memory")?;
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
                                match first_seen(seen, value, row, span) {
                                    Some(first) => out.extend_from_within(
                                        ends[first] as usize..ends[first + 1] as usize,
                                    ),
                                    None => replace.replace_into(utf8(value)?, out),
                                }
                                Ok(())
                            },
                        )?;
                        nulls[..rows].copy_from_slice(&present[..rows]);
                    }
                    Rule::Case(case) => {
                        let (mask, otherwise) = (&case.mask, case.otherwise());
                        let value = |row: usize| match is_set(mask, row) {
                            true => span(row),
                            false => otherwise,
                        };
                        let most = sum((0..rows).map(|row| value(row).len()))
                            .ok_or("a batch past memory")?;
                        write_rows(
                            &mut self.offsets,
                            &mut self.bytes,
                            rows,
                            most,
                            |row, out, _| {
                                out.extend_from_slice(value(row));
                                Ok(())
                            },
                        )?;
                        case.nulls(present, &mut nulls[..rows]);
                    }
                }
                Ok(())
            }
            WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => {
                Err(format!("computed column {column} needs text"))
            }
        }
    }
}

fn sum(lens: impl Iterator<Item = usize>) -> Option<usize> {
    lens.into_iter().try_fold(0usize, usize::checked_add)
}

fn utf8(bytes: &[u8]) -> Result<&str, String> {
    std::str::from_utf8(bytes).map_err(|_| "REGEXP_REPLACE of text that is not UTF-8".into())
}

/// Each of `rows` rows' bytes from `write` into `bytes`, its ends after a 0 into `offsets`:
/// `write` has the offsets of the rows before it. Room for `most` is made first: a batch
/// larger than any before takes a new buffer, so its bytes are never copied, and the old one
/// is freed first, so the two are never held at once.
fn write_rows(
    offsets: &mut [u32],
    bytes: &mut Vec<u8>,
    rows: usize,
    most: usize,
    mut write: impl FnMut(usize, &mut Vec<u8>, &[u32]) -> Result<(), String>,
) -> Result<(), String> {
    u32::try_from(most).map_err(|_| "a batch of text past 4 GiB")?;
    bytes.clear();
    if bytes.capacity() < most {
        *bytes = Vec::new();
        *bytes = Vec::with_capacity(most);
    }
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
pub fn seen_bytes(batch_rows: usize) -> usize {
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

/// `entries`, each replaced, as dictionary entries.
fn replaced(replace: &mut Replace, entries: Entries<'_>) -> Result<DictEntries, String> {
    let Entries::Bytes(ends, _) = entries else {
        return Err("REGEXP_REPLACE of a column that is not text".into());
    };
    let len = ends.last().map_or(0, |&end| end as usize);
    let most = replace
        .growth
        .most(len, ends.len())
        .filter(|&most| u32::try_from(most).is_ok())
        .ok_or("a dictionary's replaced text past 4 GiB")?;
    let mut out_ends = Vec::with_capacity(ends.len());
    let mut out = Vec::with_capacity(most);
    for at in 0..ends.len() {
        let value = entries
            .bytes(at)
            .ok_or("a dictionary entry past its bytes")?;
        replace.replace_into(utf8(value)?, &mut out);
        // At most `most`, which fits a u32.
        out_ends.push(out.len() as u32);
    }
    Ok(DictEntries::Bytes {
        ends: Arc::new(out_ends),
        bytes: Arc::new(out),
    })
}

/// `entries` and then `otherwise`, as dictionary entries.
fn appended(entries: Entries<'_>, otherwise: &[u8]) -> Result<DictEntries, String> {
    let Entries::Bytes(ends, bytes) = entries else {
        return Err("a CASE of a column that is not text".into());
    };
    let used = ends.last().map_or(0, |&end| end as usize);
    let end = u32::try_from(used + otherwise.len()).map_err(|_| "a dictionary past 4 GiB")?;
    let mut all_ends = Vec::with_capacity(ends.len() + 1);
    all_ends.extend_from_slice(ends);
    all_ends.push(end);
    let mut all = Vec::with_capacity(used + otherwise.len());
    all.extend_from_slice(&bytes[..used]);
    all.extend_from_slice(otherwise);
    Ok(DictEntries::Bytes {
        ends: Arc::new(all_ends),
        bytes: Arc::new(all),
    })
}

#[cfg(test)]
mod tests;
