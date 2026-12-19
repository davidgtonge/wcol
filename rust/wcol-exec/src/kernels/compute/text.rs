//! Text computed columns: `REGEXP_REPLACE` and `CASE WHEN`, each compiled once when its scan
//! opens. A dictionary column's rows keep a dictionary: a replacement is applied once an
//! entry, the rows keeping their ids, and a `CASE` adds its `ELSE` as one more entry and picks
//! each row's id. Plain rows are written, a batch at a time, into buffers that are sized once
//! a batch for the most it can write, so no row grows them; a replacement runs once on each
//! value a batch's plain rows repeat, and the later rows copy what it wrote.

use std::sync::Arc;

use regex_automata::nfa::thompson::backtrack::{self, BoundedBacktracker};
use regex_automata::nfa::thompson::pikevm::{self, PikeVM};
use regex_automata::nfa::thompson::{self, WhichCaptures, NFA};
use regex_automata::util::primitives::NonMaxUsize;
use regex_automata::util::syntax;
use regex_automata::{Input, PatternID};
use regex_syntax::hir::{Dot, Hir, HirKind, Look, Repetition};
use wcol_aggregate::Fold;
use wcol_data::catalog::CatalogColumn;
use wcol_data::mask::is_set;
use wcol_data::{
    utf8_span, DictEntries, DictionaryId, DictionaryValues, Entries, WcolBatch, WcolColumn,
};
use wcol_predicate::Predicate;

use crate::kernels::filter::BatchFilter;

/// The most a pattern compiles to, as `regex-automata` counts it while it builds the NFA: its
/// states, each at least 16 bytes on any target, and their transitions. So a pattern has at
/// most `PATTERN_BYTES / 16` states.
const PATTERN_BYTES: usize = 16 * 1024;
/// The most groups a pattern has, the match included: those a rewrite can name, `\0` to `\9`.
const MAX_GROUPS: usize = 10;
/// The backtracker's visited set: a bit for each state and position of the value it searches,
/// so it searches values of up to `8 * VISITED_BYTES / states` bytes (1,091 for the 30 states of
/// ClickBench Q28's pattern without its `.*$`) and the PikeVM, whose memory does not grow with
/// the value, the longer ones. `regex` sets 256 KiB, with which one 40 KB value took a 25 MB
/// stack.
const VISITED_BYTES: usize = 4 * 1024;
/// The most a compiled pattern holds. Its NFAs, at most [`PATTERN_BYTES`] each: the pattern's
/// and, where it ends in `.*$`, the backtracker's of the rest ([`before_dot_star_end`]). The
/// PikeVM's cache: two sets of states, each 8 bytes and a slot table of 8 bytes a slot (two a
/// group) for each state, and a stack of at most two 16-byte frames a state, so under 512 bytes
/// a state. The backtracker's visited set, and its stack of at most a 16-byte frame for each of
/// the set's bits: a frame holds a union's other branch, itself a state, or a group's old slot,
/// each pushed at most once a position. A buffer that grows doubles and holds its old one while
/// it copies, so the backtracker's are counted three times.
pub const REGEX_BYTES: usize =
    2 * PATTERN_BYTES + 512 * (PATTERN_BYTES / 16) + 3 * (VISITED_BYTES + 8 * VISITED_BYTES * 16);

/// A pattern compiled once for a task: its NFA, which the bounded backtracker runs on a value
/// its visited set holds and the PikeVM on a longer one, each with its cache.
pub struct Regex {
    backtracker: BoundedBacktracker,
    backtracker_cache: backtrack::Cache,
    pikevm: PikeVM,
    pikevm_cache: pikevm::Cache,
    /// The pattern ends in `.*$`, which the backtracker's NFA leaves out: on a value with no
    /// line break its match runs on to the value's end.
    to_end: bool,
}

impl Regex {
    /// `pattern` compiled to find whether a value has a match, not where its groups are.
    pub fn new(pattern: &str) -> Result<Self, String> {
        Self::compiled(pattern, WhichCaptures::Implicit)
    }

    /// `pattern` compiled with the groups `captures` names. A pattern `regex-automata` cannot
    /// compile is an error, as is one past [`PATTERN_BYTES`]. Built without Unicode's classes,
    /// the compiler refuses `\w`, `\d`, `\s` and `\b`, which RE2 reads as ASCII and those
    /// classes would read as Unicode; `.` matches a codepoint and `(?i)` folds Unicode's simple
    /// case, as in RE2. The caches are made here; their stacks and the backtracker's visited
    /// set grow, doubling, to what the longest value searched needs, within [`REGEX_BYTES`].
    fn compiled(pattern: &str, captures: WhichCaptures) -> Result<Self, String> {
        let error = |err: &dyn std::fmt::Display| format!("regular expression {pattern:?}: {err}");
        // Worded as the NFA compiler words it: formatting the syntax error itself links its
        // notation, about 17 KB of each Wasm.
        let hir = syntax::parse(pattern).map_err(|_| error(&"error parsing pattern"))?;
        let config = (thompson::Config::new())
            .nfa_size_limit(Some(PATTERN_BYTES))
            .which_captures(captures);
        let nfa_of = |hir: &Hir| {
            (NFA::compiler().configure(config.clone()))
                .build_from_hir(hir)
                .map_err(|err| error(&err))
        };
        let nfa = nfa_of(&hir)?;
        let head = before_dot_star_end(&hir);
        let backtracked = match &head {
            Some(head) => nfa_of(head)?,
            None => nfa.clone(),
        };
        let backtracker = BoundedBacktracker::builder()
            .configure(backtrack::Config::new().visited_capacity(VISITED_BYTES))
            .build_from_nfa(backtracked)
            .map_err(|err| error(&err))?;
        let pikevm = PikeVM::new_from_nfa(nfa).map_err(|err| error(&err))?;
        Ok(Self {
            backtracker_cache: backtracker.create_cache(),
            backtracker,
            pikevm_cache: pikevm.create_cache(),
            pikevm,
            to_end: head.is_some(),
        })
    }

    /// Whether `value` has a match: the search stops at the first.
    pub fn is_match(&mut self, value: &[u8]) -> bool {
        self.search(&Input::new(value).earliest(true), &mut [])
            .is_some()
    }

    /// The first match in `input`'s value, if any; `slots` then hold its groups.
    fn search(
        &mut self,
        input: &Input<'_>,
        slots: &mut [Option<NonMaxUsize>],
    ) -> Option<PatternID> {
        let value = input.haystack();
        if value.len() <= self.backtracker.max_haystack_len() {
            let found = self
                .backtracker
                .try_search_slots(&mut self.backtracker_cache, input, slots)
                .expect("the backtracker searches a value up to its max_haystack_len");
            // Where the rest matches, `.*$` runs on to the end unless a line break stops `.`:
            // the whole pattern decides then. Where the rest does not, neither does the pattern.
            if !self.to_end || found.is_none() {
                return found;
            }
            if !value.contains(&b'\n') {
                if let Some(end) = slots.get_mut(1) {
                    *end = NonMaxUsize::new(value.len());
                }
                return found;
            }
        }
        self.pikevm
            .search_slots(&mut self.pikevm_cache, input, slots)
    }
}

/// `hir` without the `.*$` it ends in, outside any group, with `.` any codepoint but a line
/// break and `$` the value's end, as by default. Its groups are `hir`'s, and on a value with no
/// line break its first match is `hir`'s up to where `.*$` takes over, since `.*$` then matches
/// all that follows: the backtracker need not step through it a codepoint at a time. A value is
/// UTF-8 text, each of whose codepoints `.` takes. Under `s` `.` takes a line break, and under
/// `m` `$` ends a line: a pattern that sets either keeps its `.*$`.
fn before_dot_star_end(hir: &Hir) -> Option<Hir> {
    let HirKind::Concat(parts) = hir.kind() else {
        return None;
    };
    let [head @ .., dot_star, end] = parts.as_slice() else {
        return None;
    };
    let any = Hir::repetition(Repetition {
        min: 0,
        max: None,
        greedy: true,
        sub: Box::new(Hir::dot(Dot::AnyCharExceptLF)),
    });
    (*dot_star == any && *end == Hir::look(Look::End)).then(|| Hir::concat(head.to_vec()))
}

/// Whether `pattern` is a regular expression: one that is not, DuckDB refuses too, where one
/// [`Regex::new`] refuses may use a class this build leaves out, as `\d` and `\pL`.
pub fn parses(pattern: &str) -> bool {
    regex_syntax::ast::parse::Parser::new()
        .parse(pattern)
        .is_ok()
}

/// `REGEXP_REPLACE(text, pattern, replacement)`: the first match replaced, as RE2 rewrites it.
pub struct Replace {
    regex: Regex,
    /// The match's and its groups' starts and ends, two slots a group.
    slots: Box<[Option<NonMaxUsize>]>,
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
    /// Compile `pattern` ([`Regex`]) and parse `replacement`. A pattern past [`MAX_GROUPS`] is
    /// an error, so it holds at most [`REGEX_BYTES`]. So is a rewrite naming a group the
    /// pattern does not have, or a backslash before anything but a digit or a backslash:
    /// DuckDB then leaves every value as it is, and a replacement that does nothing is refused
    /// rather than run.
    pub fn new(pattern: &str, replacement: &str) -> Result<Self, String> {
        let regex = Regex::compiled(pattern, WhichCaptures::All)?;
        let info = regex.pikevm.get_nfa().group_info();
        let (groups, slots) = (info.group_len(PatternID::ZERO), info.slot_len());
        if groups > MAX_GROUPS {
            return Err(format!(
                "REGEXP_REPLACE pattern with more than {} groups",
                MAX_GROUPS - 1
            ));
        }
        Ok(Self {
            regex,
            slots: vec![None; slots].into(),
            rewrite: rewrite(replacement, groups)?,
            growth: Growth::of(replacement),
        })
    }

    /// Where the first match in `value` lies, if any; `slots` then hold its groups.
    fn find(&mut self, value: &str) -> Option<(usize, usize)> {
        let found = self.regex.search(&Input::new(value), &mut self.slots);
        found.and_then(|_| self.group(0))
    }

    /// Where group `group` of the last match lies in its value: none if the match leaves it
    /// out.
    fn group(&self, group: usize) -> Option<(usize, usize)> {
        let start = self.slots[2 * group]?;
        let end = self.slots[2 * group + 1]?;
        Some((start.get(), end.get()))
    }

    /// `value` with its first match replaced, onto `out`; `value` itself when none matches.
    fn replace_into(&mut self, value: &str, out: &mut Vec<u8>) {
        let bytes = value.as_bytes();
        let Some((start, end)) = self.find(value) else {
            out.extend_from_slice(bytes);
            return;
        };
        out.extend_from_slice(&bytes[..start]);
        for part in &self.rewrite {
            match *part {
                Part::Text(ref text) => out.extend_from_slice(text),
                // A group the match leaves out is empty.
                Part::Group(group) => {
                    if let Some((start, end)) = self.group(group) {
                        out.extend_from_slice(&bytes[start..end]);
                    }
                }
            }
        }
        out.extend_from_slice(&bytes[end..]);
    }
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

/// `CASE WHEN when THEN ... ELSE otherwise END`: its predicates, whose mask marks the rows on
/// which they all held in the last batch, and its `ELSE`.
struct Case {
    when: BatchFilter,
    otherwise: Option<Box<[u8]>>,
}

impl Case {
    fn otherwise(&self) -> &[u8] {
        self.otherwise.as_deref().unwrap_or_default()
    }

    /// Each row's presence where the predicates hold, else whether there is an `ELSE`.
    fn nulls(&self, present: &[u8], out: &mut [u8]) {
        let otherwise = u8::from(self.otherwise.is_some());
        for (row, null) in out.iter_mut().enumerate() {
            *null = if is_set(self.when.mask(), row) {
                present[row]
            } else {
                otherwise
            };
        }
    }
}

enum Rule {
    /// Boxed: its two engines and their caches are several times a `Case`.
    Replace(Box<Replace>),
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
        Ok(Self::with(
            Rule::Replace(Box::new(replace)),
            batch_rows,
            0,
            seen,
        ))
    }

    /// `CASE`, its predicates on `catalog`'s columns.
    pub fn case(
        when: &[Predicate],
        otherwise: Option<&str>,
        catalog: &[CatalogColumn],
        batch_rows: usize,
    ) -> Result<Self, String> {
        let when = BatchFilter::from_predicates(when, catalog, batch_rows)?
            .ok_or("a CASE predicate the batch kernel does not run")?;
        let case = Case {
            when,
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
            case.when.select(batch, selected)?;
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
                            *id = if is_set(case.when.mask(), row) {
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
                        let (mask, otherwise) = (case.when.mask(), case.otherwise());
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
/// is freed first, so the two are never held at once. The room is at least a byte, so a batch
/// of empty values points into the buffer: an unallocated one's address dangles, and glibc's
/// AVX-512 memcmp, comparing two rows' values, faults on it even for no bytes, suppressed but
/// slowly.
fn write_rows(
    offsets: &mut [u32],
    bytes: &mut Vec<u8>,
    rows: usize,
    most: usize,
    mut write: impl FnMut(usize, &mut Vec<u8>, &[u32]) -> Result<(), String>,
) -> Result<(), String> {
    u32::try_from(most).map_err(|_| "a batch of text past 4 GiB")?;
    let room = most.max(1);
    bytes.clear();
    if bytes.capacity() < room {
        *bytes = Vec::new();
        *bytes = Vec::with_capacity(room);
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
