//! Text computed columns, each value mapped ([`TextMap`]): `REGEXP_REPLACE`, compiled once when
//! its scan opens, `LOWER`, `UPPER`, `TRIM`, `REPLACE` and `SUBSTRING`. A dictionary column's
//! rows keep a dictionary: a map is applied once an entry, the rows keeping their ids. Plain
//! rows are written, a batch at a time, into buffers that are sized once a batch for the most
//! it can write, so no row grows them; a replacement the automata run runs once on each value a
//! batch's plain rows repeat, and the later rows copy what it wrote. A replacement and a regex
//! search bytes, UTF-8 or not, as LIKE does; the other maps need UTF-8 text.

use std::sync::Arc;

use regex_automata::nfa::thompson::backtrack::{self, BoundedBacktracker};
use regex_automata::nfa::thompson::pikevm::{self, PikeVM};
use regex_automata::nfa::thompson::{self, WhichCaptures, NFA};
use regex_automata::util::primitives::NonMaxUsize;
use regex_automata::util::syntax;
use regex_automata::{Input, PatternID};
use regex_syntax::hir::{Dot, Hir, HirKind, Look, Repetition};
use wcol_aggregate::Fold;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::mask::is_set;
use wcol_data::{
    utf8_span, DictEntries, DictionaryId, DictionaryValues, Entries, WcolBatch, WcolColumn,
};

use crate::program::compute::{Ends, Matches, TextMap};
use plan::{plan_bytes, Plan};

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
/// it copies, so the backtracker's are counted three times. And its byte plan, if it has one.
pub const REGEX_BYTES: usize = 2 * PATTERN_BYTES
    + 512 * (PATTERN_BYTES / 16)
    + 3 * (VISITED_BYTES + 8 * VISITED_BYTES * 16)
    + plan_bytes(PATTERN_BYTES / 16);

/// A pattern compiled once for a task: its byte plan where it has one ([`Plan`]), and its NFA,
/// which the bounded backtracker runs on a value its visited set holds and the PikeVM on a
/// longer one, each with its cache.
pub struct Regex {
    /// The pattern, without a trailing `.*$`, as literal compares and runs, which find what the
    /// backtracker would: searched in its place.
    plan: Option<Plan>,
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
    /// compile is an error, as is one past [`PATTERN_BYTES`]. `\w`, `\d` and `\s` are ASCII's,
    /// as in RE2 ([`ascii_classes`]); built without Unicode's classes, the compiler refuses
    /// `\b` and `\p`. `.` matches a codepoint and `(?i)` folds Unicode's simple
    /// case, as in RE2. The caches are made here; their stacks and the backtracker's visited
    /// set grow, doubling, to what the longest value searched needs, within [`REGEX_BYTES`].
    fn compiled(pattern: &str, captures: WhichCaptures) -> Result<Self, String> {
        let error = |err: &dyn std::fmt::Display| format!("regular expression {pattern:?}: {err}");
        // Worded as the NFA compiler words it: formatting the syntax error itself links its
        // notation, about 17 KB of each Wasm.
        let unparsed = || error(&"error parsing pattern");
        if !parses(pattern) {
            return Err(unparsed());
        }
        let hir = syntax::parse(&ascii_classes(pattern)).map_err(|_| unparsed())?;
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
            plan: Plan::of(head.as_ref().unwrap_or(&hir)),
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

    /// Whether the pattern has a byte plan.
    fn planned(&self) -> bool {
        self.plan.is_some()
    }

    /// The first match in `input`'s value, if any; `slots` then hold its groups. The plan, or
    /// the backtracker on a value its visited set holds, matches the pattern without its `.*$`;
    /// the PikeVM the whole pattern.
    fn search(
        &mut self,
        input: &Input<'_>,
        slots: &mut [Option<NonMaxUsize>],
    ) -> Option<PatternID> {
        let value = input.haystack();
        let head = match &self.plan {
            // A plan starts with `^`: past the value's start it has no match.
            Some(_) if input.start() > 0 => Some(None),
            Some(plan) => Some(plan.search(value, slots).map(|()| PatternID::ZERO)),
            None => (value.len() <= self.backtracker.max_haystack_len()).then(|| {
                self.backtracker
                    .try_search_slots(&mut self.backtracker_cache, input, slots)
                    .expect("the backtracker searches a value up to its max_haystack_len")
            }),
        };
        if let Some(found) = head {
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

/// `pattern`, which [`parses`], with `\d`, `\w`, `\s` and their negations written as the ASCII
/// sets RE2 reads them as, in a bracketed class too, which may hold another. Only a pattern that
/// parses may be rewritten: in `[!-\d]`, no range, the set's `[` would end one.
fn ascii_classes(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len());
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('d') => out.push_str("[0-9]"),
            Some('D') => out.push_str("[^0-9]"),
            Some('w') => out.push_str("[0-9A-Za-z_]"),
            Some('W') => out.push_str("[^0-9A-Za-z_]"),
            Some('s') => out.push_str(r"[\t\n\f\r ]"),
            Some('S') => out.push_str(r"[^\t\n\f\r ]"),
            escaped => out.extend(['\\'].into_iter().chain(escaped)),
        }
    }
    out
}

/// Whether `pattern` is a regular expression: one that is not, DuckDB refuses too, where one
/// [`Regex::new`] refuses may use a class this build leaves out, as `\b` and `\pL`.
pub fn parses(pattern: &str) -> bool {
    regex_syntax::ast::parse::Parser::new()
        .parse(pattern)
        .is_ok()
}

/// `REGEXP_REPLACE(text, pattern, replacement)`: matches replaced, as RE2 rewrites them.
pub struct Replace {
    regex: Regex,
    /// The match's and its groups' starts and ends, two slots a group.
    slots: Box<[Option<NonMaxUsize>]>,
    rewrite: Vec<Part>,
    matches: Matches,
}

/// A piece of a rewrite: text as written, or a group of the match (0 is the whole match).
#[derive(Debug, PartialEq, Eq)]
enum Part {
    Text(Box<[u8]>),
    Group(usize),
}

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
    /// `to` for each `from` of a value, and an affix its own bytes once a value.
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
            TextMap::Trim { .. } | TextMap::Replace { .. } | TextMap::Substring { .. } => {
                times(1, 1)
            }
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

impl Replace {
    /// Compile `pattern` ([`Regex`]) and parse `replacement`. A pattern past [`MAX_GROUPS`] is
    /// an error, so it holds at most [`REGEX_BYTES`]. So is a rewrite naming a group the
    /// pattern does not have, or a backslash before anything but a digit or a backslash:
    /// DuckDB then leaves every value as it is, and a replacement that does nothing is refused
    /// rather than run.
    pub fn new(pattern: &str, replacement: &str, matches: Matches) -> Result<Self, String> {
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
            matches,
        })
    }

    /// Where the first match in `value` from `from` on lies, if any; `slots` then hold its groups.
    fn find(&mut self, value: &[u8], from: usize) -> Option<(usize, usize)> {
        let input = Input::new(value).range(from..);
        let found = self.regex.search(&input, &mut self.slots);
        found.and_then(|_| self.group(0))
    }

    /// Where group `group` of the last match lies in its value: none if the match leaves it
    /// out.
    fn group(&self, group: usize) -> Option<(usize, usize)> {
        let start = self.slots[2 * group]?;
        let end = self.slots[2 * group + 1]?;
        Some((start.get(), end.get()))
    }

    /// `bytes` with its matches replaced, onto `out`; `bytes` itself when none matches. As in RE2,
    /// no match is an empty one where the last ended: the search goes on a code point later.
    fn replace_into(&mut self, bytes: &[u8], out: &mut Vec<u8>) {
        let (mut done, mut last_end) = (0, None);
        while let Some((start, end)) = self.find(bytes, done) {
            out.extend_from_slice(&bytes[done..start]);
            if start == end && last_end == Some(end) {
                done = code_point_end(bytes, end);
                out.extend_from_slice(&bytes[end..done]);
                if done == end {
                    break;
                }
                continue;
            }
            self.rewrite_into(bytes, out);
            (done, last_end) = (end, Some(end));
            if self.matches == Matches::First {
                break;
            }
        }
        out.extend_from_slice(&bytes[done..]);
    }

    /// The rewrite of the last match in `bytes`, onto `out`.
    fn rewrite_into(&self, bytes: &[u8], out: &mut Vec<u8>) {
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
    }
}

/// Where the code point that starts at `at` ends: at `bytes`' end there is none.
fn code_point_end(bytes: &[u8], at: usize) -> usize {
    let mut after = (at + 1..bytes.len()).filter(|&next| bytes[next] & 0xC0 != 0x80);
    after.next().unwrap_or(bytes.len())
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
    /// Boxed: its two engines and their caches are large.
    Regexp(Box<Replace>),
    Lower,
    Upper,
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
    Affix {
        before: String,
        after: String,
    },
}

impl Map {
    fn new(map: &TextMap) -> Result<Self, String> {
        Ok(match map {
            TextMap::RegexpReplace {
                pattern,
                replacement,
                matches,
            } => Self::Regexp(Box::new(Replace::new(pattern, replacement, *matches)?)),
            TextMap::Lower => Self::Lower,
            TextMap::Upper => Self::Upper,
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
        matches!(self, Self::Regexp(replace) if !replace.regex.planned())
    }

    /// `value` mapped, onto `out`: the map is matched once a value, and its loop over the
    /// value's bytes is its own. A replacement takes any bytes; the others need UTF-8.
    fn map_into(&mut self, value: &[u8], out: &mut Vec<u8>) -> WcolResult<()> {
        match self {
            Self::Regexp(replace) => replace.replace_into(value, out),
            Self::Lower => cased_into(utf8(value)?, out, u8::to_ascii_lowercase, lower),
            Self::Upper => cased_into(utf8(value)?, out, u8::to_ascii_uppercase, upper),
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
    Mapped {
        dictionary: &'a DictionaryValues,
    },
}

impl Text {
    /// `map` over batches of up to `batch_rows` rows.
    pub fn new(map: &TextMap, batch_rows: usize) -> Result<Self, String> {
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
    /// `column`'s input, their nulls into `nulls`; a mapped dictionary's rows are its input's
    /// ids and nulls, so it writes neither.
    pub fn compute(
        &mut self,
        column: u32,
        input: WcolColumn<'_>,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
        nulls: &mut [u8],
    ) -> WcolResult<()> {
        let rows = batch.row_count;
        match input {
            WcolColumn::DictId { dictionary, .. } => {
                let from = dictionary.id();
                let entries = dictionary.as_entries();
                let derived = |dictionary| DictionaryValues {
                    scope: from.0,
                    column,
                    entries: dictionary,
                };
                if !matches!(self.held, Held::Mapped { from: had, .. } if had == from) {
                    self.held = Held::Plain;
                    let dictionary = derived(mapped(&mut self.map, self.growth, entries)?);
                    self.held = Held::Mapped { from, dictionary };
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
                let (map, growth) = (&mut self.map, self.growth);
                let keep = |row: usize| {
                    present[row] != 0 && selected.is_none_or(|words| is_set(words, row))
                };
                let len = sum((0..rows)
                    .filter(|&row| keep(row))
                    .map(|row| span(row).len()));
                let most = len
                    .and_then(|len| growth.most(len, rows))
                    .ok_or("a batch's mapped text past memory")?;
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
                nulls[..rows].copy_from_slice(&present[..rows]);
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
    u32::try_from(most).map_err(|_| "a batch of text past 4 GiB")?;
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

/// `entries`, each mapped by `map`, which `growth` bounds, as dictionary entries.
fn mapped(map: &mut Map, growth: Growth, entries: Entries<'_>) -> WcolResult<DictEntries> {
    let Entries::Bytes(ends, _) = entries else {
        return Err("a text function of a column that is not text".into());
    };
    let len = ends.last().map_or(0, |&end| end as usize);
    let most = growth
        .most(len, ends.len())
        .filter(|&most| u32::try_from(most).is_ok())
        .ok_or("a dictionary's mapped text past 4 GiB")?;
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

mod plan;
#[cfg(test)]
mod tests;
