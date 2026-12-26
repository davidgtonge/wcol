//! Regular expressions over a value's bytes: a pattern compiled once for a task ([`Regex`]), and
//! `REGEXP_REPLACE`'s rewrite of its matches ([`Replace`]).

use regex_automata::nfa::thompson::backtrack::{self, BoundedBacktracker};
use regex_automata::nfa::thompson::pikevm::{self, PikeVM};
use regex_automata::nfa::thompson::{self, WhichCaptures, NFA};
use regex_automata::util::primitives::NonMaxUsize;
use regex_automata::util::syntax;
use regex_automata::{Input, PatternID};
use regex_syntax::hir::{Dot, ErrorKind, Hir, HirKind, Look, Repetition};

use super::plan::{plan_bytes, Plan};
use crate::program::compute::Matches;
use wcol_data::error::WcolError;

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
pub(crate) const REGEX_BYTES: usize = 2 * PATTERN_BYTES
    + 512 * (PATTERN_BYTES / 16)
    + 3 * (VISITED_BYTES + 8 * VISITED_BYTES * 16)
    + plan_bytes(PATTERN_BYTES / 16);

/// Why a pattern, or a rewrite of its match, is not one a scan runs. The planner refuses a query
/// by it, so a task that meets one was sent a plan that should not exist: the planner's bug.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RegexError {
    /// Not a regular expression, which DuckDB refuses too ([`parses`]).
    NotARegex { pattern: Box<str> },
    /// A regular expression this build does not run as RE2 does, and why in its compiler's
    /// words: it uses a class the build leaves out, or is past [`PATTERN_BYTES`].
    NotRun { pattern: Box<str>, why: Box<str> },
    /// A pattern with more groups than a rewrite can name ([`MAX_GROUPS`]).
    TooManyGroups,
    /// A rewrite that names `group` of a pattern whose last group is `last`.
    NoSuchGroup { group: usize, last: usize },
    /// A backslash in a rewrite before anything but a digit or a backslash.
    StrayBackslash,
}

impl std::fmt::Display for RegexError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            // Worded as the NFA compiler words it: formatting the syntax error itself links
            // its notation, about 17 KB of each Wasm.
            Self::NotARegex { pattern } => {
                write!(f, "regular expression {pattern:?}: error parsing pattern")
            }
            Self::NotRun { pattern, why } => write!(f, "regular expression {pattern:?}: {why}"),
            Self::TooManyGroups => write!(
                f,
                "REGEXP_REPLACE pattern with more than {} groups",
                MAX_GROUPS - 1
            ),
            Self::NoSuchGroup { group, last } => write!(
                f,
                "REGEXP_REPLACE rewrite names group {group} of a pattern with {last}"
            ),
            Self::StrayBackslash => f.write_str(
                "a backslash in a REGEXP_REPLACE rewrite comes before a digit or a backslash",
            ),
        }
    }
}

impl From<RegexError> for WcolError {
    fn from(err: RegexError) -> Self {
        Self::from(err.to_string())
    }
}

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
    pub fn new(pattern: &str) -> Result<Self, RegexError> {
        Self::compiled(pattern, WhichCaptures::Implicit)
    }

    /// `pattern` compiled with the groups `captures` names. A pattern `regex-automata` cannot
    /// compile is an error, as is one past [`PATTERN_BYTES`]. `\w`, `\d` and `\s` are ASCII's,
    /// as in RE2 ([`ascii_classes`]); built without Unicode's classes, the compiler refuses
    /// `\b`, and `\p`, which is a regular expression, is refused as a class this build leaves
    /// out, not as one that does not parse. `.` matches a codepoint and `(?i)` folds Unicode's simple
    /// case, as in RE2. The caches are made here; their stacks and the backtracker's visited
    /// set grow, doubling, to what the longest value searched needs, within [`REGEX_BYTES`].
    fn compiled(pattern: &str, captures: WhichCaptures) -> Result<Self, RegexError> {
        let error = |err: &dyn std::fmt::Display| RegexError::NotRun {
            pattern: pattern.into(),
            why: err.to_string().into(),
        };
        let unparsed = || RegexError::NotARegex {
            pattern: pattern.into(),
        };
        if !parses(pattern) {
            return Err(unparsed());
        }
        let hir = syntax::parse(&ascii_classes(pattern)).map_err(|err| match err {
            regex_syntax::Error::Translate(err) if lacks_unicode(err.kind()) => {
                error(&"Unicode classes are not built in")
            }
            _ => unparsed(),
        })?;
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
    pub(crate) fn is_match(&mut self, value: &[u8]) -> bool {
        self.search(&Input::new(value).earliest(true), &mut [])
            .is_some()
    }

    /// Whether the pattern has a byte plan.
    pub(super) fn planned(&self) -> bool {
        self.plan.is_some()
    }

    /// The first match in `input`'s value, if any; `slots` then hold its groups. The plan, or
    /// the backtracker on a value its visited set holds, matches the pattern without its `.*$`;
    /// the PikeVM the whole pattern. A plan matches from the value's start, wherever `input` does.
    pub(super) fn search(
        &mut self,
        input: &Input<'_>,
        slots: &mut [Option<NonMaxUsize>],
    ) -> Option<PatternID> {
        let value = input.haystack();
        let head = match &self.plan {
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

/// Whether a pattern that parses was not translated for a Unicode class, as `\pL` and
/// `\p{Greek}`: `regex-syntax` is built without their tables.
fn lacks_unicode(kind: &ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::UnicodePropertyNotFound
            | ErrorKind::UnicodePropertyValueNotFound
            | ErrorKind::UnicodePerlClassNotFound
    )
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
    pub(super) regex: Regex,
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

impl Replace {
    /// Compile `pattern` ([`Regex`]) and parse `replacement`. A pattern past [`MAX_GROUPS`] is
    /// an error, so it holds at most [`REGEX_BYTES`]. So is a rewrite naming a group the
    /// pattern does not have, or a backslash before anything but a digit or a backslash:
    /// DuckDB then leaves every value as it is, and a replacement that does nothing is refused
    /// rather than run.
    pub fn new(pattern: &str, replacement: &str, matches: Matches) -> Result<Self, RegexError> {
        let regex = Regex::compiled(pattern, WhichCaptures::All)?;
        let info = regex.pikevm.get_nfa().group_info();
        let (groups, slots) = (info.group_len(PatternID::ZERO), info.slot_len());
        if groups > MAX_GROUPS {
            return Err(RegexError::TooManyGroups);
        }
        Ok(Self {
            regex,
            slots: vec![None; slots].into(),
            rewrite: rewrite(replacement, groups)?,
            matches,
        })
    }

    /// Where the first match in `input`'s value lies, if any; `slots` then hold its groups.
    #[inline(always)]
    fn find(&mut self, input: &Input<'_>) -> Option<(usize, usize)> {
        let found = self.regex.search(input, &mut self.slots);
        found.and_then(|_| self.group(0))
    }

    /// Where group `group` of the last match lies in its value: none if the match leaves it
    /// out.
    fn group(&self, group: usize) -> Option<(usize, usize)> {
        let start = self.slots[2 * group]?;
        let end = self.slots[2 * group + 1]?;
        Some((start.get(), end.get()))
    }

    /// `bytes` with its matches replaced, onto `out`; `bytes` itself when none matches.
    pub(super) fn replace_into(&mut self, bytes: &[u8], out: &mut Vec<u8>) {
        match self.matches {
            Matches::First => self.replace_first(bytes, out),
            Matches::All => self.replace_all(bytes, out),
        }
    }

    /// Kept in one piece, apart from [`Self::replace_all`]: as calls that the two share, its steps are
    /// 2% more instructions a value (Q28).
    #[inline(always)]
    fn replace_first(&mut self, bytes: &[u8], out: &mut Vec<u8>) {
        let Some((start, end)) = self.find(&Input::new(bytes)) else {
            out.extend_from_slice(bytes);
            return;
        };
        out.extend_from_slice(&bytes[..start]);
        self.rewrite_into(bytes, out);
        out.extend_from_slice(&bytes[end..]);
    }

    /// As in RE2, no match is an empty one where the last ended: the search goes on a code point
    /// later.
    #[inline(never)]
    fn replace_all(&mut self, bytes: &[u8], out: &mut Vec<u8>) {
        if self.regex.planned() {
            // A plan starts with `^`: past the value's start it has no match.
            return self.replace_first(bytes, out);
        }
        let (mut done, mut last_end) = (0, None);
        while let Some((start, end)) = self.find(&Input::new(bytes).range(done..)) {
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
        }
        out.extend_from_slice(&bytes[done..]);
    }

    /// The rewrite of the last match in `bytes`, onto `out`.
    #[inline(always)]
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
fn rewrite(replacement: &str, groups: usize) -> Result<Vec<Part>, RegexError> {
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
                    let last = groups - 1;
                    return Err(RegexError::NoSuchGroup { group, last });
                }
                if !text.is_empty() {
                    parts.push(Part::Text(std::mem::take(&mut text).into()));
                }
                parts.push(Part::Group(group));
            }
            _ => return Err(RegexError::StrayBackslash),
        }
    }
    if !text.is_empty() {
        parts.push(Part::Text(text.into()));
    }
    Ok(parts)
}

#[cfg(test)]
pub(super) mod tests;
