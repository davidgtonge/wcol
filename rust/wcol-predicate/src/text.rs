//! Byte-string predicates for batch filters (DuckDB `VARCHAR` without collation: raw bytes).

use std::sync::Arc;

use memchr::memmem::{self, Finder};
use memchr::{memchr, memrchr};
use rustc_hash::FxHashSet;

use crate::spec::CmpOp;

/// `negated` is applied in [`test_bytes`] and the kernels here, and nowhere else. A case each for
/// `NOT IN` and `NOT LIKE` cost ClickBench's Q27 1.2% more instructions (arm64, 2026-12-27).
#[derive(Clone, Debug)]
pub enum TextPred {
    Never,
    Eq(Arc<[u8]>),
    Ne(Arc<[u8]>),
    In { list: TextList, negated: bool },
    Like { matcher: LikeMatcher, negated: bool },
}

/// An `IN`'s texts, each once: few enough to compare with each in turn, or hashed.
#[derive(Clone, Debug)]
pub enum TextList {
    Small(Vec<Arc<[u8]>>),
    Set(FxHashSet<Arc<[u8]>>),
}

impl TextList {
    /// Not inlined: its hash would have [`test_bytes`] save its registers for every text it
    /// tests, whatever the test.
    #[inline(never)]
    fn holds(&self, text: &[u8]) -> bool {
        match self {
            Self::Small(texts) => texts.iter().any(|listed| listed.as_ref() == text),
            Self::Set(texts) => texts.contains(text),
        }
    }
}

#[derive(Clone, Debug)]
pub enum LikeMatcher {
    /// Only `%`: every non-null value.
    Any,
    Exact(Arc<[u8]>),
    Prefix(Arc<[u8]>),
    Suffix(Arc<[u8]>),
    /// A substring search built once, when the pattern is compiled. Boxed: on x86-64 a
    /// `Finder` holds its vector searchers, many times the size of the other variants.
    Contains(Box<Finder<'static>>),
    /// General pattern: the parts between `%`s. The first starts the text and the last ends
    /// it, unless empty: then the pattern starts or ends with `%`.
    Segments(Vec<Compiled>),
}

/// What a pattern has between two `%`s: literal bytes and `_`s (one UTF-8 character each). LIKE
/// matches one the same way whether the pattern was compiled, as a query's own is, or is read as
/// it is written, as a row's is.
trait Segment<'p>: Copy {
    fn tokens(self) -> impl Iterator<Item = Token<&'p [u8]>>;

    fn is_empty(self) -> bool;

    /// The first place in `text` it may match: where its leading literal is, if it starts with one.
    fn lead(self, text: &[u8]) -> Option<usize>;

    /// Where it starts in `text` if `text` ends with it.
    fn start(self, text: &[u8]) -> Option<usize>;
}

#[derive(Clone, Copy, Debug)]
enum Token<T> {
    Literal(T),
    AnyChar,
}

/// A [`Segment`] ready to match many texts.
#[derive(Clone, Debug)]
pub struct Compiled {
    tokens: Vec<Token<Arc<[u8]>>>,
    /// The search for its leading literal, if it starts with one.
    lead: Option<Finder<'static>>,
    /// Characters the segment spans (literal characters plus one per `_`).
    chars: usize,
}

impl<'p> Segment<'p> for &'p Compiled {
    fn tokens(self) -> impl Iterator<Item = Token<&'p [u8]>> {
        self.tokens.iter().map(|token| match token {
            Token::Literal(bytes) => Token::Literal(&bytes[..]),
            Token::AnyChar => Token::AnyChar,
        })
    }

    fn is_empty(self) -> bool {
        self.tokens.is_empty()
    }

    fn lead(self, text: &[u8]) -> Option<usize> {
        match &self.lead {
            Some(lead) => lead.find(text),
            None => Some(0),
        }
    }

    fn start(self, text: &[u8]) -> Option<usize> {
        back_chars(text, self.chars)
    }
}

/// A [`Segment`] as its pattern writes it, which takes nothing to make.
#[derive(Clone, Copy)]
struct Written<'p>(&'p [u8]);

impl<'p> Segment<'p> for Written<'p> {
    fn tokens(self) -> impl Iterator<Item = Token<&'p [u8]>> {
        let mut rest = self.0;
        std::iter::from_fn(move || {
            let (token, len) = match memchr(b'_', rest).unwrap_or(rest.len()) {
                0 if rest.is_empty() => return None,
                0 => (Token::AnyChar, 1),
                len => (Token::Literal(&rest[..len]), len),
            };
            rest = &rest[len..];
            Some(token)
        })
    }

    fn is_empty(self) -> bool {
        self.0.is_empty()
    }

    fn lead(self, text: &[u8]) -> Option<usize> {
        match self.tokens().next() {
            Some(Token::Literal(bytes)) => memmem::find(text, bytes),
            _ => Some(0),
        }
    }

    /// Of literal bytes alone by their number, so that bytes that are not UTF-8 match themselves.
    fn start(self, text: &[u8]) -> Option<usize> {
        match memchr(b'_', self.0) {
            None => text.len().checked_sub(self.0.len()),
            Some(_) => {
                let chars = self.0.iter().filter(|&&byte| byte & 0xc0 != 0x80);
                back_chars(text, chars.count())
            }
        }
    }
}

pub(crate) fn compile_text_compare(op: CmpOp, text: &str) -> Option<TextPred> {
    let bytes = Arc::from(text.as_bytes());
    match op {
        CmpOp::Eq => Some(TextPred::Eq(bytes)),
        CmpOp::NotEq => Some(TextPred::Ne(bytes)),
        _ => None,
    }
}

pub(crate) fn compile_text_in(values: &[&str], negated: bool) -> TextPred {
    let mut list: Vec<Arc<[u8]>> = values.iter().map(|s| Arc::from(s.as_bytes())).collect();
    list.sort_unstable_by(|a, b| a.as_ref().cmp(b.as_ref()));
    list.dedup_by(|a, b| a == b);
    let list = match list.len() {
        0 if !negated => return TextPred::Never,
        0..=8 => TextList::Small(list),
        _ => TextList::Set(list.into_iter().collect()),
    };
    TextPred::In { list, negated }
}

/// Compile a `LIKE` pattern. As in DuckDB: case-sensitive, no escape character, `%` is any
/// run of characters and `_` exactly one UTF-8 character.
pub(crate) fn compile_like(pattern: &str, negated: bool) -> TextPred {
    let segments: Vec<Compiled> = pattern.split('%').map(compile_segment).collect();
    let has_any_char = pattern.contains('_');
    let literal = |seg: &Compiled| -> Arc<[u8]> {
        match seg.tokens.first() {
            Some(Token::Literal(bytes)) => Arc::clone(bytes),
            _ => Arc::from(&b""[..]),
        }
    };
    let non_empty: Vec<&Compiled> = segments
        .iter()
        .filter(|seg| !seg.tokens.is_empty())
        .collect();
    let matcher = if non_empty.is_empty() {
        if segments.len() == 1 {
            LikeMatcher::Exact(Arc::from(&b""[..]))
        } else {
            LikeMatcher::Any
        }
    } else if has_any_char || non_empty.len() > 1 {
        LikeMatcher::Segments(segments)
    } else {
        let only = literal(non_empty[0]);
        match (pattern.starts_with('%'), pattern.ends_with('%')) {
            (false, false) => LikeMatcher::Exact(only),
            (false, true) => LikeMatcher::Prefix(only),
            (true, false) => LikeMatcher::Suffix(only),
            (true, true) => LikeMatcher::Contains(Box::new(Finder::new(&only[..]).into_owned())),
        }
    };
    TextPred::Like { matcher, negated }
}

fn compile_segment(part: &str) -> Compiled {
    let owned = |token| match token {
        Token::Literal(bytes) => Token::Literal(Arc::from(bytes)),
        Token::AnyChar => Token::AnyChar,
    };
    let tokens: Vec<Token<Arc<[u8]>>> = Written(part.as_bytes()).tokens().map(owned).collect();
    let lead = match tokens.first() {
        Some(Token::Literal(bytes)) => Some(Finder::new(&bytes[..]).into_owned()),
        _ => None,
    };
    Compiled {
        tokens,
        lead,
        chars: part.chars().count(),
    }
}

#[inline]
pub fn test_bytes(pred: &TextPred, slice: &[u8]) -> bool {
    match pred {
        TextPred::Never => false,
        TextPred::Eq(want) => slice == want.as_ref(),
        TextPred::Ne(want) => slice != want.as_ref(),
        TextPred::In { list, negated } => list.holds(slice) != *negated,
        TextPred::Like { matcher, negated } => like_match(matcher, slice) != *negated,
    }
}

/// Apply `pred` to selected rows. Matches [`TextPred`] / [`LikeMatcher`] once, outside the row loop.
pub(crate) fn retain_slices<'a>(
    pred: &TextPred,
    mask: &mut [u32],
    mut slice_of: impl FnMut(usize) -> Option<&'a [u8]>,
) {
    match pred {
        TextPred::Never => {
            for word in mask.iter_mut() {
                *word = 0;
            }
        }
        TextPred::Eq(want) => {
            let want = want.as_ref();
            crate::mask::retain(mask, |row| slice_of(row).is_some_and(|s| s == want));
        }
        TextPred::Ne(want) => {
            let want = want.as_ref();
            crate::mask::retain(mask, |row| slice_of(row).is_some_and(|s| s != want));
        }
        TextPred::In {
            list: TextList::Small(values),
            negated,
        } => {
            crate::mask::retain(mask, |row| {
                slice_of(row).is_some_and(|s| values.iter().any(|v| v.as_ref() == s) != *negated)
            });
        }
        TextPred::In {
            list: TextList::Set(values),
            negated,
        } => {
            crate::mask::retain(mask, |row| {
                slice_of(row).is_some_and(|s| values.contains(s) != *negated)
            });
        }
        TextPred::Like { matcher, negated } => {
            retain_like(matcher, *negated, mask, slice_of);
        }
    }
}

fn retain_like<'a>(
    matcher: &LikeMatcher,
    negated: bool,
    mask: &mut [u32],
    mut slice_of: impl FnMut(usize) -> Option<&'a [u8]>,
) {
    match matcher {
        LikeMatcher::Any => {
            if negated {
                for word in mask.iter_mut() {
                    *word = 0;
                }
            } else {
                crate::mask::retain(mask, |row| slice_of(row).is_some());
            }
        }
        LikeMatcher::Exact(needle) => {
            let needle = needle.as_ref();
            crate::mask::retain(mask, |row| {
                slice_of(row).is_some_and(|s| (s == needle) != negated)
            });
        }
        LikeMatcher::Prefix(needle) => {
            let needle = needle.as_ref();
            crate::mask::retain(mask, |row| {
                slice_of(row).is_some_and(|s| s.starts_with(needle) != negated)
            });
        }
        LikeMatcher::Suffix(needle) => {
            let needle = needle.as_ref();
            crate::mask::retain(mask, |row| {
                slice_of(row).is_some_and(|s| s.ends_with(needle) != negated)
            });
        }
        LikeMatcher::Contains(finder) => {
            crate::mask::retain(mask, |row| {
                slice_of(row).is_some_and(|s| finder.find(s).is_some() != negated)
            });
        }
        LikeMatcher::Segments(segments) => {
            crate::mask::retain(mask, |row| {
                slice_of(row).is_some_and(|s| match_compiled(segments, s) != negated)
            });
        }
    }
}

fn like_match(matcher: &LikeMatcher, haystack: &[u8]) -> bool {
    match matcher {
        LikeMatcher::Any => true,
        LikeMatcher::Exact(needle) => haystack == needle.as_ref(),
        LikeMatcher::Prefix(needle) => haystack.starts_with(needle.as_ref()),
        LikeMatcher::Suffix(needle) => haystack.ends_with(needle.as_ref()),
        LikeMatcher::Contains(finder) => finder.find(haystack).is_some(),
        LikeMatcher::Segments(segments) => match_compiled(segments, haystack),
    }
}

/// Whether `text` is LIKE `pattern`, as the matcher [`compile_like`] makes of it says, without
/// making one: for a pattern of one row, where making it would cost more than the match.
pub fn like(text: &[u8], pattern: &[u8]) -> bool {
    let Some(at) = memchr(b'%', pattern) else {
        return match_segments(Written(pattern), std::iter::empty(), None, text);
    };
    let (first, rest) = (&pattern[..at], &pattern[at + 1..]);
    let (middle, last) = match memrchr(b'%', rest) {
        Some(at) => (&rest[..at], &rest[at + 1..]),
        None => (&rest[..0], rest),
    };
    let middle = middle.split(|&byte| byte == b'%').map(Written);
    match_segments(Written(first), middle, Some(Written(last)), text)
}

fn match_compiled(segments: &[Compiled], text: &[u8]) -> bool {
    match segments {
        [] => false,
        [only] => match_segments(only, std::iter::empty(), None, text),
        [first, middle @ .., last] => match_segments(first, middle.iter(), Some(last), text),
    }
}

/// Segments in order: the first at 0, each middle one at its leftmost match, the last ending
/// at the end; an empty one anywhere. Without a `last` the pattern has no `%`, and the first is
/// the whole text. A segment spans a fixed number of characters, so the leftmost match also ends
/// earliest and no backtracking is needed: O(len * pattern).
fn match_segments<'p, S: Segment<'p>>(
    first: S,
    middle: impl Iterator<Item = S>,
    last: Option<S>,
    text: &[u8],
) -> bool {
    let Some(mut pos) = segment_at(first, text, 0) else {
        return false;
    };
    let Some(last) = last else {
        return pos == text.len();
    };
    for segment in middle.filter(|segment| !segment.is_empty()) {
        match find_segment(segment, text, pos) {
            Some(end) => pos = end,
            None => return false,
        }
    }
    last.start(text)
        .is_some_and(|start| start >= pos && segment_at(last, text, start) == Some(text.len()))
}

/// End of `segment` matched at byte `at`, if it matches there.
fn segment_at<'p>(segment: impl Segment<'p>, text: &[u8], mut at: usize) -> Option<usize> {
    #[cfg(test)]
    tests::TRIED.set(tests::TRIED.get() + 1);
    for token in segment.tokens() {
        match token {
            Token::Literal(bytes) => {
                if !text.get(at..)?.starts_with(bytes) {
                    return None;
                }
                at += bytes.len();
            }
            Token::AnyChar => {
                if at >= text.len() {
                    return None;
                }
                at += char_len(text, at);
            }
        }
    }
    Some(at)
}

/// End of the leftmost match of `segment` starting at or after `from`.
fn find_segment<'p>(segment: impl Segment<'p>, text: &[u8], from: usize) -> Option<usize> {
    let mut start = from;
    while start <= text.len() {
        let candidate = start + segment.lead(&text[start..])?;
        if let Some(end) = segment_at(segment, text, candidate) {
            return Some(end);
        }
        if candidate >= text.len() {
            return None;
        }
        start = candidate + char_len(text, candidate);
    }
    None
}

/// Byte offset `chars` UTF-8 characters before the end, if the text has that many.
fn back_chars(text: &[u8], chars: usize) -> Option<usize> {
    let mut at = text.len();
    for _ in 0..chars {
        if at == 0 {
            return None;
        }
        at -= 1;
        while at > 0 && text[at] & 0xc0 == 0x80 {
            at -= 1;
        }
    }
    Some(at)
}

/// Length of the UTF-8 character starting at `at` (1 for a stray byte, never past the end).
#[inline]
fn char_len(text: &[u8], at: usize) -> usize {
    let width = match text[at] {
        b if b < 0x80 => 1,
        b if b >> 5 == 0b110 => 2,
        b if b >> 4 == 0b1110 => 3,
        b if b >> 3 == 0b11110 => 4,
        _ => 1,
    };
    width.min(text.len() - at)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Reference LIKE over characters (exponential, fine for short inputs).
    fn oracle(pattern: &[char], text: &[char]) -> bool {
        match pattern.split_first() {
            None => text.is_empty(),
            Some(('%', rest)) => (0..=text.len()).any(|skip| oracle(rest, &text[skip..])),
            Some(('_', rest)) => !text.is_empty() && oracle(rest, &text[1..]),
            Some((ch, rest)) => text.first() == Some(ch) && oracle(rest, &text[1..]),
        }
    }

    /// Whether `text` is LIKE `pattern`: compiled and as written, which must agree.
    fn matches(pattern: &str, text: &str) -> bool {
        let compiled = test_bytes(&compile_like(pattern, false), text.as_bytes());
        let written = like(text.as_bytes(), pattern.as_bytes());
        assert_eq!(compiled, written, "{pattern:?} on {text:?}");
        compiled
    }

    #[test]
    fn compiled_text_pred_variants_cover_the_enum() {
        assert!(matches!(
            compile_text_compare(CmpOp::Eq, "x").unwrap(),
            TextPred::Eq(_)
        ));
        assert!(matches!(
            compile_text_compare(CmpOp::NotEq, "x").unwrap(),
            TextPred::Ne(_)
        ));
        assert!(matches!(
            compile_text_compare(CmpOp::Eq, "").unwrap(),
            TextPred::Eq(_)
        ));
        assert!(matches!(compile_text_in(&[], false), TextPred::Never));
        let small = |values: &[&str], not: bool| {
            matches!(
                compile_text_in(values, not),
                TextPred::In { list: TextList::Small(_), negated } if negated == not
            )
        };
        assert!(small(&["a"], false) && small(&["a"], true) && small(&[], true));
        let many: Vec<&str> = (0..12).map(|_| "x").collect();
        // After dedup this is one value.
        assert!(small(&many, false));
        let distinct: Vec<String> = (0..12).map(|i| format!("v{i}")).collect();
        let refs: Vec<&str> = distinct.iter().map(|s| s.as_str()).collect();
        assert!(matches!(
            compile_text_in(&refs, true),
            TextPred::In {
                list: TextList::Set(_),
                negated: true
            }
        ));
        assert!(matches!(compile_like("%", false), TextPred::Like { .. }));
    }

    #[test]
    fn empty_string_predicates() {
        for (op, empty, other) in [(CmpOp::Eq, true, false), (CmpOp::NotEq, false, true)] {
            let pred = compile_text_compare(op, "").unwrap();
            assert_eq!(test_bytes(&pred, b""), empty);
            assert_eq!(test_bytes(&pred, b"x"), other);
        }
    }

    #[test]
    fn like_contains_and_not() {
        assert!(matches("%google%", "xgoogley"));
        let not = compile_like("%.google.%", true);
        assert!(!test_bytes(&not, b"www.google.com"));
        assert!(test_bytes(&not, b"evil.com"));
    }

    #[test]
    fn single_wildcards_and_empty_patterns_do_not_panic() {
        for pattern in ["%", "%%", "_", "", "%_", "_%", "a%", "%a"] {
            for text in ["", "a", "ab", "е"] {
                let p: Vec<char> = pattern.chars().collect();
                let t: Vec<char> = text.chars().collect();
                assert_eq!(
                    matches(pattern, text),
                    oracle(&p, &t),
                    "{pattern:?} on {text:?}"
                );
            }
        }
    }

    #[test]
    fn underscore_matches_one_utf8_character() {
        assert!(matches("_да", "еда"));
        assert!(!matches("__да", "еда"));
        assert!(matches("_едь%", "ведь это"));
        assert!(matches("%ь_э%", "ведь это"));
    }

    #[test]
    fn matches_reference_on_random_patterns() {
        let alphabet = ['a', 'b', 'е', 'ж'];
        let pattern_chars = ['a', 'b', 'е', '%', '_'];
        let mut seed = 0x9e3779b97f4a7c15u64;
        let mut next = |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        for _ in 0..20_000 {
            let text: String = (0..next(9))
                .map(|_| alphabet[next(alphabet.len())])
                .collect();
            let pattern: String = (0..next(7))
                .map(|_| pattern_chars[next(pattern_chars.len())])
                .collect();
            let p: Vec<char> = pattern.chars().collect();
            let t: Vec<char> = text.chars().collect();
            assert_eq!(
                matches(&pattern, &text),
                oracle(&p, &t),
                "{pattern:?} on {text:?}"
            );
        }
    }

    /// Each predicate is tested twice, by design: [`test_bytes`] of one value, and
    /// [`retain_slices`] over a mask with the predicate matched once outside its loop. Every
    /// case of [`TextPred`] and of [`LikeMatcher`], negated and not, keeps by the mask exactly
    /// the rows the test of one value passes, and no NULL.
    #[test]
    fn a_mask_keeps_the_rows_the_test_of_one_value_passes() {
        let texts = [
            "",
            "a",
            "ab",
            "abc",
            "b",
            "ba",
            "bab",
            "xaby",
            "еда",
            "ведь это",
            "c",
        ];
        // More than eight texts, which an IN hashes.
        let many = ["", "a", "ab", "b", "c", "d", "e", "f", "g", "еда"];
        let mut preds = vec![TextPred::Never];
        for text in ["", "ab", "q"] {
            preds.extend(
                [CmpOp::Eq, CmpOp::NotEq].map(|op| compile_text_compare(op, text).unwrap()),
            );
        }
        for negated in [false, true] {
            for list in [&[][..], &["ab", "", "q"], &many] {
                preds.push(compile_text_in(list, negated));
            }
            for pattern in [
                "%", "", "ab", "ab%", "%ab", "%ab%", "a_", "%a%b%", "_да", "a%c",
            ] {
                preds.push(compile_like(pattern, negated));
            }
        }
        let rows = texts.len() + 2;
        // A NULL first and last, the texts between.
        let slice_of = |row: usize| texts.get(row.wrapping_sub(1)).map(|text| text.as_bytes());
        for pred in &preds {
            let mut mask = wcol_data::mask::full_mask(rows);
            retain_slices(pred, &mut mask, slice_of);
            for row in 0..rows {
                let passes = slice_of(row).is_some_and(|text| test_bytes(pred, text));
                let kept = wcol_data::mask::is_set(&mask, row);
                assert_eq!(kept, passes, "{pred:?} on row {row}");
            }
        }
        // Every case is among them: a new one fails to compile here until it is added.
        let of_list = |list: &TextList| match list {
            TextList::Small(_) => 0,
            TextList::Set(_) => 1,
        };
        let of_matcher = |matcher: &LikeMatcher| match matcher {
            LikeMatcher::Any => 0,
            LikeMatcher::Exact(_) => 1,
            LikeMatcher::Prefix(_) => 2,
            LikeMatcher::Suffix(_) => 3,
            LikeMatcher::Contains(_) => 4,
            LikeMatcher::Segments(_) => 5,
        };
        let case = |pred: &TextPred| match pred {
            TextPred::Never => 0,
            TextPred::Eq(_) => 1,
            TextPred::Ne(_) => 2,
            TextPred::In { list, negated } => 3 + of_list(list) + 2 * usize::from(*negated),
            TextPred::Like { matcher, negated } => {
                7 + of_matcher(matcher) + 6 * usize::from(*negated)
            }
        };
        let mut cases: Vec<usize> = preds.iter().map(case).collect();
        cases.sort_unstable();
        cases.dedup();
        assert_eq!(cases, (0..19).collect::<Vec<_>>());
    }

    /// A row's pattern and text may hold bytes that are not UTF-8: each is itself, and to `_` a
    /// character.
    #[test]
    fn stray_bytes_match_themselves() {
        let text = b"a\xff\xc3\xa9\x80";
        for (pattern, holds) in [
            (&b"a\xff%"[..], true),
            (b"%\xff%\x80", true),
            (b"%\xa9\x80", true),
            (b"a_%", true),
            (b"%\xfe%", false),
            (b"\xff%", false),
        ] {
            assert_eq!(like(text, pattern), holds, "{pattern:?}");
        }
    }

    std::thread_local! {
        /// The places of a text at which [`segment_at`] tried a segment, on this thread.
        pub(super) static TRIED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// A pattern tries each place of the text once, and once more for each segment it finds: no
    /// segment is tried again behind the one after it, which would cost the text's length to the
    /// power of the segments.
    #[test]
    fn many_wildcards_stay_linear() {
        let text = "a".repeat(200);
        for pattern in ["%a%a%a%q%", "%a%a%a_q%", "%_a%_a%_a%_q%", "a%_a%_a%q"] {
            TRIED.set(0);
            assert!(!matches(pattern, &text));
            // Compiled, and as written.
            let most = 2 * (text.len() + pattern.split('%').count());
            assert!(TRIED.get() <= most, "{pattern}: {} tries", TRIED.get());
        }
    }
}
