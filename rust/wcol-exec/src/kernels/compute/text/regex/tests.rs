use super::*;
use wcol_data::error::ErrorClass;

/// ClickBench Q28's: a referrer's host, without `www.`.
pub(in crate::kernels::compute::text) const HOST: &str = r"^https?://(?:www\.)?([^/]+)/.*$";

pub(in crate::kernels::compute::text) fn replaced_text(
    pattern: &str,
    replacement: &str,
    value: &str,
) -> String {
    let mut replace = Replace::new(pattern, replacement, Matches::First).unwrap();
    let mut out = Vec::new();
    replace.replace_into(value.as_bytes(), &mut out);
    String::from_utf8(out).unwrap()
}

/// As DuckDB's RE2 rewrites: the first match alone, `\0` the match, a group the match leaves
/// out empty, `\\` a backslash, and a value with no match itself.
#[test]
fn a_replacement_rewrites_the_first_match_as_re2_does() {
    let host = |value| replaced_text(HOST, r"\1", value);
    assert_eq!(host("https://www.example.com/a/b?c"), "example.com");
    assert_eq!(host("http://example.com/"), "example.com");
    // No path, so no match: the value as it is.
    assert_eq!(host("http://example.com"), "http://example.com");
    assert_eq!(host(""), "");
    // `.` does not match a line break, as in RE2.
    assert_eq!(host("http://a.com/x\ny"), "http://a.com/x\ny");
    assert_eq!(replaced_text("b", "X", "abcb"), "aXcb");
    assert_eq!(replaced_text("(b)", r"[\1\0]", "abc"), "a[bb]c");
    assert_eq!(replaced_text("(z)?b", r"[\1]", "ab"), "a[]");
    assert_eq!(replaced_text("b", r"\\", "abc"), r"a\c");
    assert_eq!(replaced_text("é+", "e", "caféé!"), "cafe!");
}

#[test]
fn a_rewrite_names_groups_the_pattern_has() {
    assert_eq!(
        rewrite(r"<\1|\\>", 2).unwrap(),
        [
            Part::Text(b"<"[..].into()),
            Part::Group(1),
            Part::Text(br"|\>"[..].into()),
        ]
    );
    for bad in [r"\2", r"\x", "\\"] {
        assert!(rewrite(bad, 2).is_err(), "accepted {bad}");
    }
    assert!(Replace::new("(", "", Matches::First).is_err());
    assert!(Replace::new(r"\pL", "", Matches::First).is_err());
    assert!(Replace::new("(?s)a", "", Matches::First).is_ok());
}

/// DuckDB's answers with option `g`, checked by running it.
#[test]
fn a_replacement_rewrites_every_match_as_re2_does() {
    for (pattern, replacement, value, want) in [
        ("[0-9]", "X", "a1b2", "aXbX"),
        ("b*", "-", "abc", "-a-c-"),
        ("a*?", "-", "baac", "-b-a-a-c-"),
        ("", "-", "éa", "-é-a-"),
        ("^a", "-", "aaa", "-aa"),
        ("(a)(b)?", r"<\2\1>", "abaca", "<ba><a>c<a>"),
        ("a.*$", "-", "bab a", "b-"),
        ("a.*$", "-", "ab\nab", "ab\n-"),
        ("x", "-", "", ""),
    ] {
        let mut replace = Replace::new(pattern, replacement, Matches::All).unwrap();
        let mut out = Vec::new();
        replace.replace_into(value.as_bytes(), &mut out);
        assert_eq!(String::from_utf8(out).unwrap(), want, "{pattern} {value}");
    }
}

/// RE2 reads `\b` as ASCII's, where `regex-automata` with Unicode's classes would read it as
/// Unicode: built without them, it refuses it.
#[test]
fn word_boundaries_are_refused_rather_than_read_as_unicode() {
    for pattern in [r"\b", r"a\B"] {
        assert!(
            Replace::new(pattern, "", Matches::First).is_err(),
            "accepted {pattern}"
        );
    }
    assert_eq!(replaced_text("[[:word:]]", "X", "éa"), "éX");
    assert_eq!(replaced_text(r"\w", "X", "éa"), "éX");
    assert_eq!(replaced_text(r"\d", "X", "٣3"), "٣X");
}

/// `.` and a negated class match a codepoint, as in RE2, never part of one.
#[test]
fn a_dot_matches_a_codepoint() {
    assert_eq!(replaced_text("^.", "X", "é!"), "X!");
    assert_eq!(replaced_text("^..$", "X", "éa"), "X");
    assert_eq!(replaced_text("^[^/]", "X", "яa/"), "Xa/");
}

/// `(?i)` folds Unicode's simple case, as RE2 does: the Kelvin sign is a `k`, a final sigma
/// a `Σ`.
#[test]
fn ignoring_case_folds_unicode_simple_case() {
    assert_eq!(replaced_text("(?i)b", "X", "ABC"), "AXC");
    assert_eq!(replaced_text("(?i)k", "X", "\u{212A}"), "X");
    assert_eq!(replaced_text("(?i)Σ", "X", "ς"), "X");
    assert_eq!(replaced_text("(?i)é", "X", "É"), "X");
    assert_eq!(replaced_text("(?si:a.)", "X", "A\n"), "X");
}

/// A value longer than the backtracker's visited set holds goes to the PikeVM, with the same
/// match: for a pattern without a byte plan, which searches values of any length itself.
#[test]
fn a_long_value_matches_as_a_short_one_does() {
    let mut replace = Replace::new(&HOST[1..], r"\1", Matches::First).unwrap();
    assert!(
        !replace.regex.planned()
            && Replace::new(HOST, "", Matches::First)
                .unwrap()
                .regex
                .planned()
    );
    let longest = replace.regex.backtracker.max_haystack_len();
    for len in [longest - 1, longest, longest + 1, 8 * longest] {
        let value = format!("https://www.example.com/{}", "a".repeat(len - 24));
        assert_eq!(value.len(), len);
        let mut out = Vec::new();
        replace.replace_into(value.as_bytes(), &mut out);
        assert_eq!(out, b"example.com", "{len}");
    }
}

/// A regex finds a match anywhere in a value, as `regexp_matches` does, short or past what the
/// backtracker's visited set holds. A class this build leaves out is refused though it parses;
/// what does not parse is no regular expression.
#[test]
fn a_regex_finds_a_match_in_short_and_long_values() {
    let mut regex = Regex::new(r"google\.(com|ru)").unwrap();
    let longest = regex.backtracker.max_haystack_len();
    for len in [0, longest, longest + 1, 4 * longest] {
        let pad = "a".repeat(len);
        assert!(
            regex.is_match(format!("{pad}google.ru").as_bytes()),
            "{len}"
        );
        assert!(
            !regex.is_match(format!("{pad}google.de").as_bytes()),
            "{len}"
        );
    }
    assert!(Regex::new("[а-я]+").unwrap().is_match("фильм".as_bytes()));
    assert!(Regex::new(r"\b").is_err() && parses(r"\b") && parses(r"\pL"));
    assert!(!parses("google(") && !parses("a{2,1}") && !parses("*"));
}

/// A Unicode class is a regular expression, which this build leaves out, and its refusal says
/// so; only a pattern that is none is said not to parse.
#[test]
fn a_unicode_class_is_refused_as_left_out_not_as_unparsed() {
    let why = |pattern: &str| Regex::new(pattern).err().unwrap();
    for pattern in [r"\pL+x", r"\PL", r"\p{Greek}", r"[\p{Lu}a]", r"\p{Nope}"] {
        let left_out = RegexError::NotRun {
            pattern: pattern.into(),
            why: "Unicode classes are not built in".into(),
        };
        assert_eq!(why(pattern), left_out);
        let said = format!("regular expression {pattern:?}: Unicode classes are not built in");
        assert_eq!(left_out.to_string(), said);
    }
    let unparsed = RegexError::NotARegex {
        pattern: "a(".into(),
    };
    assert_eq!(why("a("), unparsed);
    let said = r#"regular expression "a(": error parsing pattern"#;
    assert_eq!(unparsed.to_string(), said);
}

/// Each way a pattern or rewrite is not run has its own error, worded as before; a task that
/// meets one fails as a bug, since its planner refuses by the same errors.
#[test]
fn each_refusal_is_its_own_error_and_a_bug_in_a_task() {
    let why = |pattern: &str, rewrite: &str| {
        Replace::new(pattern, rewrite, Matches::First)
            .err()
            .unwrap()
    };
    let cases = [
        (
            why(&"(a)".repeat(MAX_GROUPS), ""),
            RegexError::TooManyGroups,
            "REGEXP_REPLACE pattern with more than 9 groups",
        ),
        (
            why("(a)", r"\2"),
            RegexError::NoSuchGroup { group: 2, last: 1 },
            "REGEXP_REPLACE rewrite names group 2 of a pattern with 1",
        ),
        (
            why("a", r"\x"),
            RegexError::StrayBackslash,
            "a backslash in a REGEXP_REPLACE rewrite comes before a digit or a backslash",
        ),
        (
            why("a(", ""),
            RegexError::NotARegex {
                pattern: "a(".into(),
            },
            r#"regular expression "a(": error parsing pattern"#,
        ),
    ];
    for (found, error, said) in cases {
        assert_eq!(found, error);
        let failed = WcolError::from(found);
        assert_eq!((failed.class(), failed.as_str()), (ErrorClass::Bug, said));
    }
    assert!(matches!(why(".{100}", ""), RegexError::NotRun { .. }));
}

/// `\d`, `\w` and `\s` are ASCII's, as RE2 reads them, alone, negated and in a bracketed class;
/// an escaped backslash before the letter is no class, and a range to one is no expression.
#[test]
fn perl_classes_are_ascii() {
    let cases = [
        (r"^\d+$", "2013", true),
        (r"^\d$", "\u{663}", false),
        (r"^\D$", "\u{663}", true),
        (r"^\w+$", "aZ_9", true),
        (r"^\w$", "ж", false),
        (r"^\W$", "ж", true),
        (r"^\s+$", "\t\n\u{c}\r ", true),
        (r"^\s$", "\u{b}", false),
        (r"^\s$", "\u{a0}", false),
        (r"^\S$", "\u{a0}", true),
        (r"^[\d.-]+$", "1.2-3", true),
        (r"^[^\d\s]+$", "ab", true),
        (r"^[^\d\s]+$", "a 1", false),
        (r"^[\D]$", "7", false),
        (r"^\\d$", r"\d", true),
        (r"^\\d$", "7", false),
    ];
    for (pattern, value, expected) in cases {
        let found = Regex::new(pattern).unwrap().is_match(value.as_bytes());
        assert_eq!(found, expected, "{pattern} in {value:?}");
    }
    assert!(Regex::new(r"[!-\d]").is_err());
}

/// A pattern ending in `.*$` matches as the same pattern ending in `.*?$` does, through which
/// the backtracker steps: on to the value's end, its groups as they were, and past a line
/// break, where `.` stops, as the whole pattern does. Only `.*$` outside any group, with `.` any
/// codepoint but a line break and `$` the value's end, is left to run on to the end.
#[test]
fn a_trailing_dot_star_end_matches_as_stepping_through_it_does() {
    let long = format!("http://a.com/{}", "é".repeat(2000));
    let values = [
        "",
        "abc",
        "xbcy",
        "http://www.a.com/b/c",
        "http://a.com/x\ny",
        "a\nb",
        "ab\n",
        "bc\nbx",
        "\nab",
        "é/bé",
        &long,
    ];
    for (pattern, replacement) in [
        (HOST, r"\1"),
        ("b(c)?.*$", r"[\0\1]"),
        (".*$", "X"),
        ("(a|b).*$", r"<\1>"),
        ("(?i)^(?:A.*)$", "X"),
    ] {
        let mut trimmed = Replace::new(pattern, replacement, Matches::First).unwrap();
        assert!(trimmed.regex.to_end, "{pattern}");
        let stepping = pattern.replace(".*$", ".*?$").replace(".*)$", ".*?)$");
        let mut stepped = Replace::new(&stepping, replacement, Matches::First).unwrap();
        assert!(!stepped.regex.to_end, "{stepping}");
        let (mut found, mut stepped_found) =
            (Regex::new(pattern).unwrap(), Regex::new(&stepping).unwrap());
        for value in values {
            let (mut a, mut b) = (Vec::new(), Vec::new());
            trimmed.replace_into(value.as_bytes(), &mut a);
            stepped.replace_into(value.as_bytes(), &mut b);
            assert_eq!(a, b, "{pattern} on {value:?}");
            let matched = found.is_match(value.as_bytes());
            assert_eq!(
                matched,
                stepped_found.is_match(value.as_bytes()),
                "{pattern} on {value:?}"
            );
        }
    }
    for pattern in [
        "(.*$)", "(?m)a.*$", "(?s)a.*$", "a.*", "a.+$", "a.*?$", "(?U)a.*$", "a|b.*$",
    ] {
        assert!(
            !Replace::new(pattern, "", Matches::First)
                .unwrap()
                .regex
                .to_end,
            "{pattern}"
        );
    }
}

/// `.` takes a line break only under `s`, and `$` ends a line only under `m`, as DuckDB 1.5.3
/// answers: with the trailing `.*$` trimmed or not.
#[test]
fn a_line_break_ends_dot_but_for_s_and_dollar_under_m() {
    let broken = "xa\nb";
    assert_eq!(replaced_text("a.*$", "X", broken), broken);
    assert_eq!(replaced_text("(?s)a.*$", "X", broken), "xX");
    assert_eq!(replaced_text("(?m)a.*$", "X", broken), "xX\nb");
    let found =
        |pattern: &str, value: &str| Regex::new(pattern).unwrap().is_match(value.as_bytes());
    assert!(!found("^x.*$", broken));
    assert!(found("(?s)^x.*$", broken));
    assert!(found("(?m)^x.*$", broken));
    assert!(!found("^(?:x.*)$", broken));
    assert!(found("(?s)^(?:x.*)$", broken));
    assert!(found("x.*$", "b\nxa"));
}

/// What [`REGEX_BYTES`] counts on: at most `PATTERN_BYTES / 16` states, a visited set within
/// [`VISITED_BYTES`] that takes values up to `8 * VISITED_BYTES / states` bytes, and a PikeVM
/// cache within 512 bytes a state, for patterns heavy in groups and branches.
#[test]
fn a_pattern_holds_within_its_bound() {
    assert!(Replace::new(".{100}", "", Matches::First).is_err());
    for pattern in [HOST, "((a)|(b)|(c)|(d)|(e)|(f)|(g)|(h))*z", "(?:a?){40}z"] {
        let mut replace = Replace::new(pattern, "", Matches::First).unwrap();
        let states = replace.regex.pikevm.get_nfa().states().len();
        assert!(states <= PATTERN_BYTES / 16, "{pattern}");
        let backtracked = replace.regex.backtracker.get_nfa().states().len();
        assert!(backtracked <= states, "{pattern}");
        let longest = replace.regex.backtracker.max_haystack_len();
        assert_eq!(longest, 8 * VISITED_BYTES / backtracked - 1, "{pattern}");
        for len in [longest, 4 * longest] {
            assert_eq!(replace.find(&Input::new(&"a".repeat(len))), None);
            // With no match the stack is empty: the visited set alone.
            assert!(replace.regex.backtracker_cache.memory_usage() <= VISITED_BYTES);
            assert!(replace.regex.pikevm_cache.memory_usage() <= 512 * states);
        }
    }
}

#[test]
fn a_pattern_past_its_bounds_is_refused() {
    let groups = "(a)".repeat(MAX_GROUPS);
    assert!(Replace::new(&groups, "\\1", Matches::First).is_err());
    assert!(Replace::new(&"(a)".repeat(MAX_GROUPS - 1), "\\9", Matches::First).is_ok());
    assert!(Replace::new("a{1000}b{1000}", "", Matches::First).is_err());
}
