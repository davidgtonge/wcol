use super::*;
use wcol_data::error::ErrorClass;

/// ClickBench Q28's: a referrer's host, without `www.`.
pub(in crate::kernels::compute::text) const HOST: &str = r"^https?://(?:www\.)?([^/]+)/.*$";

pub(in crate::kernels::compute::text) fn replaced_text(
    pattern: &str,
    replacement: &str,
    value: &str,
) -> String {
    let mut replace = Replace::new(pattern, replacement).unwrap();
    let mut out = Vec::new();
    replace.replace_first(value.as_bytes(), &mut out);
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
    assert!(Replace::new("(", "").is_err());
    assert!(Replace::new(r"\pL", "").is_err());
    assert!(Replace::new("(?s)a", "").is_ok());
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
        let mut replace = Replace::new(pattern, replacement).unwrap();
        let mut out = Vec::new();
        replace.replace_all(value.as_bytes(), &mut out);
        assert_eq!(String::from_utf8(out).unwrap(), want, "{pattern} {value}");
    }
}

/// `\b` is ASCII's, as in RE2: DuckDB's answers with option `g`, checked by running it. What RE2
/// reads otherwise, or finds within a codepoint, is refused.
#[test]
fn word_boundaries_are_ascii() {
    for (pattern, value, want) in [
        (r"\bab", "éab", "é|"),
        (r"\b", "éab x_é", "é|ab| |x_|é"),
        (r"\bab", "xab", "xab"),
        (r"\bab\b", "(ab)", "(|)"),
        (r"ab\b", "ab_c ab", "ab_c |"),
        (r"a\b", "aé", "|é"),
        (r"(\b)+ab", "éab", "é|"),
        (r"\b", "", ""),
    ] {
        let mut replace = Replace::new(pattern, "|").unwrap();
        let mut out = Vec::new();
        replace.replace_all(value.as_bytes(), &mut out);
        assert_eq!(String::from_utf8(out).unwrap(), want, "{pattern} {value}");
        // The PikeVM, which searches a long value, finds what the backtracker does.
        let long = format!("{}{value}", "é ".repeat(8 * VISITED_BYTES));
        let mut out = Vec::new();
        replace.replace_all(long.as_bytes(), &mut out);
        let found = String::from_utf8(out).unwrap().contains('|');
        assert_eq!(found, want.contains('|'), "{pattern} in a long value");
    }
    for pattern in [r"a\B", r"\<a", r"a\>", r"\b{start}a"] {
        let refused = Regex::new(pattern).err().unwrap();
        assert!(
            matches!(refused, RegexError::NotRun { .. }),
            "{pattern}: {refused}"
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
    let mut replace = Replace::new(&HOST[1..], r"\1").unwrap();
    assert!(!replace.regex.planned() && Replace::new(HOST, "").unwrap().regex.planned());
    let longest = replace.regex.backtracker.max_haystack_len();
    for len in [longest - 1, longest, longest + 1, 8 * longest] {
        let value = format!("https://www.example.com/{}", "a".repeat(len - 24));
        assert_eq!(value.len(), len);
        let mut out = Vec::new();
        replace.replace_first(value.as_bytes(), &mut out);
        assert_eq!(out, b"example.com", "{len}");
    }
}

/// A regex finds a match anywhere in a value, as `regexp_matches` does, short or past what the
/// backtracker's visited set holds. A class this build leaves out is refused though it parses.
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
    assert!(Regex::new(r"\B").is_err() && parses(r"\B") && parses(r"\pL"));
}

/// What RE2 alone reads is a regular expression too, which is not run: DuckDB 2.0.1 answers each of
/// the first, and refuses each of the others.
#[test]
fn what_re2_alone_reads_is_a_regular_expression_not_run() {
    for pattern in [
        r#"{"id""#, "{", "a{", "a{b}", "a{1", "{,1}", "{01}", "a{01}", "a{,3}", r"\b{a}",
        r"\Qa.\E", r"a\C", r"\0", r"\101", "[a[b]", "[[]", r"[\d-z]",
    ] {
        assert!(Regex::new(pattern).is_err() && parses(pattern), "{pattern}");
    }
    for pattern in [
        "{1}", "{1,2}", "a{2,1}", r"\1", r"\8", r"\E", r"\h", "[", "[]", r"[a\]", "[a", r"[a-\d]",
        "(", ")", "*", "a|*",
    ] {
        assert!(!parses(pattern), "{pattern}");
    }
}

/// A Unicode class is a regular expression, which is not run, and its refusal says so; only a
/// pattern that is none is said not to parse.
#[test]
fn a_unicode_class_is_refused_as_not_run_not_as_unparsed() {
    let why = |pattern: &str| Regex::new(pattern).err().unwrap();
    for pattern in [r"\pL+x", r"\PL", r"\p{Greek}", r"[\p{Lu}a]", r"\p{Nope}"] {
        let not_run = RegexError::NotRun {
            pattern: pattern.into(),
            why: "Unicode classes are not run".into(),
        };
        assert_eq!(why(pattern), not_run);
        let said = format!("regular expression {pattern:?}: Unicode classes are not run");
        assert_eq!(not_run.to_string(), said);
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
    let why = |pattern: &str, rewrite: &str| Replace::new(pattern, rewrite).err().unwrap();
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
        let mut trimmed = Replace::new(pattern, replacement).unwrap();
        assert!(trimmed.regex.to_end, "{pattern}");
        let stepping = pattern.replace(".*$", ".*?$").replace(".*)$", ".*?)$");
        let mut stepped = Replace::new(&stepping, replacement).unwrap();
        assert!(!stepped.regex.to_end, "{stepping}");
        let (mut found, mut stepped_found) =
            (Regex::new(pattern).unwrap(), Regex::new(&stepping).unwrap());
        for value in values {
            let (mut a, mut b) = (Vec::new(), Vec::new());
            trimmed.replace_first(value.as_bytes(), &mut a);
            stepped.replace_first(value.as_bytes(), &mut b);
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
            !Replace::new(pattern, "").unwrap().regex.to_end,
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
    assert!(Replace::new(".{100}", "").is_err());
    for pattern in [HOST, "((a)|(b)|(c)|(d)|(e)|(f)|(g)|(h))*z", "(?:a?){40}z"] {
        let mut replace = Replace::new(pattern, "").unwrap();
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
    assert!(Replace::new(&groups, "\\1").is_err());
    assert!(Replace::new(&"(a)".repeat(MAX_GROUPS - 1), "\\9").is_ok());
    assert!(Replace::new("a{1000}b{1000}", "").is_err());
}

/// What `regex-syntax` parses, and RE2 reads otherwise or not at all, is refused, and what looks
/// like it but is the same in both runs: each as DuckDB 2.0.1 has it, as it has some 60,000
/// patterns made of these parts (2026-12-28).
#[test]
fn a_pattern_is_read_as_re2_reads_it_or_refused() {
    for pattern in [
        // Sets: to RE2, `&&`, `--`, `~~` and `[` are characters of a class.
        "[a&&b]",
        "[&&]",
        "[a-c--b]",
        "[a~~b]",
        "[a[b]]",
        "[a[^b]]",
        "[[.a.]]",
        "[[:foo:]]",
        // Ranges, from what comes first in its class.
        "[--a]",
        "[^--a]",
        "[]-a]",
        "[^]-a]",
        // Braces that are text.
        "a{ 1}",
        "a{1 }",
        "a{1, 2}",
        // Errors.
        "(?x)a b",
        "(?u)a",
        "(?-u:a)",
        "(?R)a",
        "(?<n>a)",
        "(?P<a.b>a)",
        r"\u0061",
        r"\u{61}",
        r"\U00000061",
        r"\U{61}",
        r"[\u0061]",
        "a**",
        "a+?+",
        "a{2}{2}",
        "(?:a**)",
        "b|a**",
    ] {
        let refused = Regex::new(pattern).err();
        let is_not_run = matches!(refused, Some(RegexError::NotRun { .. }));
        assert!(is_not_run, "{pattern}: {refused:?}");
    }
    // RE2 reads these, and the parser does not: should it come to, it may be otherwise.
    for pattern in ["a{,2}", "[a--b", "a{", "[[a]", r"\Qa\E", r"\C", r"\07"] {
        assert!(Regex::new(pattern).is_err(), "{pattern}");
    }
    for (pattern, value, want) in [
        ("[a&b]", "a&b-c", "|||-c"),
        ("[a-]", "a-b", "||b"),
        ("[-a]", "a-b", "||b"),
        ("[]-]", "a]-", "a||"),
        ("[]a]", "a]-", "||-"),
        (r"[a\-c]", "abc-", "|b||"),
        ("[[:alpha:]]", "a1:", "|1:"),
        ("[^[:digit:]]", "a1:", "|1|"),
        ("[[:^alpha:]_]", "a1_", "a||"),
        (r"[\w-]", "a-.", "||."),
        (r"\&\~\#\ \/", "&~# /", "|"),
        (r"\x61\x{62}", "ab", "|"),
        ("(?i)A(?-i)B", "aBab", "|ab"),
        ("(?U)a+", "aa", "||"),
        ("(?P<n_1>a)", "a", "|"),
        ("(?:a*)*b", "aab", "|"),
        ("a{2,}", "aaa", "|"),
    ] {
        let mut out = Vec::new();
        let mut replace = Replace::new(pattern, "|").unwrap();
        replace.replace_all(value.as_bytes(), &mut out);
        assert_eq!(
            String::from_utf8(out).unwrap(),
            want,
            "{pattern} in {value}"
        );
    }
}
