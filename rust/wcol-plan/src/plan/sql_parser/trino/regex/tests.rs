use super::Pattern;

#[test]
fn reads_what_finds_the_same_as_it_is() {
    for pattern in [
        "",
        "google",
        r"^https?://(?:www\.)?([^/]+)/.*",
        r"(?i)utm_source=([\w.-]+)|\d{4}-\d{2}",
        r"a+?b*?(c|d){2,3}\/\x41\t",
        "яндекс[а-я]+",
    ] {
        let read = Pattern::read(pattern).unwrap();
        assert_eq!(
            (read.text.as_str(), read.finds.as_str()),
            (pattern, pattern)
        );
    }
}

#[test]
fn a_space_is_a_vertical_tab_too_and_an_end_before_a_line_break() {
    for (pattern, text, finds) in [
        (r"\s+", r"[\t-\r ]+", r"[\t-\r ]+"),
        (r"[\s,]\S", r"[[\t-\r ],][^\t-\r ]", r"[[\t-\r ],][^\t-\r ]"),
        (r"^a$", r"^a$", r"^a(?:\n?\z)"),
        (
            r"(?i)a$|(b|\s$)",
            r"(?i)a$|(b|[\t-\r ]$)",
            r"(?i)a(?:\n?\z)|(b|[\t-\r ](?:\n?\z))",
        ),
    ] {
        let read = Pattern::read(pattern).unwrap();
        assert_eq!((read.text.as_str(), read.finds.as_str()), (text, finds));
    }
}

#[test]
fn refuses_what_may_find_another() {
    for pattern in [
        // Possessive, or of an empty text.
        "a*+b",
        "a{2}+",
        "(a*)+",
        "(?:a|)*",
        "a{2}?",
        "a{,2}",
        // Not at the end of what is found.
        "a$b",
        "(a$)?",
        "(?:a$)b",
        r"\bword\b",
        r"\pL",
        "[[:alpha:]]",
        "[a&&b]",
        "[a[b]]",
        "[]a]",
        r"\'",
        r"\xE9",
        r"\x{41}",
        "a(?i)b",
        "(?s)a",
        "(?i:a)",
        "(?i)[^a]",
        r"(?i)\W",
        "(?P<n>a)",
        "(?<n>a)",
        // Parsed by neither engine here.
        "a(?=b)",
        r"(a)\1",
        "(a",
    ] {
        assert!(Pattern::read(pattern).is_err(), "{pattern}");
    }
}

#[test]
fn a_replacement_names_groups_by_a_dollar() {
    let nine = Pattern::read("(1)(2)(3)(4)(5)(6)(7)(8)(9)").unwrap();
    let none = Pattern::read("x").unwrap();
    for (pattern, replacement, want) in [
        (&nine, "$1-$9", Some(r"\1-\9")),
        // Of a pattern with as many groups, the fifth; else the match and a 5.
        (&nine, "$05", Some(r"\5")),
        (&none, "$05", Some(r"\05")),
        (&nine, "$10", Some(r"\10")),
        (&none, r"\$1\\ \x \1", Some(r"$1\\ x 1")),
        (&none, "$1", None),
        (&nine, "${name}", None),
        (&nine, "$", None),
        (&nine, r"\", None),
    ] {
        let read = pattern.replacement(replacement);
        assert_eq!(read.ok().as_deref(), want, "{replacement}");
    }
}

#[test]
fn extracts_a_group_that_every_match_has() {
    let extract = |pattern: &str, group| Pattern::read(pattern).unwrap().extract(group).ok();
    let whole =
        |inner: &str, group: &str| Some((format!("(?s:^.*?){inner}(?s:.*$)"), group.to_string()));
    assert_eq!(extract("(?i)a|b", 0), whole("((?i)a|b)", r"\1"));
    assert_eq!(extract("(a)((b)+)", 3), whole("(?:(a)((b)+))", r"\3"));
    for (pattern, group) in [
        ("(a)?b", 1),
        ("(a)|b", 1),
        ("(?:(a)|b)+", 1),
        ("(a)", 2),
        ("a", -1),
    ] {
        assert_eq!(extract(pattern, group), None, "{pattern}");
    }
}
