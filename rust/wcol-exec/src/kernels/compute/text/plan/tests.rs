use regex_automata::nfa::thompson::pikevm::PikeVM;
use regex_automata::util::syntax;
use regex_automata::Input;

use super::*;
use crate::kernels::compute::tests::Rng;
use crate::kernels::compute::text::Regex;
use crate::program::compute::Matches;

/// ClickBench Q28's pattern without its `.*$`.
const HOST: &str = r"^https?://(?:www\.)?([^/]+)/";

fn plan(pattern: &str) -> Option<Plan> {
    Plan::of(&syntax::parse(pattern).unwrap())
}

#[test]
fn a_plan_takes_anchored_literals_optionals_runs_and_groups() {
    let host = plan(HOST).unwrap();
    assert!(matches!(
        &host.steps[..],
        [
            Step::Literal(_),
            Step::Optional(_),
            Step::Literal(_),
            Step::Optional(_),
            Step::Mark(2),
            Step::Run {
                class: Bytes::AllBut(b'/'),
                min: 1
            },
            Step::Mark(3),
            Step::Literal(_),
        ]
    ));
    assert_eq!(host.end, End::Anywhere);
    assert_eq!(plan("^a[a-z]*$").unwrap().end, End::Value);
    for pattern in ["^[a-z]*/", "^.+", "^[^/]*/", "^(a)(?:b)?([ab]*)"] {
        assert!(plan(pattern).is_some(), "{pattern}");
    }
}

/// Unanchored patterns, alternation, nested groups, lazy or bounded repetition, a run another
/// run or an optional follows, a run its next literal could continue, and a class splitting
/// non-ASCII code points are left to the automata.
#[test]
fn a_plan_leaves_other_patterns_to_the_automata() {
    for pattern in [
        "a",
        "^a|b",
        "^((a))",
        "^a*?b",
        "^a{2,}",
        "^[ab]+[cd]+",
        "^[^/]+(?:x)?",
        "^[a-z]+a",
        "^[^/]+é",
        "^[а-я]+",
        "^[^é]*x",
        "^é+",
        "^(?i)a",
        "(?m)^a",
        "^(?:ab)+",
    ] {
        assert!(plan(pattern).is_none(), "{pattern}");
    }
    assert!(plan(&format!("^{}", "(a)?b".repeat(MAX_STEPS))).is_none());
}

/// Values that are not UTF-8 are searched as bytes rather than refused: a class that takes
/// every non-ASCII code point takes any byte past ASCII.
#[test]
fn a_plan_searches_bytes_that_are_not_utf8() {
    let mut slots = [None; 4];
    let host = plan(HOST).unwrap();
    assert_eq!(host.search(b"http://a\xFFb/c", &mut slots), Some(()));
    assert_eq!(
        slots.map(|s| s.map(NonMaxUsize::get)),
        [Some(0), Some(11), Some(7), Some(10)]
    );
    assert_eq!(host.search(b"\xFFhttp://a/", &mut slots), None);
    assert_eq!(slots, [None; 4]);
}

/// A pattern, from `rng`: an anchor, then pieces of the plan's shapes and a few beyond them,
/// over bytes that meet and miss their classes, and code points of two bytes.
fn pattern(rng: &mut Rng) -> String {
    const LITERALS: [&str; 10] = ["a", "b", "/", "ab", "ww.", "w", r"\.", "é", "a/", "é/"];
    const CLASSES: [&str; 8] = [
        "[^/]", "[a-z]", "[^a]", "[ab]", r"[^\.]", "[^/é]", ".", "[^é]",
    ];
    const REPEATS: [&str; 3] = ["+", "*", "?"];
    const ENDS: [&str; 4] = ["", "", "$", ".*$"];
    let mut pattern = String::from("^");
    for _ in 0..1 + rng.below(5) {
        let (literal, class) = (pick(rng, &LITERALS), pick(rng, &CLASSES));
        let repeat = pick(rng, &REPEATS);
        pattern += &match rng.below(5) {
            0 => literal.to_string(),
            1 => format!("(?:{literal})?"),
            2 => format!("{class}{repeat}"),
            3 => format!("({class}{repeat})"),
            _ => format!("({literal})"),
        };
    }
    pattern + pick(rng, &ENDS)
}

fn pick<'a>(rng: &mut Rng, options: &[&'a str]) -> &'a str {
    options[rng.below(options.len() as u64) as usize]
}

/// A value of up to 9 code points, from `rng`.
fn haystack(rng: &mut Rng) -> String {
    const ALPHABET: [&str; 8] = ["a", "b", "/", ".", "w", "é", "\n", "x"];
    (0..rng.below(10)).map(|_| pick(rng, &ALPHABET)).collect()
}

/// `patterns` patterns from `seed`, each with a plan searched as the PikeVM searches the whole
/// pattern, on `values` values each: the match, each group, and whether there is one. The
/// patterns planned.
fn planned_match_as_the_pikevm(seed: u64, patterns: usize, values: usize) -> usize {
    let mut rng = Rng(seed);
    let mut planned = 0;
    for _ in 0..patterns {
        let pattern = pattern(&mut rng);
        let (Ok(mut replace), Ok(mut found)) = (
            crate::kernels::compute::Replace::new(&pattern, "", Matches::First),
            Regex::new(&pattern),
        ) else {
            continue;
        };
        if !replace.regex.planned() {
            continue;
        }
        assert!(found.planned(), "{pattern}");
        planned += 1;
        let pikevm = PikeVM::new(&pattern).unwrap();
        let mut cache = pikevm.create_cache();
        let mut want = vec![None; pikevm.get_nfa().group_info().slot_len()];
        for _ in 0..values {
            let value = haystack(&mut rng);
            let input = Input::new(&value);
            let matched = pikevm.search_slots(&mut cache, &input, &mut want).is_some();
            let mut got = vec![None; want.len()];
            assert_eq!(
                replace.regex.search(&input, &mut got).is_some(),
                matched,
                "{pattern} on {value:?}"
            );
            if matched {
                assert_eq!(got, want, "{pattern} on {value:?}");
            }
            assert_eq!(found.is_match(value.as_bytes()), matched, "{pattern}");
        }
    }
    planned
}

/// The plan finds what the automata find, on patterns generated from a fixed seed.
#[test]
fn generated_patterns_match_as_the_pikevm_does() {
    let planned = planned_match_as_the_pikevm(0x9E37_79B9_7F4A_7C15, 3_000, 40);
    assert!(planned > 500, "{planned} planned");
}

/// As above, on many more patterns and values: `cargo test --release -- --ignored`.
#[test]
#[ignore]
fn many_generated_patterns_match_as_the_pikevm_does() {
    for seed in 1..=8u64 {
        planned_match_as_the_pikevm(seed.wrapping_mul(0x2545_F491_4F6C_DD1D), 50_000, 100);
    }
}
