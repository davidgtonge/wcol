//! A regular expression's byte plan: an anchored pattern that is a sequence of literals,
//! optional literals, greedy runs of a class and groups around them, matched with byte compares
//! and `memchr` rather than an automaton ([`Plan::of`]). [`super::Regex`] searches with it where
//! a pattern has one and with its automata otherwise; on UTF-8 text the two find the same match
//! and groups, which `plan/tests.rs` checks on generated patterns.
//!
//! What keeps it a single pass: a run is followed by a literal whose first byte its class does
//! not take, or ends the plan, so a run never gives a byte back; only an optional literal is
//! tried both ways, taken first, as leftmost-first prefers. A class is planned only where its
//! code points are its bytes': every non-ASCII code point in it or none, so a run of bytes
//! stops where the run of code points does, and a run of at least one byte is one of at least
//! one code point.

use regex_automata::util::primitives::NonMaxUsize;
use regex_syntax::hir::{Class, Hir, HirKind, Look, Repetition};

/// The most steps a plan takes: a longer pattern is left to the automata, so a plan holds at
/// most [`plan_bytes`].
const MAX_STEPS: usize = 32;

/// The most a plan holds: its steps, a run's set of bytes each, and its literals' bytes, each of
/// which is at least one of the pattern's NFA states, of which it has at most `pattern_states`.
pub(crate) const fn plan_bytes(pattern_states: usize) -> usize {
    MAX_STEPS * (size_of::<Step>() + 256) + pattern_states
}

/// A pattern matched a step at a time from the value's start.
#[derive(Debug)]
pub struct Plan {
    steps: Box<[Step]>,
    end: End,
}

/// Where a plan's match may end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    /// Wherever its steps end.
    Anywhere,
    /// At the value's end: the pattern ends in `$`.
    Value,
}

#[derive(Debug)]
enum Step {
    /// These bytes.
    Literal(Box<[u8]>),
    /// These bytes if what follows then matches, else none: `(?:lit)?`.
    Optional(Box<[u8]>),
    /// As many bytes of `class` as there are, at least `min`: `[..]*` or `[..]+`.
    Run { class: Bytes, min: usize },
    /// A group's start or end: its slot.
    Mark(usize),
}

/// A class's bytes.
#[derive(Debug)]
enum Bytes {
    /// Every byte but one, which a run finds with `memchr`.
    AllBut(u8),
    /// Those set.
    Set(Box<[bool; 256]>),
}

impl Plan {
    /// `hir`'s plan, if it has one: `^` and then literals, `(?:lit)?`, greedy `*` and `+` runs
    /// of a class, and groups of those, none inside another, with a `$` at the end or none.
    pub fn of(hir: &Hir) -> Option<Self> {
        let parts = match hir.kind() {
            HirKind::Concat(parts) => parts.as_slice(),
            _ => std::slice::from_ref(hir),
        };
        let [start, parts @ ..] = parts else {
            return None;
        };
        if *start.kind() != HirKind::Look(Look::Start) {
            return None;
        }
        let (parts, end) = match parts {
            [init @ .., last] if *last.kind() == HirKind::Look(Look::End) => (init, End::Value),
            _ => (parts, End::Anywhere),
        };
        let mut steps = Vec::new();
        for part in parts {
            push_steps(part, Depth::Top, &mut steps)?;
        }
        (steps.len() <= MAX_STEPS && runs_never_give_back(&steps)).then(|| Self {
            steps: steps.into(),
            end,
        })
    }

    /// The match at `value`'s start, its groups' starts and ends in `slots` (the match's first),
    /// as many as `slots` has room for; `None`, and `slots` cleared, where there is none.
    pub fn search(&self, value: &[u8], slots: &mut [Option<NonMaxUsize>]) -> Option<()> {
        slots.fill(None);
        let Some(end) = self.match_from(0, 0, value, slots) else {
            slots.fill(None);
            return None;
        };
        set(slots, 0, 0);
        set(slots, 1, end);
        Some(())
    }

    /// Where the match of the steps from `step` on, from `at` in `value`, ends.
    fn match_from(
        &self,
        step: usize,
        at: usize,
        value: &[u8],
        slots: &mut [Option<NonMaxUsize>],
    ) -> Option<usize> {
        let Some(this) = self.steps.get(step) else {
            return (self.end == End::Anywhere || at == value.len()).then_some(at);
        };
        let next = step + 1;
        match this {
            Step::Literal(literal) => {
                starts_with(&value[at..], literal)?;
                self.match_from(next, at + literal.len(), value, slots)
            }
            Step::Optional(literal) => starts_with(&value[at..], literal)
                .and_then(|()| self.match_from(next, at + literal.len(), value, slots))
                .or_else(|| self.match_from(next, at, value, slots)),
            Step::Run { class, min } => {
                let len = class.run(&value[at..]);
                (len >= *min).then_some(())?;
                self.match_from(next, at + len, value, slots)
            }
            &Step::Mark(slot) => {
                set(slots, slot, at);
                self.match_from(next, at, value, slots)
            }
        }
    }
}

impl Bytes {
    /// The bytes of `class`: `None` unless its non-ASCII code points are all in it or none.
    fn of(class: &Class) -> Option<Self> {
        let Class::Unicode(class) = class else {
            return None;
        };
        let mut set = Box::new([false; 256]);
        let mut wide = 0;
        for range in class.ranges() {
            let (start, end) = (u32::from(range.start()), u32::from(range.end()));
            for byte in start..=end.min(0x7F) {
                set[byte as usize] = true;
            }
            if end >= 0x80 {
                wide += scalar_values(start.max(0x80), end);
            }
        }
        if wide == scalar_values(0x80, 0x10FFFF) {
            set[0x80..].fill(true);
        } else if wide != 0 {
            return None;
        }
        let mut outside = (0..=255u8).filter(|&byte| !set[usize::from(byte)]);
        Some(match (outside.next(), outside.next()) {
            (Some(byte), None) => Self::AllBut(byte),
            _ => Self::Set(set),
        })
    }

    fn has(&self, byte: u8) -> bool {
        match self {
            Self::AllBut(outside) => byte != *outside,
            Self::Set(set) => set[usize::from(byte)],
        }
    }

    /// How many of `value`'s first bytes are in the class.
    fn run(&self, value: &[u8]) -> usize {
        match self {
            Self::AllBut(outside) => memchr::memchr(*outside, value),
            Self::Set(set) => value.iter().position(|&byte| !set[usize::from(byte)]),
        }
        .unwrap_or(value.len())
    }
}

/// Whether a group may hold `hir`: one at the top may, one inside a group may not.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Depth {
    Top,
    InGroup,
}

/// `hir`'s steps onto `steps`; `None` where it has none.
fn push_steps(hir: &Hir, depth: Depth, steps: &mut Vec<Step>) -> Option<()> {
    match hir.kind() {
        HirKind::Empty => {}
        HirKind::Literal(literal) => steps.push(Step::Literal(literal.0.clone())),
        HirKind::Concat(parts) => {
            for part in parts {
                push_steps(part, depth, steps)?;
            }
        }
        HirKind::Capture(group) if depth == Depth::Top => {
            let slot = 2 * group.index as usize;
            steps.push(Step::Mark(slot));
            push_steps(&group.sub, Depth::InGroup, steps)?;
            steps.push(Step::Mark(slot + 1));
        }
        HirKind::Repetition(repetition) => steps.push(repeated(repetition)?),
        _ => return None,
    }
    Some(())
}

/// A greedy `(?:lit)?`, or a greedy `*` or `+` of a class, as a step.
fn repeated(repetition: &Repetition) -> Option<Step> {
    if !repetition.greedy {
        return None;
    }
    match (repetition.min, repetition.max, repetition.sub.kind()) {
        (0, Some(1), HirKind::Literal(literal)) => Some(Step::Optional(literal.0.clone())),
        (min @ (0 | 1), None, HirKind::Class(class)) => Some(Step::Run {
            class: Bytes::of(class)?,
            min: min as usize,
        }),
        _ => None,
    }
}

/// Whether each run is followed, past group marks, by a literal whose first byte its class does
/// not take, or ends the plan.
fn runs_never_give_back(steps: &[Step]) -> bool {
    steps.iter().enumerate().all(|(at, step)| {
        let Step::Run { class, .. } = step else {
            return true;
        };
        let next = steps[at + 1..]
            .iter()
            .find(|step| !matches!(step, Step::Mark(_)));
        match next {
            None => true,
            Some(Step::Literal(literal)) => !class.has(literal[0]),
            Some(_) => false,
        }
    })
}

/// The Unicode scalar values from `start` to `end`: the code points less the surrogates.
fn scalar_values(start: u32, end: u32) -> u32 {
    let surrogates = end
        .min(0xDFFF)
        .saturating_add(1)
        .saturating_sub(start.max(0xD800));
    end - start + 1 - surrogates
}

/// `Some` where `value` starts with `literal`. A byte loop: literals are short, and `memcmp`
/// is a call.
fn starts_with(value: &[u8], literal: &[u8]) -> Option<()> {
    let head = value.get(..literal.len())?;
    head.iter().zip(literal).all(|(a, b)| a == b).then_some(())
}

/// Slot `slot` to `at`, where `slots` has room for it: a regex built to say only whether a
/// value matches has no slots for its groups.
fn set(slots: &mut [Option<NonMaxUsize>], slot: usize, at: usize) {
    if let Some(slot) = slots.get_mut(slot) {
        *slot = NonMaxUsize::new(at);
    }
}

#[cfg(test)]
mod tests;
