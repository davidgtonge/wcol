//! What of `regex-syntax`'s patterns RE2 reads as it does: the rest is refused ([`unlike`]), and
//! what is ASCII's in RE2 alone written so ([`as_ascii`]).

use regex_syntax::ast::{
    AssertionKind, Ast, ClassSet, ClassSetItem, Flag, Flags, FlagsItemKind, GroupKind,
    HexLiteralKind, Literal, LiteralKind, RepetitionKind,
};

type Read = Result<(), &'static str>;

const UNREAD: &str = "RE2 does not read it so";
const SETS: &str = "a set within a class is not run";

/// Why `ast`, which `pattern` parses as, is refused, if it is: RE2 reads it otherwise, or not at
/// all. That is told by the pattern and not by the compiler, which knows Unicode's tables or not
/// by the features that a whole program builds `regex-syntax` and `regex-automata` with: beside
/// DataFusion it has them. The parser bounds how deep an `ast` is.
pub(super) fn unlike(pattern: &str, ast: &Ast) -> Read {
    let each = |asts: &[Ast]| asts.iter().try_for_each(|ast| unlike(pattern, ast));
    match ast {
        Ast::Empty(_) | Ast::Dot(_) | Ast::ClassPerl(_) => Ok(()),
        Ast::Literal(one) => literal(one),
        Ast::Flags(set) => flags(&set.flags),
        Ast::Assertion(assertion) => match assertion.kind {
            AssertionKind::StartLine
            | AssertionKind::EndLine
            | AssertionKind::StartText
            | AssertionKind::EndText
            | AssertionKind::WordBoundary => Ok(()),
            // RE2 finds a `\B` within a codepoint, its `\<` is a `<`, and of `\b{start}` and its
            // like it reads the braces as text.
            _ => Err("no word boundary but \\b is run"),
        },
        // RE2 has fewer of them.
        Ast::ClassUnicode(_) => Err("Unicode classes are not run"),
        Ast::ClassBracketed(class) => {
            // `[--a]` and `[]-a]` are ranges, from what is here a character of its own.
            let within = &pattern[class.span.start.offset + 1..];
            let within = within.strip_prefix('^').unwrap_or(within);
            let to = (within.strip_prefix(['-', ']'])).and_then(|to| to.strip_prefix('-'));
            match to.is_some_and(|to| !to.starts_with(']')) {
                true => Err(UNREAD),
                false => class_set(&class.kind),
            }
        }
        Ast::Repetition(repeated) => {
            // `a**` is an error, and braces with a space or without a least number are text.
            let op = &pattern[repeated.op.span.start.offset..repeated.op.span.end.offset];
            let is_counted = matches!(repeated.op.kind, RepetitionKind::Range(_));
            let is_text = is_counted && (op.starts_with("{,") || op.contains(char::is_whitespace));
            if is_text || matches!(*repeated.ast, Ast::Repetition(_)) {
                return Err(UNREAD);
            }
            unlike(pattern, &repeated.ast)
        }
        Ast::Group(group) => {
            match &group.kind {
                GroupKind::CaptureIndex(_) => {}
                GroupKind::NonCapturing(set) => flags(set)?,
                GroupKind::CaptureName {
                    starts_with_p,
                    name,
                } => {
                    let is_word = |c: char| c.is_ascii_alphanumeric() || c == '_';
                    if !starts_with_p || !name.name.chars().all(is_word) {
                        return Err(UNREAD);
                    }
                }
            }
            unlike(pattern, &group.ast)
        }
        Ast::Alternation(branches) => each(&branches.asts),
        Ast::Concat(parts) => each(&parts.asts),
    }
}

/// `&&`, `--`, `~~` and a `[` are characters of a class to RE2.
fn class_set(set: &ClassSet) -> Read {
    match set {
        ClassSet::Item(item) => class_item(item),
        ClassSet::BinaryOp(_) => Err(SETS),
    }
}

fn class_item(item: &ClassSetItem) -> Read {
    match item {
        ClassSetItem::Empty(_) | ClassSetItem::Ascii(_) | ClassSetItem::Perl(_) => Ok(()),
        ClassSetItem::Literal(one) => literal(one),
        ClassSetItem::Range(range) => literal(&range.start).and(literal(&range.end)),
        ClassSetItem::Unicode(_) => Err("Unicode classes are not run"),
        ClassSetItem::Bracketed(_) => Err(SETS),
        ClassSetItem::Union(union) => union.items.iter().try_for_each(class_item),
    }
}

/// RE2 has no `\u` and no `\U`.
fn literal(one: &Literal) -> Read {
    match one.kind {
        LiteralKind::HexFixed(HexLiteralKind::X) | LiteralKind::HexBrace(HexLiteralKind::X) => {
            Ok(())
        }
        LiteralKind::HexFixed(_) | LiteralKind::HexBrace(_) => Err(UNREAD),
        _ => Ok(()),
    }
}

/// RE2's flags are `i`, `m`, `s` and `U`.
fn flags(set: &Flags) -> Read {
    let is_re2s = |kind: &FlagsItemKind| match kind {
        FlagsItemKind::Negation => true,
        FlagsItemKind::Flag(flag) => matches!(
            flag,
            Flag::CaseInsensitive | Flag::MultiLine | Flag::DotMatchesNewLine | Flag::SwapGreed
        ),
    };
    let mut items = set.items.iter();
    items
        .all(|item| is_re2s(&item.kind))
        .then_some(())
        .ok_or(UNREAD)
}

/// `pattern`, of which nothing is [`unlike`] RE2's, with `\d`, `\w`, `\s`, their negations and
/// `\b` written as ASCII's: the classes in a bracketed one too, which may hold another here. Only
/// a pattern that parses may be rewritten: in `[!-\d]`, no range, the set's `[` would end one.
pub(super) fn as_ascii(pattern: &str) -> String {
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
            Some('b') => out.push_str(r"(?-u:\b)"),
            escaped => out.extend(['\\'].into_iter().chain(escaped)),
        }
    }
    out
}
