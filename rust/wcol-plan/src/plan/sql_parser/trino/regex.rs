//! Trino's regular expressions, which Joni runs, as those here that find the same: what a pattern
//! may hold is listed, and the rest refused. `docs/sql.md` says where a match may still differ.

use regex_syntax::ast::parse::Parser;
use regex_syntax::ast::{
    AssertionKind, Ast, ClassPerl, ClassPerlKind, ClassSet, ClassSetItem, GroupKind,
    HexLiteralKind, Literal, LiteralKind, Repetition, RepetitionKind, RepetitionRange, Span,
};

const DIFFERS: &str = "a regular expression that may differ";

/// A pattern of Trino's, read.
pub struct Pattern {
    /// The pattern here, but that Trino's `$` is also before a line break that ends the text.
    pub text: String,
    /// One found in just the texts that Trino finds the pattern in.
    pub finds: String,
    /// Each group, from the first, by whether every match has it.
    groups: Vec<bool>,
    may_be_empty: bool,
}

impl Pattern {
    pub fn read(pattern: &str) -> Result<Self, &'static str> {
        // Later in a pattern, Joni's flag holds for other parts than here.
        let (flag, body) = match pattern.strip_prefix("(?i)") {
            Some(body) => ("(?i)", body),
            None => ("", pattern),
        };
        let ast = Parser::new().parse(body).map_err(|_| DIFFERS)?;
        let mut reader = Reader {
            body,
            folds: !flag.is_empty(),
            groups: Vec::new(),
            spaces: Vec::new(),
            ends: Vec::new(),
        };
        let may_be_empty = reader.read(
            &ast,
            Place {
                last: true,
                always: true,
            },
        )?;
        let text = replaced(body, &reader.spaces);
        let mut edits = reader.spaces;
        edits.extend(reader.ends.iter().map(|&end| (end, r"(?:\n?\z)")));
        edits.sort_by_key(|(span, _)| span.start.offset);
        Ok(Self {
            text: format!("{flag}{text}"),
            finds: format!("{flag}{}", replaced(body, &edits)),
            groups: reader.groups,
            may_be_empty,
        })
    }

    /// It, where each match can be replaced: next to another, Joni finds an empty one that RE2
    /// does not.
    pub fn each_match(self) -> Result<Self, &'static str> {
        match self.may_be_empty {
            true => Err("each match of a regular expression that may be empty"),
            false => Ok(self),
        }
    }

    /// What replaces a match by `replacement`, in which `$1` is a group and `\` makes what follows
    /// itself, where `\1` is one.
    pub fn replacement(&self, replacement: &str) -> Result<String, &'static str> {
        const ILLEGAL: &str = "a replacement but of text and groups by number";
        let mut out = String::with_capacity(replacement.len());
        let mut chars = replacement.chars().peekable();
        while let Some(c) = chars.next() {
            let itself = match c {
                '$' => {
                    let mut group = digit(chars.next()).ok_or(ILLEGAL)?;
                    if group > self.groups.len() {
                        return Err(ILLEGAL);
                    }
                    // As many digits as still name a group.
                    while let Some(longer) = digit(chars.peek().copied())
                        .map(|digit| 10 * group + digit)
                        .filter(|&longer| longer <= self.groups.len())
                    {
                        group = longer;
                        chars.next();
                    }
                    if group > 9 {
                        return Err(ILLEGAL);
                    }
                    out += &format!(r"\{group}");
                    continue;
                }
                '\\' => chars.next().ok_or(ILLEGAL)?,
                c => c,
            };
            match itself {
                '\\' => out += r"\\",
                itself => out.push(itself),
            }
        }
        Ok(out)
    }

    /// A pattern that takes the whole of a text that has a match, and the replacement that leaves
    /// the match's `group`, 0 the match itself.
    pub fn extract(&self, group: i64) -> Result<(String, String), &'static str> {
        let text = &self.text;
        let around = |inner: String| format!(r"(?s:^.*?){inner}(?s:.*$)");
        if group == 0 {
            return Ok((around(format!("({text})")), r"\1".into()));
        }
        let at = usize::try_from(group - 1).map_err(|_| DIFFERS)?;
        match self.groups.get(at) {
            Some(true) if group <= 9 => Ok((around(format!("(?:{text})")), format!(r"\{group}"))),
            Some(true) => Err("a group past the ninth"),
            // Trino gives NULL for one the match leaves out.
            Some(false) => Err("a group that a match may leave out"),
            None => Err("a group that the pattern does not have"),
        }
    }
}

fn digit(c: Option<char>) -> Option<usize> {
    c.and_then(|c| c.to_digit(10)).map(|digit| digit as usize)
}

/// Where in a pattern an expression is.
#[derive(Clone, Copy)]
struct Place {
    /// Nothing follows it.
    last: bool,
    /// Every match has it.
    always: bool,
}

struct Reader<'p> {
    body: &'p str,
    folds: bool,
    groups: Vec<bool>,
    /// The `\s` and `\S`, of which Trino's space is one more.
    spaces: Vec<(Span, &'static str)>,
    /// The `$`.
    ends: Vec<Span>,
}

impl Reader<'_> {
    /// Whether `ast` may match no text, if it finds here what it does in Joni.
    fn read(&mut self, ast: &Ast, at: Place) -> Result<bool, &'static str> {
        match ast {
            Ast::Empty(_) => Ok(true),
            Ast::Literal(literal) => is_alike(literal).then_some(false).ok_or(DIFFERS),
            Ast::Dot(_) => Ok(false),
            Ast::ClassPerl(class) => self.read_perl(class).map(|()| false),
            Ast::ClassBracketed(class) => {
                // Which of the letters that fold to one a negated set leaves out is not known.
                if self.folds && class.negated {
                    return Err(DIFFERS);
                }
                let ClassSet::Item(item) = &class.kind else {
                    return Err(DIFFERS);
                };
                self.read_item(item).map(|()| false)
            }
            Ast::Assertion(assertion) => match assertion.kind {
                AssertionKind::StartLine | AssertionKind::StartText | AssertionKind::EndText => {
                    Ok(true)
                }
                AssertionKind::EndLine if at.last => {
                    self.ends.push(assertion.span);
                    Ok(true)
                }
                _ => Err(DIFFERS),
            },
            Ast::Repetition(repetition) => self.read_repetition(repetition, at),
            Ast::Group(group) => {
                match &group.kind {
                    GroupKind::CaptureIndex(_) => self.groups.push(at.always),
                    GroupKind::NonCapturing(flags) if flags.items.is_empty() => {}
                    // Beside a named group, Joni's others are none.
                    GroupKind::NonCapturing(_) | GroupKind::CaptureName { .. } => {
                        return Err(DIFFERS)
                    }
                }
                self.read(&group.ast, at)
            }
            Ast::Alternation(alternation) => {
                let at = Place {
                    always: false,
                    ..at
                };
                (alternation.asts.iter())
                    .try_fold(false, |any, branch| Ok(self.read(branch, at)? | any))
            }
            Ast::Concat(concat) => {
                let end = concat.asts.len() - 1;
                let mut parts = concat.asts.iter().enumerate();
                parts.try_fold(true, |all, (part, ast)| {
                    let last = at.last && part == end;
                    Ok(self.read(ast, Place { last, ..at })? & all)
                })
            }
            Ast::Flags(_) | Ast::ClassUnicode(_) => Err(DIFFERS),
        }
    }

    fn read_repetition(
        &mut self,
        repetition: &Repetition,
        at: Place,
    ) -> Result<bool, &'static str> {
        let Repetition {
            op, greedy, ast, ..
        } = repetition;
        let least = match op.kind {
            RepetitionKind::ZeroOrOne | RepetitionKind::ZeroOrMore => 0,
            RepetitionKind::OneOrMore => 1,
            // Of `{n}?` and `{,n}` Joni's syntaxes make different things.
            RepetitionKind::Range(RepetitionRange::Exactly(_)) if !greedy => return Err(DIFFERS),
            RepetitionKind::Range(_) if self.body[op.span.start.offset..].starts_with("{,") => {
                return Err(DIFFERS)
            }
            RepetitionKind::Range(
                RepetitionRange::Exactly(least)
                | RepetitionRange::AtLeast(least)
                | RepetitionRange::Bounded(least, _),
            ) => least,
        };
        // `a*+` never gives back there, and is `(a*)+` here.
        if matches!(**ast, Ast::Repetition(_)) {
            return Err(DIFFERS);
        }
        let inside = Place {
            last: false,
            always: at.always && least > 0,
        };
        // How often an empty text is repeated, each engine settles its own way.
        if self.read(ast, inside)? {
            return Err(DIFFERS);
        }
        Ok(least == 0)
    }

    fn read_item(&mut self, item: &ClassSetItem) -> Result<(), &'static str> {
        // An unescaped `]` first in a set is itself here, and may end it there.
        let itself = |literal: &Literal| {
            let bracket = literal.c == ']' && literal.kind == LiteralKind::Verbatim;
            is_alike(literal) && !bracket
        };
        let alike = match item {
            ClassSetItem::Empty(_) => true,
            ClassSetItem::Literal(literal) => itself(literal),
            ClassSetItem::Range(range) => itself(&range.start) && itself(&range.end),
            ClassSetItem::Perl(class) => return self.read_perl(class),
            ClassSetItem::Union(union) => {
                return union.items.iter().try_for_each(|item| self.read_item(item))
            }
            ClassSetItem::Ascii(_) | ClassSetItem::Unicode(_) | ClassSetItem::Bracketed(_) => false,
        };
        alike.then_some(()).ok_or(DIFFERS)
    }

    fn read_perl(&mut self, class: &ClassPerl) -> Result<(), &'static str> {
        match (&class.kind, class.negated) {
            (ClassPerlKind::Word, true) if self.folds => return Err(DIFFERS),
            (ClassPerlKind::Space, false) => self.spaces.push((class.span, r"[\t-\r ]")),
            (ClassPerlKind::Space, true) => self.spaces.push((class.span, r"[^\t-\r ]")),
            (ClassPerlKind::Digit | ClassPerlKind::Word, _) => {}
        }
        Ok(())
    }
}

/// Whether `literal`, as written, is its character in Joni too.
fn is_alike(literal: &Literal) -> bool {
    match literal.kind {
        LiteralKind::Verbatim | LiteralKind::Meta | LiteralKind::Special(_) => true,
        // Joni's ends of the text.
        LiteralKind::Superfluous => !matches!(literal.c, '`' | '\''),
        // Past ASCII, Joni's is a byte.
        LiteralKind::HexFixed(HexLiteralKind::X) => literal.c.is_ascii(),
        LiteralKind::Octal | LiteralKind::HexFixed(_) | LiteralKind::HexBrace(_) => false,
    }
}

/// `text` with each span of `edits`, in order, as the text beside it.
fn replaced(text: &str, edits: &[(Span, &str)]) -> String {
    let mut out = String::with_capacity(text.len());
    let mut done = 0;
    for (span, edit) in edits {
        out += &text[done..span.start.offset];
        out += edit;
        done = span.end.offset;
    }
    out + &text[done..]
}

#[cfg(test)]
mod tests;
