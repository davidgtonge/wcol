//! A text tested by a pattern: LIKE and its relations, and regular expressions.

use super::filter::no_row;
use super::{Columns, PlanError, TYPED};
use crate::plan::sql_parser::fold::is_constant;
use crate::plan::sql_parser::{Expr, Function};
use wcol_data::catalog::ColumnKind;
use wcol_exec::kernels::compute::{parses, Regex};
use wcol_exec::program::compute::ColumnExpr;
use wcol_predicate::{CmpOp, Literal, Predicate};

/// `text [NOT] LIKE pattern`. A pattern that is one text for every row is compiled once, by the
/// filter that tests the column. Any other makes a column of its truth, 1 or 0 and NULL where the
/// text or the pattern is: so NOT LIKE keeps its 0s, and no NULL.
pub(super) fn like(
    text: &Expr<'_>,
    pattern: &Expr<'_>,
    negated: bool,
    cols: &mut Columns<'_, '_>,
) -> Result<Vec<Predicate>, PlanError> {
    let column = text_column(text, cols)?;
    if pattern.is_null_literal() {
        return Ok(no_row(column).into());
    }
    if let Some(pattern) = cols.constant_text(pattern) {
        return Ok(vec![Predicate::Like {
            column,
            pattern,
            negated,
        }]);
    }
    let (text, pattern) = (column, text_column(pattern, cols)?);
    let column = cols.add(ColumnExpr::Like { text, pattern })?;
    let (op, value) = (CmpOp::Eq, Literal::Int(i64::from(!negated)));
    Ok(vec![Predicate::Compare { column, op, value }])
}

/// The text column `expr` is, which a pattern tests: DuckDB tests no number, and no kernel
/// runs one. Nor does it test a column printing its own way, whose stored integer or bytes
/// are not the text it prints.
fn text_column(expr: &Expr<'_>, cols: &mut Columns<'_, '_>) -> Result<u32, PlanError> {
    let column = cols.resolve_as(expr, ColumnKind::Text)?;
    if !cols.print(column).is_stored() {
        return Err(PlanError::Unsupported(TYPED));
    }
    match cols.kind(column) {
        Some(ColumnKind::Text) => Ok(column),
        _ => Err(PlanError::TextForNumber),
    }
}

/// A text column matching a string pattern, by DuckDB's function of it: `regexp_matches` (`~`)
/// finds a regular expression in the text, and `regexp_full_match` (SIMILAR TO) matches all of
/// it, each with DuckDB's options; `contains`, `starts_with` and `ends_with` find a text; `~~*`
/// is ILIKE, `~~~` GLOB and `like_escape` LIKE with an ESCAPE. NULL on NULL, so `negated` keeps
/// no NULL either. A pattern LIKE's kernels run is planned as LIKE, which the scan fuses. Any
/// other is a regular expression, parsed as written, since a full match's wrapping could close
/// what it leaves open, and compiled as wrapped, so that one the executor cannot run fails
/// planning.
pub(super) fn matching(
    call: &Expr<'_>,
    negated: bool,
    cols: &mut Columns<'_, '_>,
) -> Result<Predicate, PlanError> {
    use Function::*;
    let Expr::Call { function, args, .. } = call else {
        return Err(PlanError::Unsupported("predicate"));
    };
    let (text, pattern, options) = match &args[..] {
        [text, Expr::Str(pattern)] => (text, pattern.as_ref(), ""),
        [text, Expr::Str(pattern), Expr::Str(options)] => {
            (text, pattern.as_ref(), options.as_ref())
        }
        [_, pattern, ..] if !is_constant(pattern) => {
            return Err(PlanError::Unsupported(
                "a pattern that differs from row to row, but LIKE's without an ESCAPE",
            ))
        }
        _ => return Err(PlanError::Unsupported("a function that is not a predicate")),
    };
    let full = !matches!(
        function,
        Some(RegexpMatches | Contains | StartsWith | EndsWith)
    );
    let (pattern, flags) = match (function, options) {
        (Some(Contains), "") => (escaped(pattern), "(?s)"),
        (Some(StartsWith), "") => (format!("^{}", escaped(pattern)), "(?s)"),
        (Some(EndsWith), "") => (format!("{}$", escaped(pattern)), "(?s)"),
        (Some(RegexpMatches | RegexpFullMatch), _) => regex_options(pattern, options)?,
        (Some(LikeEscape), _) => (escaped_like_regex(pattern, options)?, "(?s)"),
        (Some(ILike), "") => (like_regex(pattern), "(?is)"),
        // GLOB's `*` is LIKE's `%`; its `?`, `[` and `\` match bytes and sets LIKE has not.
        (Some(Glob), "") if !pattern.contains(['?', '[', '\\', '%', '_']) => {
            return Ok(Predicate::Like {
                column: text_column(text, cols)?,
                pattern: pattern.replace('*', "%"),
                negated,
            });
        }
        (Some(Glob), "") => {
            return Err(PlanError::Unsupported(
                "GLOB with ?, [ or \\, or LIKE's % or _",
            ))
        }
        _ => return Err(PlanError::Unsupported("a function that is not a predicate")),
    };
    let column = text_column(text, cols)?;
    if !parses(&pattern) {
        return Err(PlanError::Invalid(
            "a regular expression that does not parse",
        ));
    }
    if !flags.contains('i') {
        if let Some(pattern) = like_of(&pattern, full) {
            return Ok(Predicate::Like {
                column,
                pattern,
                negated,
            });
        }
    }
    let pattern = match full {
        true => format!("{flags}^(?:{pattern})$"),
        false => format!("{flags}{pattern}"),
    };
    Regex::new(&pattern).map_err(|why| {
        let refused = "a regular expression the scan cannot run as RE2 does";
        PlanError::UnsupportedFor(refused, why.to_string().into())
    })?;
    Ok(Predicate::Regex {
        column,
        pattern,
        negated,
    })
}

/// `pattern` with DuckDB's regex `options`, and the flags they set: `i` ignores case and `c`
/// does not; `s` lets `.` match a line break and `m`, `n` and `p` do not, the last of each
/// winning; `l` reads the pattern as text, each character itself. `g` is REGEXP_REPLACE's alone.
pub(super) fn regex_options(
    pattern: &str,
    options: &str,
) -> Result<(String, &'static str), PlanError> {
    let (mut fold, mut dot_newline, mut literal) = (false, false, false);
    for option in options.chars() {
        match option {
            'i' | 'c' => fold = option == 'i',
            's' | 'm' | 'n' | 'p' => dot_newline = option == 's',
            'l' => literal = true,
            ' ' | '\t' | '\n' => {}
            _ => return Err(PlanError::Invalid("a regex option DuckDB does not know")),
        }
    }
    let flags = match (fold, dot_newline) {
        (false, false) => "",
        (true, false) => "(?i)",
        (false, true) => "(?s)",
        (true, true) => "(?is)",
    };
    let pattern = match literal {
        true => escaped(pattern),
        false => pattern.to_string(),
    };
    Ok((pattern, flags))
}

/// A pattern that takes the whole of a text `pattern` finds a match in, and the replacement that
/// leaves the first match's `group`, 0 the match itself.
pub(in crate::plan::sql_parser) fn whole_text(pattern: &str, group: usize) -> (String, String) {
    let (found, group) = match group {
        0 => (format!("({pattern})"), 1),
        group => (format!("(?:{pattern})"), group),
    };
    let whole = format!("(?s:^.*?){found}(?s:.*$)");
    (whole, format!(r"\{group}"))
}

/// `text` as a regular expression matching itself: each character one gives a meaning escaped.
pub(super) fn escaped(text: &str) -> String {
    let mut out = String::with_capacity(2 * text.len());
    for c in text.chars() {
        if "\\.+*?()|[]{}^$#&-~".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// LIKE's `pattern` as a regular expression of the whole text: `%` any run of characters, `_` one.
fn like_regex(pattern: &str) -> String {
    let part = |part: &str| part.split('_').map(escaped).collect::<Vec<_>>().join(".");
    pattern.split('%').map(part).collect::<Vec<_>>().join(".*")
}

/// [`like_regex`] of a pattern in which the character after each `escape` is itself.
fn escaped_like_regex(pattern: &str, escape: &str) -> Result<String, PlanError> {
    let mut chars = escape.chars();
    let (escape, None) = (chars.next(), chars.next()) else {
        return Err(PlanError::Invalid("an ESCAPE of more than one character"));
    };
    let mut regex = String::new();
    // What is not escaped so far, whose `%` and `_` are LIKE's.
    let mut like = String::new();
    let mut pattern = pattern.chars();
    while let Some(c) = pattern.next() {
        if Some(c) != escape {
            like.push(c);
            continue;
        }
        let itself = pattern.next().ok_or(PlanError::Invalid(
            "a LIKE pattern that ends with its ESCAPE",
        ))?;
        regex += &like_regex(&std::mem::take(&mut like));
        regex += &escaped(itself.encode_utf8(&mut [0; 4]));
    }
    Ok(regex + &like_regex(&like))
}

/// The LIKE pattern a regular expression is when it is plain text but for a leading `^` and a
/// trailing `$`, which LIKE's kernels run without a regex: `^http://` is `http://%`, and of all
/// the text (`full`) `http://`. None for any other, or for text with LIKE's own `%` or `_`.
fn like_of(pattern: &str, full: bool) -> Option<String> {
    let (start, rest) = pattern
        .strip_prefix('^')
        .map_or((full, pattern), |rest| (true, rest));
    let (end, text) = rest
        .strip_suffix('$')
        .map_or((full, rest), |text| (true, text));
    let plain = !text.contains(|c| "\\.+*?()|[]{}^$%_".contains(c));
    let any = |anchored| if anchored { "" } else { "%" };
    plain.then(|| format!("{}{text}{}", any(start), any(end)))
}
