//! The calls a rewrite makes, one constructor a function, so that none is misspelt or short of an
//! argument. Each has the name a column of it takes ([`super::output_name`]).

use super::{Expr, Function, Ident, Stem};
use std::borrow::Cow;

fn made<'a>(name: &'static str, function: Function, args: impl Into<Vec<Expr<'a>>>) -> Expr<'a> {
    Expr::Call {
        name: Ident(name),
        function: Some(function),
        args: args.into(),
    }
}

fn text<'a>(text: impl Into<Cow<'a, str>>) -> Expr<'a> {
    Expr::Str(text.into())
}

impl<'a> Expr<'a> {
    /// The quantile and the value it is of are `written` so in the query, for its refusal.
    pub(super) fn between(written: [String; 2], first: Self, second: Self, past: Self) -> Self {
        let [quantile, value] = written.map(text);
        made(
            Stem::Between.text(),
            Function::Between,
            [first, second, past, quantile, value],
        )
    }

    pub(super) fn coalesce(values: impl Into<Vec<Self>>) -> Self {
        made("coalesce", Function::Coalesce, values)
    }

    pub(super) fn contains(value: Self, found: Self) -> Self {
        made("contains", Function::Contains, [value, found])
    }

    pub(super) fn dense_rank() -> Self {
        made("dense_rank", Function::DenseRank, [])
    }

    pub(super) fn extract(field: impl Into<Cow<'a, str>>, time: Self) -> Self {
        made("extract", Function::Extract, [text(field), time])
    }

    pub(super) fn floor(value: Self) -> Self {
        made("floor", Function::Floor, [value])
    }

    pub(super) fn high(sum: Self) -> Self {
        made(Stem::High.text(), Function::High, [sum])
    }

    pub(super) fn length(text: Self) -> Self {
        made("length", Function::Length, [text])
    }

    pub(super) fn log10(value: Self) -> Self {
        made("log10", Function::Log10, [value])
    }

    pub(super) fn rank() -> Self {
        made("rank", Function::Rank, [])
    }

    /// `args`: the text, the pattern, what replaces its matches, and any flags.
    pub(super) fn regexp_replace(args: impl Into<Vec<Self>>) -> Self {
        made("regexp_replace", Function::RegexpReplace, args)
    }

    /// `args`: the text and what is looked for in it, as the query wrote them.
    pub(super) fn strpos(args: impl Into<Vec<Self>>) -> Self {
        made("strpos", Function::Strpos, args)
    }

    /// `args`: the text, where the part starts, from 1, and any length.
    pub(super) fn substring(args: impl Into<Vec<Self>>) -> Self {
        made("substring", Function::Substring, args)
    }

    pub(super) fn date_sub(unit: impl Into<Cow<'a, str>>, from: Self, to: Self) -> Self {
        made("date_sub", Function::DateSub, [text(unit), from, to])
    }

    pub(super) fn date_trunc(unit: impl Into<Cow<'a, str>>, time: Self) -> Self {
        made("date_trunc", Function::DateTrunc, [text(unit), time])
    }
}

#[cfg(feature = "trino")]
impl<'a> Expr<'a> {
    pub(super) fn epoch(time: Self) -> Self {
        made("epoch", Function::Epoch, [time])
    }

    pub(super) fn greatest(values: impl Into<Vec<Self>>) -> Self {
        made("greatest", Function::Greatest, values)
    }

    pub(super) fn least(values: impl Into<Vec<Self>>) -> Self {
        made("least", Function::Least, values)
    }

    pub(super) fn regexp_matches(value: Self, pattern: impl Into<Cow<'a, str>>) -> Self {
        made(
            "regexp_matches",
            Function::RegexpMatches,
            [value, text(pattern)],
        )
    }

    pub(super) fn round(value: Self) -> Self {
        made("round", Function::Round, [value])
    }
}
