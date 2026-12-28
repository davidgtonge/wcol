//! The functions a call may name, by every name DuckDB has for each. A name is read here once:
//! what plans a call, types it or holds its number asks for the function, and the compiler asks
//! each of those about one that is new.

use super::plan::date_field;
use wcol_exec::program::compute::DateField;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Function {
    Abs,
    /// What a QUANTILE_CONT ends as, of a group's two values around its place and how far
    /// between them it is, which the finaliser computes, and then how the query wrote the
    /// quantile and its value. No query can write its name.
    Between,
    /// `STRLEN`.
    ByteLength,
    Ceil,
    Coalesce,
    Concat,
    ConcatWs,
    Contains,
    CumeDist,
    DateDiff,
    DateSub,
    DateTrunc,
    DenseRank,
    EndsWith,
    Epoch,
    Exp,
    /// `EXTRACT(field FROM time)`: the function its field names ([`Function::extracting`]).
    Extract,
    /// `YEAR(x)`, and so for each field.
    Field(DateField),
    /// `FIRST_VALUE(x IGNORE NULLS)`, which has no name of its own ([`Function::of_present`]).
    FirstPresent,
    FirstValue,
    Floor,
    Glob,
    Greatest,
    Grouping,
    /// The multiple of 2^32 an integer SUM is past what 32 bits hold, over 2^32, and 0 of a
    /// float's, which the finaliser computes. No query can write its name either.
    High,
    ILike,
    Lag,
    /// `LAST_VALUE(x IGNORE NULLS)`.
    LastPresent,
    LastValue,
    Lead,
    Least,
    Left,
    /// In characters.
    Length,
    LikeEscape,
    Ln,
    /// Of base 10, or of two numbers the second's in the first.
    Log,
    Log10,
    Lower,
    Ltrim,
    Md5,
    Mod,
    Ntile,
    NullIf,
    PercentRank,
    Power,
    Rank,
    RegexpFullMatch,
    RegexpExtract,
    RegexpMatches,
    RegexpReplace,
    Replace,
    Right,
    Round,
    RowNumber,
    Rtrim,
    Sign,
    SplitPart,
    Sqrt,
    StartsWith,
    Strftime,
    Strpos,
    Substring,
    ToDateTime,
    Trim,
    TryCast,
    Upper,
}

impl Function {
    /// Whether the finaliser computes it from a group's keys and aggregates.
    pub(super) fn finalised(self) -> bool {
        use Function::*;
        matches!(self, Between | Coalesce | High | NullIf | Round)
    }

    /// Whether it tests a text by a pattern, and so is a condition.
    pub(super) fn matches(self) -> bool {
        use Function::*;
        matches!(
            self,
            Contains
                | EndsWith
                | Glob
                | ILike
                | LikeEscape
                | RegexpFullMatch
                | RegexpMatches
                | StartsWith
        )
    }

    /// The one `name` is of, in any case.
    pub(super) fn named(name: &str) -> Option<Self> {
        let name = name.to_ascii_lowercase();
        Some(match name.as_str() {
            "abs" => Self::Abs,
            "strlen" => Self::ByteLength,
            "ceil" | "ceiling" => Self::Ceil,
            "coalesce" => Self::Coalesce,
            "concat" => Self::Concat,
            "concat_ws" => Self::ConcatWs,
            "contains" => Self::Contains,
            "cume_dist" => Self::CumeDist,
            "date_diff" | "datediff" => Self::DateDiff,
            "date_sub" | "datesub" => Self::DateSub,
            "date_trunc" | "datetrunc" => Self::DateTrunc,
            "dense_rank" => Self::DenseRank,
            "ends_with" | "suffix" => Self::EndsWith,
            "exp" => Self::Exp,
            "extract" | "date_part" | "datepart" => Self::Extract,
            "first_value" => Self::FirstValue,
            "floor" => Self::Floor,
            "~~~" => Self::Glob,
            "greatest" => Self::Greatest,
            "grouping" | "grouping_id" => Self::Grouping,
            "~~*" => Self::ILike,
            "lag" => Self::Lag,
            "last_value" => Self::LastValue,
            "lead" => Self::Lead,
            "least" => Self::Least,
            "left" => Self::Left,
            "length" | "char_length" | "character_length" => Self::Length,
            "like_escape" => Self::LikeEscape,
            "ln" => Self::Ln,
            "log" => Self::Log,
            "log10" => Self::Log10,
            "lower" | "lcase" => Self::Lower,
            "ltrim" => Self::Ltrim,
            "md5" => Self::Md5,
            "mod" => Self::Mod,
            "ntile" => Self::Ntile,
            "nullif" => Self::NullIf,
            "percent_rank" => Self::PercentRank,
            "power" | "pow" => Self::Power,
            "rank" => Self::Rank,
            "regexp_extract" => Self::RegexpExtract,
            "regexp_full_match" => Self::RegexpFullMatch,
            "regexp_matches" => Self::RegexpMatches,
            "regexp_replace" => Self::RegexpReplace,
            "replace" => Self::Replace,
            "right" => Self::Right,
            "round" => Self::Round,
            "row_number" => Self::RowNumber,
            "rtrim" => Self::Rtrim,
            "sign" => Self::Sign,
            "split_part" => Self::SplitPart,
            "sqrt" => Self::Sqrt,
            "starts_with" | "prefix" => Self::StartsWith,
            "strftime" => Self::Strftime,
            "strpos" | "instr" => Self::Strpos,
            "substring" | "substr" => Self::Substring,
            "todatetime" => Self::ToDateTime,
            "trim" => Self::Trim,
            "try_cast" => Self::TryCast,
            "upper" | "ucase" => Self::Upper,
            _ => Self::extracting(&name)?,
        })
    }

    /// This one of a window with `IGNORE NULLS`, if WCOL has it.
    pub(super) fn of_present(self) -> Option<Self> {
        match self {
            Self::FirstValue => Some(Self::FirstPresent),
            Self::LastValue => Some(Self::LastPresent),
            _ => None,
        }
    }

    /// The one that gives what `EXTRACT(field FROM time)` does, `field` in any case.
    pub(super) fn extracting(field: &str) -> Option<Self> {
        match field.to_ascii_lowercase().as_str() {
            "epoch" => Some(Self::Epoch),
            field => date_field(field).map(Self::Field),
        }
    }
}
