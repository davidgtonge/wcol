//! Numbers and times a query writes, kept exact.

use super::fold;
use crate::plan::sql_parser::{BinOp, Expr, Number};
use wcol_data::catalog::TimeUnit;
use wcol_data::date::days_from_text;

/// A literal kept exact: `digits` × 10^-`frac`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::plan::sql_parser) struct Exact {
    pub(super) digits: i128,
    pub(super) frac: i32,
}

impl Exact {
    pub(super) fn integer(value: i64) -> Self {
        Self {
            digits: value.into(),
            frac: 0,
        }
    }

    /// `micros` microseconds, in seconds.
    pub(in crate::plan::sql_parser) fn of_micros(micros: i64) -> Self {
        Self {
            digits: micros.into(),
            frac: 6,
        }
    }

    /// These seconds in microseconds, where they are whole ones that fit 64 bits.
    pub(in crate::plan::sql_parser) fn micros(self) -> Option<i64> {
        self.at(6).value()
    }

    /// In units of 10^-`scale`, half away from zero; `None` past `i128`.
    pub(super) fn rounded(self, scale: u8) -> Option<i128> {
        let power = |n: i32| u32::try_from(n).ok().and_then(|n| 10i128.checked_pow(n));
        let fewer = self.frac - i32::from(scale);
        if fewer <= 0 {
            return self.digits.checked_mul(power(-fewer)?);
        }
        // Past 10^38, more than twice its digits: nearer zero than half a unit.
        let Some(power) = power(fewer) else {
            return Some(0);
        };
        let half = power / 2 * self.digits.signum();
        Some(self.digits.checked_add(half)? / power)
    }

    /// In units of 10^-`scale`. Past `i128` it saturates, far past any column's values.
    pub(super) fn at(self, scale: u8) -> Scaled {
        let power = |n: i64| u32::try_from(n).ok().and_then(|n| 10i128.checked_pow(n));
        let shift = i64::from(scale) - i64::from(self.frac);
        if self.digits == 0 {
            return Scaled {
                floor: 0,
                exact: true,
            };
        }
        if shift >= 0 {
            let floor = power(shift).and_then(|power| self.digits.checked_mul(power));
            let saturated = if self.digits < 0 {
                i128::MIN
            } else {
                i128::MAX
            };
            return Scaled {
                floor: floor.unwrap_or(saturated),
                exact: true,
            };
        }
        match power(-shift) {
            Some(power) => Scaled {
                floor: self.digits.div_euclid(power),
                exact: self.digits % power == 0,
            },
            // Past 10^38, more than its digits: below one unit.
            None => Scaled {
                floor: if self.digits < 0 { -1 } else { 0 },
                exact: false,
            },
        }
    }

    /// These seconds as DuckDB reads them beside a column of `unit`: of all but nanoseconds it
    /// drops the digits past a microsecond, which before 1970 too is the time just below.
    pub(in crate::plan::sql_parser) fn read_in(self, unit: TimeUnit) -> Self {
        if unit == TimeUnit::Nanos || self.frac <= 6 {
            return self;
        }
        Self {
            digits: self.digits.div_euclid(10i128.pow(self.frac as u32 - 6)),
            frac: 6,
        }
    }

    /// Seconds in days, each its midnight.
    pub(super) fn days(self) -> Scaled {
        let day = 86_400 * 10i128.pow(self.frac as u32);
        Scaled {
            floor: self.digits.div_euclid(day),
            exact: self.digits % day == 0,
        }
    }

    /// How it stands to `other`; `None` where `i128` does not hold both in one unit.
    pub(in crate::plan::sql_parser) fn order(self, other: Self) -> Option<std::cmp::Ordering> {
        let frac = self.frac.max(other.frac);
        Some(self.digits_at(frac)?.cmp(&other.digits_at(frac)?))
    }

    /// Its digits × 10^-`frac`, no smaller than its own.
    fn digits_at(self, frac: i32) -> Option<i128> {
        let power = 10i128.checked_pow(u32::try_from(frac - self.frac).ok()?)?;
        self.digits.checked_mul(power)
    }
}

/// A literal in a column's units: the integer it is, or the one just below it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Scaled {
    pub(super) floor: i128,
    pub(super) exact: bool,
}

impl Scaled {
    /// The column value equal to it, if one can be.
    pub(in crate::plan::sql_parser) fn value(self) -> Option<i64> {
        self.exact.then(|| i64::try_from(self.floor).ok()).flatten()
    }
}

/// A number literal, or a sum, difference or product of them, exact.
pub(in crate::plan::sql_parser) fn exact_number(value: &Expr<'_>) -> Option<Exact> {
    match value {
        Expr::Int(value) => Some(Exact::integer(*value)),
        Expr::Number(number) => exact(*number),
        Expr::Binary { op, left, right } => {
            let (left, right) = (exact_number(left)?, exact_number(right)?);
            let frac = left.frac.max(right.frac);
            let (a, b) = (left.digits_at(frac)?, right.digits_at(frac)?);
            Some(match op {
                BinOp::Add => Exact {
                    digits: a.checked_add(b)?,
                    frac,
                },
                BinOp::Sub | BinOp::Neg => Exact {
                    digits: a.checked_sub(b)?,
                    frac,
                },
                BinOp::Mul => Exact {
                    digits: left.digits.checked_mul(right.digits)?,
                    frac: left.frac.checked_add(right.frac)?,
                },
                BinOp::Div | BinOp::Rem | BinOp::Concat | BinOp::Pair => return None,
            })
        }
        _ => None,
    }
}

/// `value` if DuckDB has it as a DECIMAL: a number written with a point, a subquery's DECIMAL, or a
/// sum, difference or product of numbers, one of them such a one and none a DOUBLE.
pub(super) fn decimal(value: &Expr<'_>) -> Option<Exact> {
    fn holds_one(value: &Expr<'_>) -> bool {
        match value {
            Expr::Number(number) => !number.is_double(),
            Expr::Binary { left, right, .. } => holds_one(left) || holds_one(right),
            _ => false,
        }
    }
    (holds_one(value) && !fold::is_double(value))
        .then(|| exact_number(value))
        .flatten()
}

/// `number` by its digits, a double's as few as tell it from the next.
fn exact(number: Number<'_>) -> Option<Exact> {
    match number {
        Number::Written(text) => number_text(text),
        Number::Scaled { units, scale } => Some(Exact {
            digits: units,
            frac: scale.into(),
        }),
        Number::Double(value, _) => {
            let Exact { digits, frac } = number_text(&format!("{:e}", value.abs()))?;
            let digits = if value < 0.0 { -digits } else { digits };
            Some(Exact { digits, frac })
        }
    }
}

/// A number token's value, its exponent applied: `None` past 36 significant digits.
pub(super) fn number_text(text: &str) -> Option<Exact> {
    let text = text.replace('_', "");
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i32>().ok()?),
        None => (text.as_str(), 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    let significant = digits.trim_start_matches('0');
    if !digits.bytes().all(|b| b.is_ascii_digit()) || significant.len() > 36 {
        return None;
    }
    Some(Exact {
        digits: significant.parse().unwrap_or(0),
        frac: i32::try_from(fraction.len()).ok()?.checked_sub(exponent)?,
    })
}

/// Seconds since midnight of `HH:MM:SS` and any fraction of a second, to nanoseconds;
/// `24:00:00` ends the day.
pub(super) fn time_of_day(text: &str) -> Option<Exact> {
    let (clock, fraction) = match text.split_once('.') {
        Some((clock, fraction)) if (1..=9).contains(&fraction.len()) => (clock, fraction),
        Some(_) => return None,
        None => (text, ""),
    };
    let bytes = clock.as_bytes();
    let digits = |part: &str| {
        part.bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| part.parse::<i128>().ok())?
    };
    if bytes.len() != 8 || bytes[2] != b':' || bytes[5] != b':' {
        return None;
    }
    let (hours, minutes, seconds) = (
        digits(&clock[..2])?,
        digits(&clock[3..5])?,
        digits(&clock[6..])?,
    );
    let fraction_digits = if fraction.is_empty() {
        0
    } else {
        digits(fraction)?
    };
    let end_of_day = hours == 24 && minutes == 0 && seconds == 0 && fraction_digits == 0;
    if !(hours < 24 && minutes < 60 && seconds < 60 || end_of_day) {
        return None;
    }
    let frac = fraction.len() as u32;
    Some(Exact {
        digits: (hours * 3600 + minutes * 60 + seconds) * 10i128.pow(frac) + fraction_digits,
        frac: frac as i32,
    })
}

/// Seconds since 1970-01-01 00:00 of `YYYY-MM-DD`, then ` HH:MM:SS` (or with `T`) and any
/// fraction of a second. An instant's (`utc`) may end in its offset from UTC, `Z` or
/// `±HH[:MM]`; without one it is UTC.
pub(in crate::plan::sql_parser) fn timestamp(text: &str, utc: bool) -> Option<Exact> {
    let days = days_from_text(text.as_bytes().get(..10)?)?;
    let seconds = i128::from(days) * 86_400;
    let Some(rest) = text.get(10..).filter(|rest| !rest.is_empty()) else {
        return Some(Exact {
            digits: seconds,
            frac: 0,
        });
    };
    let rest = rest.strip_prefix([' ', 'T'])?;
    let (clock, offset) = rest.split_at(rest.find(['Z', '+', '-']).unwrap_or(rest.len()));
    let offset = match offset {
        "" => 0,
        _ if !utc => return None,
        "Z" => 0,
        offset => {
            let (sign, offset) = offset.split_at(1);
            let (hours, minutes) = offset.split_once(':').unwrap_or((offset, "00"));
            let part = |part: &str| (part.len() == 2).then(|| part.parse::<i128>().ok())?;
            let seconds = part(hours)? * 3600 + part(minutes)? * 60;
            if sign == "-" {
                -seconds
            } else {
                seconds
            }
        }
    };
    let time = time_of_day(clock)?;
    let unit = 10i128.pow(time.frac as u32);
    Some(Exact {
        digits: (seconds - offset) * unit + time.digits,
        frac: time.frac,
    })
}
