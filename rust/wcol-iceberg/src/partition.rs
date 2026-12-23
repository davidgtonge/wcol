//! What a table's partitions say of the values its columns hold: a manifest's of the files it
//! names, and a file's of its rows.

use serde_json::Value as Json;

use crate::avro::{Record, Value};
use crate::table::{Column, ColumnType};

/// The least and greatest values some rows may hold of a column, NULLs aside.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Bounds {
    /// Of a column stored as integers.
    Int(i64, i64),
    /// Of a string column, by its bytes. Either may be cut short, the greatest rounded up.
    Text(Vec<u8>, Vec<u8>),
}

/// Bounds of columns, by field id.
pub type Ranges = Vec<(i32, Bounds)>;

/// What `ranges` take.
pub(crate) fn range_bytes(ranges: &Ranges) -> u64 {
    let texts = ranges.iter().map(|(_, bounds)| match bounds {
        Bounds::Int(..) => 0,
        Bounds::Text(least, greatest) => least.capacity() + greatest.capacity(),
    });
    (ranges.capacity() * size_of::<(i32, Bounds)>() + texts.sum::<usize>()) as u64
}

/// A partition spec: how a table's files were partitioned when they were written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Spec {
    id: i64,
    pub(crate) fields: Vec<Field>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Field {
    pub(crate) id: i32,
    /// The column it is computed from.
    source: i32,
    transform: Transform,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Transform {
    Identity,
    Truncate(i64),
    Year,
    Month,
    Day,
    Hour,
    /// One that bounds no column, as a bucket does, or that this crate does not know.
    Other,
}

/// A partition's value, or a bound of several's.
#[derive(Clone, Copy)]
enum Part<'a> {
    Int(i64),
    Text(&'a [u8]),
}

/// The partition specs of table metadata `json`. One it cannot make out bounds nothing.
pub(crate) fn specs(json: &Json) -> Vec<Spec> {
    let field = |(at, field): (usize, &Json)| Field {
        // Version 1 may leave the ids out: they count from 1000.
        id: (field["field-id"].as_i64())
            .and_then(|id| i32::try_from(id).ok())
            .unwrap_or(1000 + at as i32),
        source: (field["source-id"].as_i64())
            .and_then(|id| i32::try_from(id).ok())
            .unwrap_or(-1),
        transform: transform(field["transform"].as_str().unwrap_or("")),
    };
    let fields = |fields: &Json| {
        let fields = fields.as_array().into_iter().flatten().enumerate();
        fields.map(field).collect()
    };
    match json["partition-specs"].as_array() {
        Some(specs) => (specs.iter())
            .filter_map(|spec| {
                Some(Spec {
                    id: spec["spec-id"].as_i64()?,
                    fields: fields(&spec["fields"]),
                })
            })
            .collect(),
        None => vec![Spec {
            id: 0,
            fields: fields(&json["partition-spec"]),
        }],
    }
}

fn transform(name: &str) -> Transform {
    let width = |name: &str| {
        let width = name.strip_prefix("truncate[")?.strip_suffix(']')?;
        width.parse().ok().filter(|&width| width > 0)
    };
    match name {
        "identity" => Transform::Identity,
        "year" => Transform::Year,
        "month" => Transform::Month,
        "day" => Transform::Day,
        "hour" => Transform::Hour,
        _ => width(name).map_or(Transform::Other, Transform::Truncate),
    }
}

/// The spec `id` of `specs`.
pub(crate) fn spec(specs: &[Spec], id: i64) -> Option<&Spec> {
    specs.iter().find(|spec| spec.id == id)
}

/// Field ids of a manifest list's summary of a partition field.
pub(crate) const LOWER: i32 = 510;
pub(crate) const UPPER: i32 = 511;

impl Spec {
    /// The bounds that `summaries`, one for each field, give each of `ranged`'s columns.
    pub(crate) fn summarised(&self, summaries: &[Value<'_>], ranged: &[&Column]) -> Ranges {
        let bounds = (self.fields.iter().zip(summaries)).filter_map(|(field, summary)| {
            let column = field.column(ranged)?;
            let Value::Record(summary) = summary else {
                return None;
            };
            let part = |id| match summary.get(id)? {
                Value::Bytes(bytes) => field.stored(column.column_type, bytes),
                _ => None,
            };
            let bounds = field.bounds(column.column_type, part(LOWER)?, part(UPPER)?)?;
            Some((column.id, bounds))
        });
        bounds.collect()
    }

    /// The columns whose one value in a file `partition`, the file's, holds: NULLs aside.
    pub(crate) fn columns_held(&self, partition: &Record<'_>) -> Vec<i32> {
        (self.fields.iter())
            .filter(|field| field.transform == Transform::Identity)
            .filter(|field| partition.get(field.id).is_some())
            .map(|field| field.source)
            .collect()
    }

    /// The bounds that `partition`, a file's, gives each of `ranged`'s columns.
    pub(crate) fn of_file(&self, partition: &Record<'_>, ranged: &[&Column]) -> Ranges {
        let bounds = self.fields.iter().filter_map(|field| {
            let column = field.column(ranged)?;
            let part = match (partition.get(field.id)?, column.column_type) {
                (Value::Long(value), _) => Part::Int(*value),
                (Value::Bytes(text), ColumnType::String) => Part::Text(text),
                _ => return None,
            };
            Some((column.id, field.bounds(column.column_type, part, part)?))
        });
        bounds.collect()
    }
}

impl Field {
    fn column<'c>(&self, ranged: &[&'c Column]) -> Option<&'c Column> {
        ranged
            .iter()
            .find(|column| column.id == self.source)
            .copied()
    }

    /// The value of this field that a manifest list holds as `bytes`, of a column of `of`.
    fn stored<'a>(&self, of: ColumnType, bytes: &'a [u8]) -> Option<Part<'a>> {
        match (self.transform, of) {
            (Transform::Identity | Transform::Truncate(_), ColumnType::String) => {
                Some(Part::Text(bytes))
            }
            (Transform::Identity | Transform::Truncate(_), _) => of.integer(bytes).map(Part::Int),
            // Counts of years, months, days or hours are ints.
            _ => ColumnType::Int.integer(bytes).map(Part::Int),
        }
    }

    /// What a column of `of` holds where this field is from `lower` to `upper`.
    fn bounds(&self, of: ColumnType, lower: Part<'_>, upper: Part<'_>) -> Option<Bounds> {
        let (lower, upper) = match (lower, upper) {
            (Part::Int(lower), Part::Int(upper)) => (lower, upper),
            (Part::Text(lower), Part::Text(upper)) => {
                let mut upper = upper.to_vec();
                match self.transform {
                    Transform::Identity => {}
                    // After every text it begins: UTF-8 has no such byte.
                    Transform::Truncate(_) => upper.push(0xFF),
                    _ => return None,
                }
                return Some(Bounds::Text(lower.to_vec(), upper));
            }
            _ => return None,
        };
        let since = |count: i64| self.transform.first(of, count);
        let (least, most) = match self.transform {
            Transform::Identity => (lower, upper),
            Transform::Truncate(width) => (lower, upper.checked_add(width - 1)?),
            Transform::Other => return None,
            // Older writers rounded times before 1970 up, not down.
            _ => {
                let lower = if lower <= 0 {
                    lower.checked_sub(1)?
                } else {
                    lower
                };
                (since(lower)?, since(upper.checked_add(1)?)?.checked_sub(1)?)
            }
        };
        (least <= most).then_some(Bounds::Int(least, most))
    }
}

impl Transform {
    /// The first value a column of `of` holds in year, month, day or hour `count` since 1970.
    fn first(self, of: ColumnType, count: i64) -> Option<i64> {
        let of_day = match of {
            ColumnType::Date => 1,
            ColumnType::Timestamp | ColumnType::Timestamptz => 86_400_000_000,
            ColumnType::TimestampNs | ColumnType::TimestamptzNs => 86_400_000_000_000,
            _ => return None,
        };
        let days = match self {
            Self::Year => first_of_month(count.checked_mul(12)?)?,
            Self::Month => first_of_month(count)?,
            Self::Day => count,
            Self::Hour if of_day > 1 => return count.checked_mul(of_day / 24),
            _ => return None,
        };
        days.checked_mul(of_day)
    }
}

/// The days from 1970 to the first of the month `months` after its January, in the proleptic
/// Gregorian calendar.
fn first_of_month(months: i64) -> Option<i64> {
    let year = months.div_euclid(12).checked_add(1970)?;
    let month = months.rem_euclid(12);
    // Counted in years that begin in March, so that a leap day ends its year.
    let (year, month) = if month < 2 {
        (year - 1, month + 10)
    } else {
        (year, month - 2)
    };
    let leaps = year.div_euclid(4) - year.div_euclid(100) + year.div_euclid(400);
    (year.checked_mul(365)?)
        .checked_add(leaps + (153 * month + 2) / 5)?
        .checked_sub(719_468)
}

#[cfg(test)]
mod tests;
