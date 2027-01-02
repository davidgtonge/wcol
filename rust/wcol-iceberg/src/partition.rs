//! What a table's partitions say of the values its columns hold: a manifest's of the files it
//! names, and a file's of its rows.

use serde_json::Value as Json;

use crate::avro::{Record, Value};
use crate::field_ids::listed;
use crate::table::{field_id, integer, Column, ColumnType};
use crate::Error::{self, Malformed};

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
pub fn range_bytes(ranges: &Ranges) -> u64 {
    let texts = ranges.iter().map(|(_, bounds)| match bounds {
        Bounds::Int(..) => 0,
        Bounds::Text(least, greatest) => least.capacity() + greatest.capacity(),
    });
    (ranges.capacity() * size_of::<(i32, Bounds)>() + texts.sum::<usize>()) as u64
}

/// What a file's partition says of the one value that the file's rows have of a column.
#[derive(Clone, Debug, PartialEq)]
pub enum Constant {
    Null,
    /// Of a column stored as integers, or of booleans: 0 or 1.
    Int(i64),
    Float(f64),
    /// Of a column of texts or bytes.
    Bytes(Vec<u8>),
    /// That there is one, but not in a way that tells which.
    Untold,
}

/// Constants of columns, by field id.
pub type Constants = Vec<(i32, Constant)>;

/// What `constants` take.
pub fn constant_bytes(constants: &Constants) -> u64 {
    let texts = constants.iter().map(|(_, constant)| match constant {
        Constant::Bytes(bytes) => bytes.capacity(),
        Constant::Null | Constant::Int(_) | Constant::Float(_) | Constant::Untold => 0,
    });
    (constants.capacity() * size_of::<(i32, Constant)>() + texts.sum::<usize>()) as u64
}

/// A partition spec: how a table's files were partitioned when they were written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Spec {
    pub(crate) id: i64,
    pub(crate) fields: Vec<Field>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Field {
    pub(crate) id: i32,
    /// None if it bounds no column, as a bucket does not, or if this crate does not know how.
    of: Option<Derived>,
}

/// How a partition field is computed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Derived {
    /// The column it is computed from.
    column: i32,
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
}

/// A partition's value, or a bound of several's.
#[derive(Clone, Copy)]
enum Part<'a> {
    Int(i64),
    Text(&'a [u8]),
}

/// The partition specs of table metadata `json`.
pub(crate) fn specs(json: &Json) -> Result<Vec<Spec>, Error> {
    let spec = |spec: &Json| {
        let id = integer(&spec["spec-id"])?.ok_or(Malformed("a partition spec without an id"))?;
        let fields = fields(&spec["fields"])?;
        Ok(Spec { id, fields })
    };
    if let Some(specs) = json["partition-specs"].as_array() {
        return specs.iter().map(spec).collect();
    }
    // Version 1 may hold its one spec alone.
    match &json["partition-spec"] {
        Json::Null => Ok(Vec::new()),
        alone => Ok(vec![Spec {
            id: 0,
            fields: fields(alone)?,
        }]),
    }
}

fn fields(json: &Json) -> Result<Vec<Field>, Error> {
    let fields = (json.as_array()).ok_or(Malformed("a partition spec without fields"))?;
    let field = |(at, field): (usize, &Json)| {
        let name = field["transform"].as_str();
        let of = match transform(name.ok_or(Malformed("a partition field without a transform"))?) {
            None => None,
            Some(transform) => Some(Derived {
                column: field_id(&field["source-id"])?
                    .ok_or(Malformed("a partition field of no column"))?,
                transform,
            }),
        };
        // Version 1 may leave the ids out: they count from 1000.
        let id = field_id(&field["field-id"])?.unwrap_or(1000 + at as i32);
        Ok(Field { id, of })
    };
    fields.iter().enumerate().map(field).collect()
}

/// None of one that bounds no column, or that this crate does not know.
fn transform(name: &str) -> Option<Transform> {
    Some(match name {
        "identity" => Transform::Identity,
        "year" => Transform::Year,
        "month" => Transform::Month,
        "day" => Transform::Day,
        "hour" => Transform::Hour,
        _ => {
            let width = name.strip_prefix("truncate[")?.strip_suffix(']')?;
            Transform::Truncate(width.parse().ok().filter(|&width| width > 0)?)
        }
    })
}

impl Spec {
    /// The bounds that `summaries`, one for each field, give each of `ranged`'s columns.
    pub(crate) fn summarised(&self, summaries: &[Value<'_>], ranged: &[&Column]) -> Ranges {
        let bounds = (self.fields.iter().zip(summaries)).filter_map(|(field, summary)| {
            let derived = field.of?;
            let column = derived.column(ranged)?;
            let Value::Record(summary) = summary else {
                return None;
            };
            let part = |id| match summary.get(id)? {
                Value::Bytes(bytes) => derived.stored(column.column_type, bytes),
                _ => None,
            };
            let bounds = derived.bounds(
                column.column_type,
                part(listed::LOWER_BOUND)?,
                part(listed::UPPER_BOUND)?,
            )?;
            Some((column.id, bounds))
        });
        bounds.collect()
    }

    /// The columns whose one value in a file `partition`, the file's, holds: NULLs aside, which a
    /// field that `partition` lacks may not be.
    pub(crate) fn constants(&self, partition: &Record<'_>) -> Constants {
        let held = (self.fields.iter()).filter(|field| !partition.is_null(field.id));
        let identity = held.filter_map(|field| {
            let of = (field.of).filter(|of| of.transform == Transform::Identity)?;
            let constant = match partition.get(field.id) {
                Some(Value::Long(value)) => Constant::Int(*value),
                Some(Value::Boolean(value)) => Constant::Int(i64::from(*value)),
                Some(Value::Bytes(bytes)) => Constant::Bytes(bytes.to_vec()),
                _ => Constant::Untold,
            };
            Some((of.column, constant))
        });
        identity.collect()
    }

    /// The bounds that `partition`, a file's, gives each of `ranged`'s columns.
    pub(crate) fn of_file(&self, partition: &Record<'_>, ranged: &[&Column]) -> Ranges {
        let bounds = self.fields.iter().filter_map(|field| {
            let derived = field.of?;
            let column = derived.column(ranged)?;
            let part = match (partition.get(field.id)?, column.column_type) {
                (Value::Long(value), _) => Part::Int(*value),
                (Value::Bytes(text), ColumnType::String) => Part::Text(text),
                _ => return None,
            };
            Some((column.id, derived.bounds(column.column_type, part, part)?))
        });
        bounds.collect()
    }
}

impl Derived {
    fn column<'c>(&self, ranged: &[&'c Column]) -> Option<&'c Column> {
        ranged
            .iter()
            .find(|column| column.id == self.column)
            .copied()
    }

    /// The value of the field that a manifest list holds as `bytes`, of a column of `of`.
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

    /// What a column of `of` holds where the field is from `lower` to `upper`.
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
