//! An answer as Athena gives one: every value as text, under columns of Athena's types, a page of
//! rows at a time or all of them as the CSV file that Athena leaves in S3.

use std::borrow::Cow;
use std::collections::HashMap;

use serde_json::value::RawValue;
use serde_json::{json, Value};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::ResultType;

/// The most rows of a page, the names of the columns being the first page's first.
const PAGE_ROWS: usize = 1000;

type Row = Box<[Option<Box<str>>]>;

pub struct ResultSet {
    names: Vec<String>,
    types: Vec<ResultType>,
    rows: Vec<Row>,
}

impl ResultSet {
    /// Of `answer`, JSON as WCOL writes it, whose columns are of `types`. Refuses one that was cut
    /// short, and values that Athena would give otherwise.
    pub fn new(answer: &str, types: Vec<ResultType>) -> WcolResult<Self> {
        let wrong = |why: serde_json::Error| WcolError::new(ErrorClass::Bug, why.to_string());
        let parts: HashMap<&str, &RawValue> = serde_json::from_str(answer).map_err(wrong)?;
        let part = |name| {
            let why = || WcolError::new(ErrorClass::Bug, format!("an answer without {name}"));
            parts.get(name).map(|part| part.get()).ok_or_else(why)
        };
        if parts.contains_key("truncated") {
            return Err(refused("the answer has more rows than are given here"));
        }
        let names = serde_json::from_str(part("columns")?).map_err(wrong)?;
        let rows: Vec<Vec<&RawValue>> = serde_json::from_str(part("rows")?).map_err(wrong)?;
        let row = |cells: Vec<&RawValue>| {
            (cells.into_iter().zip(&types))
                .map(|(cell, ty)| text(cell.get(), *ty))
                .collect::<WcolResult<Row>>()
        };
        let rows = rows.into_iter().map(row).collect::<WcolResult<_>>()?;
        for ty in &types {
            column_type(*ty)?;
        }
        Ok(Self { names, types, rows })
    }

    /// The most memory that `answer` takes, near enough, while it is read ([`Self::new`]) and written
    /// ([`Self::csv`]), itself aside. Each cell but the first has a comma before it.
    pub fn bytes_of(answer: &str) -> u64 {
        let cells = answer.bytes().filter(|byte| *byte == b',').count();
        let held = size_of::<&RawValue>() + size_of::<Option<Box<str>>>();
        (2 * answer.len() + cells * held) as u64
    }

    /// The memory it takes, near enough to bound what is kept by.
    pub fn bytes(&self) -> usize {
        let row = |row: &Row| {
            let text: usize = row.iter().flatten().map(|cell| cell.len()).sum();
            size_of::<Row>() + size_of_val(&**row) + text
        };
        self.rows.iter().map(row).sum()
    }

    /// `GetQueryResults`' answer: at most `most` rows from the one that `next` names.
    pub fn page(&self, next: Option<&str>, most: Option<u64>) -> WcolResult<Value> {
        let wrong = |why| WcolError::new(ErrorClass::BadInput, why);
        let from: usize = match next {
            None => 0,
            Some(next) => next
                .parse()
                .map_err(|_| wrong("NextToken is not one given"))?,
        };
        let most = match most {
            None => PAGE_ROWS,
            Some(most) if (1..=PAGE_ROWS as u64).contains(&most) => most as usize,
            Some(_) => return Err(wrong("MaxResults is from 1 to 1000")),
        };
        let names = || json!({ "Data": self.names.iter().map(|name| json!({ "VarCharValue": name })).collect::<Vec<_>>() });
        let cell = |cell: &Option<Box<str>>| match cell {
            Some(text) => json!({ "VarCharValue": text }),
            None => json!({}),
        };
        let row = |row: &Row| json!({ "Data": row.iter().map(cell).collect::<Vec<_>>() });
        let page: Vec<Value> = (std::iter::repeat_with(names).take(usize::from(from == 0)))
            .chain(self.rows.iter().skip(from.saturating_sub(1)).map(row))
            .take(most)
            .collect();
        let columns = (self.names.iter().zip(&self.types))
            .map(|(name, ty)| column_info(name, *ty))
            .collect::<WcolResult<Vec<_>>>()?;
        let mut answer = json!({
            "UpdateCount": 0,
            "ResultSet": { "Rows": page, "ResultSetMetadata": { "ColumnInfo": columns } },
        });
        if from.saturating_add(most) < self.rows.len() + 1 {
            answer["NextToken"] = json!((from + most).to_string());
        }
        Ok(answer)
    }

    /// The file that Athena leaves: every value quoted, and a NULL nothing at all.
    pub fn csv(&self) -> String {
        let mut out = String::new();
        line(&mut out, self.names.iter().map(|name| Some(name.as_str())));
        for row in &self.rows {
            line(&mut out, row.iter().map(Option::as_deref));
        }
        out
    }
}

fn line<'a>(out: &mut String, cells: impl Iterator<Item = Option<&'a str>>) {
    for (at, cell) in cells.enumerate() {
        if at > 0 {
            out.push(',');
        }
        if let Some(cell) = cell {
            out.push('"');
            out.push_str(&cell.replace('"', "\"\""));
            out.push('"');
        }
    }
    out.push('\n');
}

fn refused(why: impl Into<Cow<'static, str>>) -> WcolError {
    WcolError::new(ErrorClass::Refused, why)
}

/// Athena's name of `ty`, its precision and its scale.
fn column_type(ty: ResultType) -> WcolResult<(&'static str, u32, u8)> {
    Ok(match ty {
        ResultType::Boolean => ("boolean", 0, 0),
        ResultType::Int32 => ("integer", 10, 0),
        ResultType::Int53 | ResultType::Int64 | ResultType::IntegerSum => ("bigint", 19, 0),
        ResultType::Float32 => ("float", 17, 0),
        ResultType::Float64 => ("double", 17, 0),
        ResultType::Decimal { precision, scale } => ("decimal", precision.into(), scale),
        ResultType::Text => ("varchar", i32::MAX as u32, 0),
        ResultType::Date => ("date", 0, 0),
        ResultType::Time { utc: false, .. } => ("time", 3, 0),
        ResultType::Timestamp { utc: false, .. } => ("timestamp", 3, 0),
        ResultType::Timestamp { utc: true, .. } => ("timestamp with time zone", 3, 0),
        ResultType::Bytes | ResultType::Uuid | ResultType::Time { utc: true, .. } => {
            return Err(refused(format!("a result column of type {ty:?}")))
        }
    })
}

fn column_info(name: &str, ty: ResultType) -> WcolResult<Value> {
    let (athena, precision, scale) = column_type(ty)?;
    Ok(json!({
        "CatalogName": "hive",
        "SchemaName": "",
        "TableName": "",
        "Name": name,
        "Label": name,
        "Type": athena,
        "Precision": precision,
        "Scale": scale,
        "Nullable": "UNKNOWN",
        "CaseSensitive": ty == ResultType::Text,
    }))
}

/// `cell`, a JSON value of a column of type `ty`, as Athena writes it.
fn text(cell: &str, ty: ResultType) -> WcolResult<Option<Box<str>>> {
    if cell == "null" {
        return Ok(None);
    }
    let value: String = match cell.starts_with('"') {
        true => serde_json::from_str(cell)
            .map_err(|why| WcolError::new(ErrorClass::Bug, why.to_string()))?,
        false => cell.into(),
    };
    let float = |value: &str| {
        let why = |_| WcolError::new(ErrorClass::Bug, format!("{value} is not a number"));
        value.parse::<f64>().map_err(why)
    };
    let text = match ty {
        // Trino has no wider one, and fails.
        ResultType::IntegerSum if value.parse::<i64>().is_err() => {
            return Err(refused("a SUM past 64 bits"));
        }
        // WCOL writes the numbers it holds them as.
        ResultType::Boolean => (value != "0").to_string(),
        ResultType::Float64 => {
            let value = float(&value)?;
            java(value, format!("{value}"), format!("{value:e}"))
        }
        ResultType::Float32 => {
            let value = float(&value)? as f32;
            java(value.into(), format!("{value}"), format!("{value:e}"))
        }
        ResultType::Time { unit, .. } | ResultType::Timestamp { unit, utc: false } => {
            seconds(&value, unit.digits().into())
        }
        ResultType::Timestamp { unit, utc: true } => {
            let local = value.strip_suffix("+00").unwrap_or(&value);
            seconds(local, unit.digits().into()) + " UTC"
        }
        _ => value,
    };
    Ok(Some(text.into()))
}

/// `value` as Java writes it, of its shortest digits, `plain` and with an exponent.
fn java(value: f64, plain: String, exponent: String) -> String {
    if value.is_nan() {
        return "NaN".into();
    }
    if value.is_infinite() {
        return if value > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    if value == 0.0 || (1e-3..1e7).contains(&value.abs()) {
        return match plain.contains('.') {
            true => plain,
            false => plain + ".0",
        };
    }
    let (digits, power) = exponent.split_once('e').unwrap_or((&exponent, "0"));
    let point = if digits.contains('.') { "" } else { ".0" };
    format!("{digits}{point}E{power}")
}

/// `time` with `digits` of a second, where WCOL leaves out the zeros at the end.
fn seconds(time: &str, digits: usize) -> String {
    let (whole, part) = time.split_once('.').unwrap_or((time, ""));
    match digits {
        0 => whole.into(),
        _ => format!("{whole}.{part:0<digits$}"),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};
    use wcol_data::catalog::TimeUnit;
    use wcol_plan::plan::ResultType;

    use super::{text, ResultSet};

    #[test]
    fn writes_values_as_athena_does() {
        let timestamp = |unit, utc| ResultType::Timestamp { unit, utc };
        let decimal = ResultType::Decimal {
            precision: 9,
            scale: 2,
        };
        for (cell, ty, want) in [
            ("null", ResultType::Text, None),
            (r#""a\"b""#, ResultType::Text, Some("a\"b")),
            ("12", ResultType::Int64, Some("12")),
            (
                r#""9007199254740993""#,
                ResultType::Int64,
                Some("9007199254740993"),
            ),
            ("1.10", decimal, Some("1.10")),
            ("1", ResultType::Boolean, Some("true")),
            ("0", ResultType::Boolean, Some("false")),
            ("3", ResultType::Float64, Some("3.0")),
            ("0", ResultType::Float64, Some("0.0")),
            ("12345678.5", ResultType::Float64, Some("1.23456785E7")),
            ("10000000", ResultType::Float64, Some("1.0E7")),
            ("0.0005", ResultType::Float64, Some("5.0E-4")),
            ("0.1", ResultType::Float32, Some("0.1")),
            (r#""NaN""#, ResultType::Float64, Some("NaN")),
            (r#""2026-03-10""#, ResultType::Date, Some("2026-03-10")),
            (
                r#""2026-03-01 10:00:00""#,
                timestamp(TimeUnit::Micros, false),
                Some("2026-03-01 10:00:00.000000"),
            ),
            (
                r#""2026-03-01 10:00:00.12+00""#,
                timestamp(TimeUnit::Millis, true),
                Some("2026-03-01 10:00:00.120 UTC"),
            ),
        ] {
            assert_eq!(text(cell, ty).unwrap().as_deref(), want, "{cell} {ty:?}");
        }
        assert!(text(r#""9223372036854775808""#, ResultType::IntegerSum).is_err());
    }

    fn numbers(count: usize) -> ResultSet {
        let rows: Vec<Value> = (0..count).map(|n| json!([n])).collect();
        let answer = json!({ "columns": ["n"], "rows": rows }).to_string();
        ResultSet::new(&answer, vec![ResultType::Int32]).unwrap()
    }

    /// The names are a row of the first page, as many of whose rows are asked for as of another's.
    #[test]
    fn pages_hold_every_row_once() {
        for (count, most) in [(0, 1000), (3, 1), (999, 1000), (1000, 1000), (2500, 1000)] {
            let set = numbers(count);
            let (mut read, mut next) = (Vec::new(), None::<String>);
            loop {
                let page = set.page(next.as_deref(), Some(most)).unwrap();
                let rows = page["ResultSet"]["Rows"].as_array().unwrap().clone();
                assert!(rows.len() as u64 <= most);
                read.extend(
                    rows.iter()
                        .map(|row| row["Data"][0]["VarCharValue"].clone()),
                );
                next = page["NextToken"].as_str().map(str::to_owned);
                if next.is_none() {
                    break;
                }
            }
            let numbers = (0..count).map(|n| json!(n.to_string()));
            let want: Vec<Value> = std::iter::once(json!("n")).chain(numbers).collect();
            assert_eq!(read, want, "{count} by {most}");
        }
        assert!(numbers(1).page(Some("x"), None).is_err());
        assert!(numbers(1).page(None, Some(1001)).is_err());
    }

    #[test]
    fn a_file_quotes_all_but_nulls() {
        let answer = json!({ "columns": ["a", "b"], "rows": [["x\"y,", null], ["", 2]] });
        let types = vec![ResultType::Text, ResultType::Int32];
        let set = ResultSet::new(&answer.to_string(), types).unwrap();
        assert_eq!(set.csv(), "\"a\",\"b\"\n\"x\"\"y,\",\n\"\",\"2\"\n");
    }

    #[test]
    fn part_of_an_answer_is_none() {
        let answer = r#"{"columns":["n"],"rows":[[1]],"truncated":true}"#;
        assert!(ResultSet::new(answer, vec![ResultType::Int32]).is_err());
        let empty = r#"{"columns":["n"],"rows":[]}"#;
        assert!(ResultSet::new(empty, vec![ResultType::Uuid]).is_err());
    }
}
