//! The values of a query's parameters, as `index.js` sends them (`given`).

use std::collections::BTreeMap;
use std::fmt::Display;
use std::str::FromStr;

use serde::de::Error;
use serde::{Deserialize, Deserializer};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::program::native::NativeHost;
use wcol_plan::plan::job::{ParamValue, Params};

/// A parameter's value, and what SQL has it as.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Param {
    Null,
    Boolean(bool),
    Integer(#[serde(deserialize_with = "digits")] i64),
    Double(#[serde(deserialize_with = "digits")] f64),
    Text(String),
    /// A TIMESTAMP: milliseconds from 1970-01-01, UTC.
    Time(i64),
}

/// A number from its text: JavaScript has no JSON of a `bigint`, and `serde_json` may read a double
/// as the one beside it.
fn digits<'de, D: Deserializer<'de>, T: FromStr<Err: Display>>(from: D) -> Result<T, D::Error> {
    String::deserialize(from)?.parse().map_err(D::Error::custom)
}

impl Param {
    /// `None` of what SQL has no value for.
    fn value(self) -> Option<ParamValue> {
        Some(match self {
            Self::Null => ParamValue::null(),
            Self::Boolean(truth) => ParamValue::Truth(truth),
            Self::Integer(value) => ParamValue::Int(value),
            Self::Double(value) => return ParamValue::double(value),
            Self::Text(text) => ParamValue::Text(text),
            Self::Time(millis) => ParamValue::Timestamp {
                micros: millis.checked_mul(1000)?,
                utc: false,
            },
        })
    }
}

/// `given`, by the parameters' names, as a query takes them.
pub fn values(given: BTreeMap<String, Param>) -> WcolResult<Params> {
    let values = (given.into_iter())
        .map(|(name, param)| match param.value() {
            Some(value) => Ok((name, value)),
            None => Err(WcolError::new(
                ErrorClass::BadInput,
                format!("${name} stands for no value of SQL's"),
            )),
        })
        .collect::<WcolResult<_>>()?;
    Ok(Params::new(values, NativeHost))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_parameter_is_every_bit_of_its_value() {
        let value = |json: &str| {
            let param = serde_json::from_str::<Param>(json).map_err(|err| err.to_string())?;
            param.value().ok_or_else(|| "none".to_string())
        };
        let time = |micros| ParamValue::Timestamp { micros, utc: false };
        for (json, expected) in [
            (r#""null""#, ParamValue::null()),
            (r#"{"boolean":false}"#, ParamValue::Truth(false)),
            (
                r#"{"integer":"-9223372036854775808"}"#,
                ParamValue::Int(i64::MIN),
            ),
            (
                r#"{"double":"5e-324"}"#,
                ParamValue::double(5e-324).unwrap(),
            ),
            (
                r#"{"double":"1.7976931348623157e+308"}"#,
                ParamValue::double(f64::MAX).unwrap(),
            ),
            (r#"{"text":"'\u0000"}"#, ParamValue::Text("'\0".into())),
            (r#"{"time":-1}"#, time(-1000)),
        ] {
            assert_eq!(value(json), Ok(expected), "{json}");
        }
        for none in [
            r#"{"double":"NaN"}"#,
            r#"{"double":"inf"}"#,
            r#"{"time":9223372036854775807}"#,
        ] {
            assert_eq!(value(none), Err("none".into()), "{none}");
        }
        // JSON's own numbers are not read, nor what does not fit.
        for wrong in [
            r#"{"integer":"9223372036854775808"}"#,
            r#"{"integer":1}"#,
            r#"{"double":0.1}"#,
            r#"{"list":[]}"#,
        ] {
            assert!(value(wrong).is_err(), "{wrong}");
        }
    }
}
