//! An answer as Trino names its columns.

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::job::Dialect;

/// `answer`, in JSON, as those who ask in `dialect` read it: of Trino's, its columns are named in
/// lower case.
pub fn named_in(dialect: Dialect, answer: String) -> WcolResult<String> {
    match dialect {
        Dialect::DuckDb => Ok(answer),
        Dialect::Trino => in_lower_case(&answer),
    }
}

/// `answer` with its columns named in lower case, as Trino names them.
fn in_lower_case(answer: &str) -> WcolResult<String> {
    const HEAD: &str = "{\"columns\":";
    let wrong = || WcolError::new(ErrorClass::Bug, "an answer without columns");
    let rest = answer.strip_prefix(HEAD).ok_or_else(wrong)?;
    // Its rows, which may be many, are not parsed.
    let mut names = serde_json::Deserializer::from_str(rest).into_iter::<Vec<String>>();
    let Some(Ok(columns)) = names.next() else {
        return Err(wrong());
    };
    let rows = &rest[names.byte_offset()..];
    let columns: Vec<String> = columns.iter().map(|name| name.to_lowercase()).collect();
    Ok(format!("{HEAD}{}{rows}", serde_json::json!(columns)))
}

#[cfg(test)]
mod tests {
    use super::in_lower_case;

    #[test]
    fn names_columns_in_lower_case() {
        let answer = r#"{"columns":["URL","_col1"],"rows":[["A]",1]]}"#;
        let named = r#"{"columns":["url","_col1"],"rows":[["A]",1]]}"#;
        assert_eq!(in_lower_case(answer).unwrap(), named);
        assert!(in_lower_case("{}").is_err());
    }
}
