//! The names that schemas and tables may have that the driver makes, changes or drops. One can be
//! had only by its check, so none leads out of its folder.

use std::fmt;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

/// `name`, if it can be a file's on any system, in small letters: SQL's names are the same in any
/// case, and so two connections that make `Main` and `main` at once make one, on any disk.
fn checked(name: &str) -> WcolResult<String> {
    let is_plain = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
    match !name.is_empty() && name.chars().all(is_plain) {
        true => Ok(name.to_ascii_lowercase()),
        false => {
            let why = "is no name of a schema or table that the driver makes, changes or drops: \
                       those have letters, digits, _ and - alone";
            Err(WcolError::new(
                ErrorClass::Refused,
                format!("{name:?} {why}"),
            ))
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaName(String);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableName(String);

impl SchemaName {
    pub fn new(name: &str) -> WcolResult<Self> {
        checked(name).map(Self)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TableName {
    pub fn new(name: &str) -> WcolResult<Self> {
        checked(name).map(Self)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The schema of a connection that is told none.
impl Default for SchemaName {
    fn default() -> Self {
        Self("main".into())
    }
}

impl fmt::Display for SchemaName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Display for TableName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_leads_to_no_other_folder() {
        assert_eq!(TableName::new("Orders-2_b").unwrap().as_str(), "orders-2_b");
        for name in [
            "",
            ".",
            "..",
            "../a",
            "a/b",
            "/a",
            "a\\b",
            "C:a",
            ".a",
            "a.parquet",
            "a\"b",
            "a b",
            "a\0",
            "é",
            "*",
        ] {
            assert!(SchemaName::new(name).is_err(), "{name:?}");
            assert!(TableName::new(name).is_err(), "{name:?}");
        }
    }
}
