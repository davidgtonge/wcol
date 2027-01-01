//! What a reader must know to read a table, as the table itself says.

use serde_json::Value as Json;

use crate::log::count;
use crate::{malformed, unsupported, Error};

/// What a table may use, of what changes how it is read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Features {
    pub column_mapping: bool,
    pub deletion_vectors: bool,
}

impl Features {
    /// Those of `protocol`, an action: an error if a reader must know another.
    pub fn of(protocol: &Json) -> Result<Self, Error> {
        let named = &protocol["readerFeatures"];
        match count(protocol, "minReaderVersion")? {
            1 | 2 if !named.is_null() => Err(malformed(
                "readerFeatures of a reader version before 3, which has none",
            )),
            1 => Ok(Self::default()),
            2 => Ok(Self {
                column_mapping: true,
                ..Self::default()
            }),
            3 => {
                let named = named.as_array();
                let named = named.ok_or_else(|| malformed("readerFeatures is not a list"))?;
                named.iter().try_fold(Self::default(), Self::with)
            }
            0 => Err(malformed("minReaderVersion is 0")),
            version => Err(unsupported(format!("reader version {version}"))),
        }
    }

    fn with(mut self, feature: &Json) -> Result<Self, Error> {
        let name = feature.as_str();
        match name.ok_or_else(|| malformed("a reader feature is not text"))? {
            "columnMapping" => self.column_mapping = true,
            "deletionVectors" => self.deletion_vectors = true,
            // A type, which the schema names, and a rule for those who delete old files.
            "timestampNtz" | "vacuumProtocolCheck" => {}
            name => return Err(unsupported(format!("the table feature {name}"))),
        }
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_table_is_read_if_every_feature_it_asks_of_a_reader_is_known() {
        let of = |version: u64, features: Json| {
            Features::of(&json!({"minReaderVersion": version, "readerFeatures": features}))
        };
        let features = |column_mapping, deletion_vectors| {
            Ok(Features {
                column_mapping,
                deletion_vectors,
            })
        };
        assert_eq!(of(1, Json::Null), features(false, false));
        assert_eq!(of(2, Json::Null), features(true, false));
        assert_eq!(of(3, json!([])), features(false, false));
        let known = json!([
            "timestampNtz",
            "deletionVectors",
            "vacuumProtocolCheck",
            "columnMapping"
        ]);
        assert_eq!(of(3, known), features(true, true));
        for unknown in [
            "typeWidening",
            "typeWidening-preview",
            "catalogManaged",
            "v2Checkpoint",
            "variantType",
            "DeletionVectors",
            "",
        ] {
            let refused = of(3, json!(["deletionVectors", unknown]));
            let why = format!("the table feature {unknown}");
            assert_eq!(refused, Err(unsupported(why)));
        }
        assert_eq!(of(4, json!([])), Err(unsupported("reader version 4")));
    }

    #[test]
    fn a_protocol_that_does_not_say_what_it_asks_is_malformed() {
        for protocol in [
            json!({}),
            json!({"minReaderVersion": 0}),
            json!({"minReaderVersion": -1}),
            json!({"minReaderVersion": "1"}),
            json!({"minReaderVersion": 3}),
            json!({"minReaderVersion": 3, "readerFeatures": "columnMapping"}),
            json!({"minReaderVersion": 3, "readerFeatures": [1]}),
            json!({"minReaderVersion": 1, "readerFeatures": ["deletionVectors"]}),
        ] {
            let read = Features::of(&protocol);
            assert!(
                matches!(read, Err(Error::Malformed(_))),
                "{protocol}: {read:?}"
            );
        }
    }
}
