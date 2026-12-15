//! A scan's column catalog: what each column is, as filters, group keys and sinks read it.

/// What a scan column is, for filters and group keys. Callers map Parquet physical types onto this.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnKind {
    Number,
    Text,
}

/// One catalog column. `physical` is the Parquet physical type tag.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogColumn {
    pub name: String,
    pub kind: ColumnKind,
    pub physical: i32,
    pub type_length: i32,
    pub max_def: u8,
    pub max_rep: u8,
}

/// Most `GROUP BY` columns a query may have. A group's key parts are a 32-bit mask in the
/// combiner's and the reducer's schema (`wcol-aggregate`'s `Schema`), and a
/// `COUNT(DISTINCT)` adds its column as one more part.
pub const MAX_GROUP_KEYS: usize = 31;
