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
    /// Whether the footers' statistics count no NULL in any row group of the column. A claim of
    /// the files, not of their schema: a reader decodes by `max_def`, and whatever trusts it
    /// checks it where it does (a key packed without a NULL mask fails on a NULL).
    pub null_free: bool,
}

impl CatalogColumn {
    /// Whether a row may be NULL: OPTIONAL, and not proven free of NULLs.
    pub fn may_be_null(&self) -> bool {
        self.max_def > 0 && !self.null_free
    }
}

/// Most `GROUP BY` columns a query may have. A group's key parts are a 32-bit mask in the
/// combiner's and the reducer's schema (`wcol-aggregate`'s `Schema`), and a
/// `COUNT(DISTINCT)` adds its column as one more part.
pub const MAX_GROUP_KEYS: usize = 31;
