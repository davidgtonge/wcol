//! The ids Iceberg gives the fields of its Avro files.

/// Of a manifest list's records, from `PATH` to `FIRST_ROW`.
pub(crate) mod listed {
    pub const PATH: i32 = 500;
    pub const LENGTH: i32 = 501;
    pub const SPEC: i32 = 502;
    pub const ADDED_SNAPSHOT: i32 = 503;
    pub const ADDED_FILES: i32 = 504;
    pub const EXISTING_FILES: i32 = 505;
    pub const DELETED_FILES: i32 = 506;
    pub const PARTITIONS: i32 = 507;
    /// An item of [`PARTITIONS`]: the summary of one partition field, of the four after it.
    pub const PARTITION: i32 = 508;
    pub const CONTAINS_NULL: i32 = 509;
    pub const CONTAINS_NAN: i32 = 518;
    pub const LOWER_BOUND: i32 = 510;
    pub const UPPER_BOUND: i32 = 511;
    pub const ADDED_ROWS: i32 = 512;
    pub const EXISTING_ROWS: i32 = 513;
    pub const DELETED_ROWS: i32 = 514;
    pub const SEQUENCE_NUMBER: i32 = 515;
    pub const MIN_SEQUENCE_NUMBER: i32 = 516;
    pub const CONTENT: i32 = 517;
    pub const KEY_METADATA: i32 = 519;
    pub const FIRST_ROW: i32 = 520;
}

/// Of a manifest's records, and of the data file within each. A map from column ids has the ids
/// of its key and value after its own.
pub(crate) mod entry {
    pub const STATUS: i32 = 0;
    pub const SNAPSHOT: i32 = 1;
    pub const DATA_FILE: i32 = 2;
    pub const SEQUENCE_NUMBER: i32 = 3;
    pub const FILE_SEQUENCE_NUMBER: i32 = 4;
    pub const PATH: i32 = 100;
    pub const FORMAT: i32 = 101;
    pub const PARTITION: i32 = 102;
    pub const RECORDS: i32 = 103;
    pub const LENGTH: i32 = 104;
    pub const COLUMN_SIZES: [i32; 3] = [108, 117, 118];
    pub const VALUE_COUNTS: [i32; 3] = [109, 119, 120];
    pub const NULL_COUNTS: [i32; 3] = [110, 121, 122];
    pub const LOWER_BOUNDS: [i32; 3] = [125, 126, 127];
    pub const UPPER_BOUNDS: [i32; 3] = [128, 129, 130];
    pub const KEY_METADATA: i32 = 131;
    pub const SPLIT_OFFSETS: i32 = 132;
    /// An item of [`SPLIT_OFFSETS`].
    pub const SPLIT_OFFSET: i32 = 133;
    pub const CONTENT: i32 = 134;
    pub const SORT_ORDER: i32 = 140;
    pub const FIRST_ROW: i32 = 142;
    pub const REFERENCED_FILE: i32 = 143;
    pub const VECTOR_OFFSET: i32 = 144;
    pub const VECTOR_LENGTH: i32 = 145;
}
