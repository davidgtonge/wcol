//! The queries over the vendored files that WCOL refuses and DuckDB answers.

use wcol_data::error::ErrorClass;

/// Each error's class and words, and the files, by their path in `parquet-testing`, that WCOL
/// refuses some query of with it. A build without gzip or ZSTD refuses their files besides.
pub const REFUSED: &[(ErrorClass, &str, &str)] = &[
    // Stored in a way WCOL does not read: a type, a codec or an encoding.
    (
        ErrorClass::Refused,
        "it is an INT96, which WCOL does not read",
        "arrow/alltypes_dictionary.parquet arrow/alltypes_plain.parquet \
         arrow/alltypes_plain.snappy.parquet aws_kinesis.parquet bug4903.parquet \
         corrupt/int96_nanosecond_subtraction_overflow.parquet \
         corrupt/int96_struct_day_infinity.parquet corrupt/int96_struct_day_max.parquet \
         corrupt/int96_struct_day_out_of_range.parquet corrupt/int96_struct_day_zero.parquet \
         corrupt/int96_struct_time_full_day.parquet corrupt/int96_struct_time_past_day.parquet \
         data-types.parquet int96_invalid_stats.parquet int96_nanoseconds.parquet \
         int96_nanoseconds_dictionary.parquet int96_out_of_range.parquet userdata1.parquet",
    ),
    (
        ErrorClass::Refused,
        ") in FIXED_LEN_BYTE_ARRAY, which WCOL does not read",
        "arrow/fixed_length_decimal.parquet arrow/fixed_length_decimal_legacy.parquet \
         arrow/lineitem-arrow.parquet bug10148-wide-decimal-stats.parquet \
         byte_stream_split_flba.parquet corrupt/wide_decimal_reversed_statistics.parquet \
         corrupt/wide_decimal_stats_overflow.parquet decimal/decimal_dc.parquet \
         decimal/fixed_length_decimal.parquet decimal/fixed_length_decimal_gt38.parquet \
         decimal/fixed_length_decimal_gt38_len21.parquet \
         decimal/fixed_length_decimal_gt38_row_groups.parquet \
         decimal/fixed_length_decimal_legacy.parquet decimal/pandas_decimal.parquet \
         decimal_stats.parquet decimals.parquet page_index/arrow_row_groups_v2.parquet \
         page_index/arrow_sorted.parquet",
    ),
    (
        ErrorClass::Refused,
        ") in BYTE_ARRAY, which WCOL does not read",
        "arrow/byte_array_decimal.parquet bigdecimal.parquet \
         corrupt/decimal_stats_signed_overflow.parquet decimal/byte_array_decimal.parquet \
         decimal/byte_array_decimal_empty_value.parquet decimal/byte_array_decimal_gt38.parquet",
    ),
    (
        ErrorClass::Refused,
        ") in INT32, which WCOL does not read",
        "invalid_decimal/dec_p0.parquet invalid_decimal/dec_s20.parquet \
         invalid_decimal/dec_s63.parquet",
    ),
    (
        ErrorClass::Refused,
        "is INTERVAL in FIXED_LEN_BYTE_ARRAY, which WCOL does not read",
        "corrupt/interval_statistics.parquet interval_bloom_saturated_main.parquet \
         interval_bloom_saturated_v2_0.parquet",
    ),
    (
        ErrorClass::Refused,
        "is FLOAT16 in FIXED_LEN_BYTE_ARRAY, which WCOL does not read",
        "byte_stream_split_flba.parquet float16.parquet",
    ),
    (
        ErrorClass::Refused,
        "is GEOMETRY in BYTE_ARRAY, which WCOL does not read",
        "broken/geoparquet_wrong_geometry_types.parquet corrupt/geometry_add_wkb_type_oob.parquet",
    ),
    (
        ErrorClass::Refused,
        "is GEOGRAPHY in BYTE_ARRAY, which WCOL does not read",
        "broken/geography_out_of_range.parquet",
    ),
    (
        ErrorClass::Refused,
        "is UNKNOWN in INT32, which WCOL does not read",
        "null_type_column.parquet",
    ),
    (
        ErrorClass::Refused,
        "its statistics do not prove every value below 2^31",
        "dbp_int32_unwrapped_deltas.parquet",
    ),
    (
        ErrorClass::Refused,
        "its statistics do not prove every value below 2^63",
        "unsigned.parquet unsigned_stats.parquet",
    ),
    (
        ErrorClass::Refused,
        "it is compressed with LZ4",
        "arrow/lz4_raw_compressed.parquet arrow/lz4_raw_compressed_larger.parquet \
         compression/generated/data_page=1_LZ4.parquet \
         compression/generated/data_page=2_LZ4.parquet",
    ),
    (
        ErrorClass::Refused,
        "it is compressed with Brotli, which WCOL does not read",
        "brotli_short_page.parquet compression/generated/data_page=1_BROTLI.parquet \
         compression/generated/data_page=2_BROTLI.parquet corrupt/brotli_short_output.parquet",
    ),
    (
        ErrorClass::Refused,
        "it is encoded as BYTE_STREAM_SPLIT, which WCOL does not read",
        "byte_stream_split.parquet",
    ),
    // Valid, or as a known writer writes them, and refused all the same: these are WCOL's to mend.
    // Older DuckDB versions gave each chunk a decompressed size of 0, which leaves its pages no
    // room; Parquet.Net does not say that a chunk has a dictionary; fastparquet writes an empty
    // list's element type as 0; an empty table's chunks start at 0; a gzip page may be of several
    // members; and a flat column may still have repetition levels.
    (
        ErrorClass::Refused,
        "and the scan has 0 for pages",
        "arrow/uuid-arrow.parquet boolean_stats.parquet broken/internal_6129.parquet \
         bug4859.parquet cache/cache1.parquet candidate.parquet glob/t1.parquet glob/t2.parquet \
         glob2/t1.parquet glob3/a/dir/x.parquet glob3/b/y.parquet glob3/c/dir/z.parquet \
         hive-partitioning/different_order/date=2012-01-01/part=a/test.parquet \
         hive-partitioning/different_order/part=b/date=2013-01-01/test.parquet \
         hive-partitioning/duplicate_names/x=1/x=2/test.parquet \
         hive-partitioning/mismatching_count/folder1/date=2012-01-01/test.parquet \
         hive-partitioning/mismatching_count/part=b/date=2013-01-01/test.parquet \
         hive-partitioning/mismatching_names/date=2012-01-01/partition=a/test.parquet \
         hive-partitioning/mismatching_names/part=b/date=2013-01-01/test.parquet \
         hive-partitioning/simple/part=a/date=2012-01-01/test.parquet \
         hive-partitioning/simple/part=b/date=2013-01-01/test.parquet internal_6129.parquet \
         manyrowgroups.parquet manyrowgroups2.parquet nullbyte.parquet nullbyte_multiple.parquet \
         orders_small_parquet.test",
    ),
    (
        ErrorClass::Refused,
        "and the scan has 0 left for dictionaries",
        "bug3734.parquet candidate.parquet corrupt_stats.parquet",
    ),
    (
        ErrorClass::BadInput,
        "invalid Thrift Compact type tag 0",
        "internal_5994.parquet",
    ),
    (
        ErrorClass::BadInput,
        "the chunk of column ",
        "empty.parquet",
    ),
    (
        ErrorClass::BadInput,
        "its data is not of the size its header gives",
        "concatenated_gzip_members.parquet",
    ),
    (
        ErrorClass::BadInput,
        "its header is damaged, or does not fit the column",
        "rle_boolean_encoding.parquet",
    ),
    // Damaged, or at odds with its own footer, where DuckDB is more lenient.
    (
        // Its chunks of a dictionary end 15 bytes into their last page, and list no encodings.
        ErrorClass::Refused,
        "and the scan has 0 left for dictionaries",
        "arrow/nation.dict-malformed.parquet",
    ),
    (
        ErrorClass::Refused,
        "and the scan has 8027 for pages",
        "gzip_short_page.parquet",
    ),
    (
        ErrorClass::BadInput,
        "the chunk of column ",
        "broken/fuzzer4362.parquet broken/fuzzer4381.parquet \
         broken/missing_column_metadata.parquet broken/neg_compressed_size.parquet \
         corrupt/variant_shredded_value_not_binary.parquet test/broken/broken_structure.parquet",
    ),
    (
        ErrorClass::BadInput,
        "the file's rows are not the sum of its row groups' rows",
        "arrow/repeated_no_annotation.parquet footer_row_count_mismatch.parquet",
    ),
    (
        ErrorClass::BadInput,
        "the schema is missing or not one WCOL can read",
        "broken/unreachable_schema_elements.parquet",
    ),
    (
        ErrorClass::BadInput,
        "or not one chunk for each column",
        "corrupt/metadata_column_count_mismatch.parquet",
    ),
    (
        ErrorClass::BadInput,
        "its data ends before all the values it says it holds",
        "corrupt/boolean_plain_truncated.parquet corrupt/rle_truncated_literal_run.parquet",
    ),
    (
        ErrorClass::BadInput,
        "its data is not of the size its header gives",
        "corrupt/gzip_short_output.parquet corrupt/v2_is_compressed_direct_copy_overflow.parquet",
    ),
    (
        ErrorClass::BadInput,
        "its data does not match its checksum",
        "corrupt/variant_array_element_count.parquet",
    ),
    (
        ErrorClass::BadInput,
        "it is a dictionary page after other pages, not the first",
        "corrupt/f1_scratch_buffer_stale_ptr.parquet",
    ),
    (
        ErrorClass::BadInput,
        "is not a time of day",
        "invalid_time/time_h100.parquet invalid_time/time_huge.parquet \
         invalid_time/time_neg.parquet invalid_time/timens_h100.parquet negative-timetz.parquet",
    ),
    // Not the file: DuckDB's names for its columns, which the oracle's SQL does not quote, or which
    // it made up.
    (
        ErrorClass::Refused,
        "expected expression at",
        "adam_genotypes.parquet issue10279_delta_encoding.parquet issue6990.parquet",
    ),
    (
        ErrorClass::BadInput,
        "unknown column ",
        "bug13053-2.parquet bug13053.parquet empty_root_column_name.parquet silly-names.parquet",
    ),
    (
        ErrorClass::BadInput,
        "is ambiguous: it could be ",
        "bug13053-2.parquet bug13053.parquet",
    ),
];
