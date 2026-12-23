import { join } from 'node:path';

const fixtures = join(import.meta.dirname, '../../tests/fixtures');

export const HITS = join(import.meta.dirname, '../../data/hits_subset_500k.parquet');
/** A column of each logical type, 40 rows, NULL on every row where `i % 7 = 3` (`TYPES` of
 * `rust/wcol/tests/runtime/duckdb_fixture.rs`, which has the SQL that wrote it). */
export const TYPES = join(fixtures, 'types/duckdb_types.parquet');
/** Eight rows, `b` a BOOLEAN of 4 true, 3 false and a NULL. */
export const TINY = join(fixtures, 'features/tiny.parquet');
export const FEATURES = join(fixtures, 'features');
/** DuckDB's Parquet test files, odd and broken ones among them. */
export const DUCKDB = join(fixtures, 'duckdb/parquet-testing');
