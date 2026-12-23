# SQL in full

What WCOL runs and what it refuses. For a gentler start, read [Queries](queries.md) first.

WCOL runs DuckDB's SQL and gives the answer that DuckDB 2.0.1 gives, but for three [differences](queries.md#differences-from-duckdb). It refuses what it cannot run or cannot prove right, with a message that says why. What no list here names is refused too.

"On your machine only" marks what the [command](command.md) runs, but Cloudflare and the browser refuse.

## `FROM` and joins

A query reads one table, so a join is of that table with itself, or of queries that read it.

Runs:

- The table, a `WITH` query, or a query in brackets, `(SELECT …) AS t (a, b)`.
- `INNER`, `LEFT`, `RIGHT`, `FULL`, `SEMI` and `ANTI JOIN … ON`, several in one query, on your machine only. `ON` needs an equality of the two sides, and may add conditions with `AND`.
- `INNER` and `LEFT JOIN` everywhere, where both sides group the table by the join's keys, or an inner join's one side selects only the one column it groups by.
- `CROSS JOIN` with a query of one row, or, on your machine only, with an equality of the two sides in `WHERE`.

Refused:

- `ON` with no equality, or with it inside an `OR`: every pair of rows would have to be compared.
- An equality of floats or of two types between the sides.
- `USING`, `NATURAL`, `ASOF`, `POSITIONAL` and `LATERAL` joins, and tables separated by commas.
- `SELECT *` of a join. In a `SEMI` or `ANTI JOIN`, name each column with its table.
- `VALUES`, `UNNEST`, `PIVOT`, `USING SAMPLE`, table functions, and a table's name in another case.

## Set operations, `WITH` and nested queries

- Runs: `UNION`, `UNION ALL`, `INTERSECT` and `EXCEPT` of at most 32 queries, an integer beside a float as a float; and `WITH` queries and queries in `FROM`, at most 16 with the subqueries.
- Refused: two other types in one column; `INTERSECT ALL`, `EXCEPT ALL` and `BY NAME`; `SELECT *` of the table but in `UNION ALL`; `WITH RECURSIVE` and `AS MATERIALIZED`; a `SELECT` without `FROM`, unless each item is a subquery's value.

## Subqueries

Runs:

- `x [NOT] IN (SELECT …)` in a condition, and a value `(SELECT …)` in `SELECT`, `WHERE` or `HAVING`. A value of no rows is NULL, and one of several is an error.
- A value that depends on the outer row by equalities, if it is an aggregate: `(SELECT MAX(n) FROM hits b WHERE b.k = a.k)`.
- `[NOT] EXISTS` that depends on the outer row by equalities, and by inequalities beside them; `EXISTS` by one inequality alone.

The last two run on your machine only, unless the outer query groups by the columns compared, or an `EXISTS` compares only one column.

Refused:

- `ANY`, `ALL` and `(a, b) IN (SELECT …)`.
- `EXISTS`, or an `IN` that depends on the outer row, inside an `OR`; `EXISTS` in `SELECT` or in a query that joins.
- `EXISTS` of an aggregate, or with `OFFSET` or `LIMIT 0`.
- A value that depends on the outer row by an inequality, or that may be several rows, such as `… ORDER BY id LIMIT 1`.
- A subquery of a `TIME`, `TIMESTAMP`, `DECIMAL` or `UUID` column.
- `NOT IN` of more than 4 MiB of values (about 65,000 numbers) with a NULL among them.
- `GROUP BY` or `HAVING` of an alias beside several subqueries that depend on the outer row. Write the expression out.

## Window functions

- Runs: `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `COUNT`, `SUM`, `AVG`, `MIN` and `MAX`, also within expressions and over aggregates, `RANK() OVER (ORDER BY COUNT(*) DESC)`; any `ROWS` frame, and a `RANGE` frame from the partition's start to the current row or the partition's end.
- Refused: `NTILE`, `NTH_VALUE`, `PERCENT_RANK` and `CUME_DIST`; `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `MIN` and `MAX` of a text; `SUM` and `AVG` of a `DECIMAL`; `DISTINCT`, `FILTER`, `IGNORE NULLS`, `GROUPS`, other `RANGE` frames and the `WINDOW` clause; `QUALIFY`, or a window in `WHERE`. For the last two, compute the window in a query in `FROM` and filter outside.

## Aggregates, `ORDER BY` and `LIMIT`

- Runs: any number of `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `COUNT(DISTINCT x)` (in the browser, of one column a query) and, of numbers, `APPROX_COUNT_DISTINCT`; `GROUP BY` and `ORDER BY` of columns, expressions, aliases and positions; `HAVING`, `SELECT DISTINCT`, `LIMIT` and `OFFSET`. NULLs sort last, with `DESC` too. Rows that `ORDER BY` leaves tied come in any order.
- Refused: every other aggregate, such as `MEDIAN`, `STDDEV`, `ANY_VALUE`, `ARG_MAX` and `STRING_AGG`; `SUM(DISTINCT x)`, `AVG(DISTINCT x)` and `COUNT(DISTINCT (a, b))`; `FILTER (WHERE …)`, for which write `COUNT(CASE WHEN … THEN 1 END)`; `GROUP BY ALL`, `ROLLUP`, `CUBE`, `GROUPING SETS` and `DISTINCT ON`; `HAVING` without `GROUP BY`; `NULLS FIRST`, `NULLS LAST` and `ORDER BY ALL`; a position after a `*`.

`WHERE` reads the table's columns, not the aliases of `SELECT`. Where an alias and a column share a name, `ORDER BY` of the name alone and `HAVING` outside an aggregate read the alias, unless the query groups by that column. Everything else reads the column.

## Expressions

Runs:

- `+`, `-`, `*`, `/`, `%`, `ABS`, `SIGN`, `ROUND`, `FLOOR`, `CEIL`, `GREATEST`, `LEAST`.
- `CASE WHEN`, `IF`, `COALESCE`, `IFNULL`, `NULLIF`; casts of numbers to `INTEGER`, `BIGINT` and `DOUBLE`, and of integers to `VARCHAR`.
- `LENGTH`, `LOWER`, `UPPER`, `TRIM`, `LTRIM`, `RTRIM`, `LEFT`, `RIGHT`, `SUBSTRING`, `REPLACE`, `REGEXP_REPLACE`, `STRPOS`, `CONCAT`, `CONCAT_WS`, `||`.
- `EXTRACT`, `DATE_TRUNC`, `EPOCH`, `YEAR`, `MONTH` and the like, and `DATE_DIFF` in days, months, quarters or years ([Column types](#column-types)).
- In conditions: comparisons, `BETWEEN`, `IN`, `IS NULL`, `AND`, `OR`, `NOT`, `LIKE`, `ILIKE`, `CONTAINS`, `STARTS_WITH`, `ENDS_WITH`, `REGEXP_MATCHES`, `~` and `SIMILAR TO`.

Refused:

- `ROUND`, `FLOOR`, `CEIL`, `SIGN`, `%` and casts to an integer of a number such as `x * 0.35`, which DuckDB computes in decimal digits and WCOL in a double: the two may fall on either side of a tie. Write `CAST(x AS DOUBLE) * 0.35`.
- Arithmetic and functions of a `DECIMAL` or of its `SUM`, and `HAVING` of that `SUM`.
- A text compared with a number, even in quotes: `id = '1'`.
- Casts of a text to a number or of a float to a text, casts to `DECIMAL`, and `TRY_CAST`.
- `CASE x WHEN 1 THEN …`: write `CASE WHEN x = 1 THEN …`.
- A comparison, `LIKE`, `TRUE` or `NULL` as a column of the answer: write `CASE WHEN a > b THEN 1 ELSE 0 END`.
- `\d`, `\w`, `\s`, `\b` and `\p` in a regular expression, for which write `[0-9]` and the like; flags; `LIKE` of a column's pattern.
- `IS DISTINCT FROM`, `* EXCLUDE`, `* REPLACE`, `COLUMNS`, `INTERVAL` and every other function, such as `SQRT`, `POWER`, `SPLIT_PART`, `REGEXP_EXTRACT`, `STRFTIME` and `HASH`.

## Column types

A query reads each column as its Parquet file declares it. WCOL reads flat columns of these types, and prints them so:

| Logical type | Physical types | Printed |
|---|---|---|
| none; a signed INT of any width; an unsigned INT(8) or INT(16) | BOOLEAN, INT32, INT64, FLOAT, DOUBLE | a number, an integer past ±(2^53 − 1) as a string |
| an unsigned INT(32) or INT(64) whose row groups' statistics show every value below 2^31 or 2^63 | INT32, INT64 | a number, as above |
| none, STRING, ENUM, JSON | BYTE_ARRAY | text |
| DATE | INT32 | `"2020-01-02"` |
| TIME (MILLIS in INT32; MICROS or NANOS in INT64) | INT32, INT64 | `"12:30:00.5"`, trailing zeros dropped; isAdjustedToUTC, `"12:30:00.5+00"` |
| TIMESTAMP (MILLIS, MICROS or NANOS); a column [declared](command.md#dates-kept-as-numbers) `TIMESTAMP_S` | INT64 | `"2020-01-02 12:30:00.5"`; isAdjustedToUTC in UTC, `"2020-01-02 12:30:00.5+00"` |
| DECIMAL of up to 18 digits | INT32, INT64 | a number, `1.15`; a string past ±(2^53 − 1) unscaled |
| UUID | FIXED_LEN_BYTE_ARRAY(16) | `"cfcd2084-95d5-65ef-66e7-dff9f98764da"` |

These print as DuckDB casts them to text, and a DECIMAL as DuckDB's JSON prints it: a year before 1 as `"0001-12-31 (BC)"`. A TIME or TIMESTAMP that only a legacy converted type annotates prints without `+00`, as DuckDB reads it. A TIME outside a day fails the query as bad input.

- A literal compared with a typed column is read as its type: `'2020-01-02'` for a DATE; `'12:30:00.5'` for a TIME; `'2020-01-02 12:30:00.5'` or `'2020-01-02T12:30:00.5'` for a TIMESTAMP, with an offset (`Z`, `+01`, `-05:30`) only for one adjusted to UTC, in which no offset means UTC; a number for a DECIMAL. One between two stored values compares exactly: `dec = 1.155` on a DECIMAL(4, 2) matches no row, `dec > 1.155` the rows above 1.15. A literal of another type is an error.
- `TRUE` and `FALSE` are the 1 and 0 a BOOLEAN column holds, in a condition or a comparison. A number is a condition, true where it is not 0, so `WHERE b`, `NOT b` and `CASE WHEN b` read a BOOLEAN; a text is not.
- `TIMESTAMP '2020-01-02 03:04:05'` and `CAST('…' AS TIMESTAMP)` compare with a local TIMESTAMP or a DATE, and `TIMESTAMPTZ '…'` with an instant; none is a value to select. Of a time in text, digits past a microsecond are dropped, as DuckDB drops them, but beside a column of nanoseconds.
- `DATE '2020-01-02'` and `CAST('2020-01-02' AS DATE)` are a DATE, any time in the text left off; another form of a date in text is an error, and so is a cast of a text column to a DATE.
- MIN, MAX, COUNT, COUNT(DISTINCT), GROUP BY and ORDER BY take any of them; SUM and AVG a DECIMAL, its AVG computed in a double. Arithmetic, other functions, `LIKE`, SUM or AVG of another typed column, and comparing a UUID with a literal are errors.
- `EXTRACT(YEAR|QUARTER|MONTH|WEEK|DAY|DOW|ISODOW|DOY|HOUR|MINUTE|SECOND FROM x)` of a DATE or TIMESTAMP is an integer (a DATE's time 0, a second whole, a week ISO 8601's), its `EPOCH` a DOUBLE of seconds, and `DATE_TRUNC('year'|...|'second', x)` a TIMESTAMP in the same unit, or in seconds of a DATE, as DuckDB's are. `CAST(x AS DATE)` of a TIMESTAMP without a time zone is its day. Other fields, and either of a TIME, are errors.
- [Written to Parquet](transform.md), a DATE stays a DATE. Writing another typed column, or training a [model](job-api.md#create-model) on one, is an error. A CTE or query in `FROM` may hold any of them but the average of a DECIMAL: its readers know the types its columns have.

A query that reads any other column (another logical type, such as INTERVAL, FLOAT16, or a DECIMAL wider than 18 digits or in a FIXED_LEN_BYTE_ARRAY; a nested column; an unsigned integer its statistics do not prove) fails before it starts, and names the column and its type, even where the file's statistics alone would answer it. A column the query does not read may be of any type. A `'YYYY-MM-DD'` literal compared with a plain integer column means days since 1970-01-01.
