# SQL in full

What WCOL runs and what it refuses. For a gentler start, read [Queries](queries.md) first.

WCOL runs DuckDB's SQL and gives the answer that DuckDB 2.0.1 gives, but for a few [differences](queries.md#differences-from-duckdb). It refuses what it cannot run or cannot prove right, with a message that says why. What no list here names is refused too. Text that no SQL is, which DuckDB's parser refuses too, is not refused but invalid (`invalid sql: …`, the [`bad_input` class](job-api.md#errors)): a string, a quoted name or a `/*` comment that never ends, an empty quoted name `""`, a backslash outside a string, and a `CASE` with no `WHEN`.

## `FROM` and joins

A query reads the tables that the [command](command.md#several-files) or the [job](job-api.md#request) names, each of one file or several. In the browser there is one table, of one file. Two tables' names may not differ by case alone, and none may start with `#`.

Runs:

- The table, a `WITH` query, or a query in brackets, `(SELECT …) AS t (a, b)`.
- `(VALUES (1, 'a'), (2, 'b')) AS t (id, name)`, and `VALUES` wherever else a query may stand: rows written in the query, of numbers, texts, `TRUE`, `FALSE`, dates, times and `NULL`. Without names its columns are `col0`, `col1` and so on. A column of integers and decimals is a `DECIMAL`, and one of any numbers and a `DOUBLE` is a `DOUBLE`.
- `generate_series(1, 10)`, with its end, and `range(1, 10)`, without it: whole numbers, or dates and times by an `INTERVAL`, as `generate_series(DATE '2024-01-01', DATE '2024-12-31', INTERVAL 1 DAY) AS s (day)`. Both ends and the step are written in the query, and may go back. Days come as `TIMESTAMP`s, as in DuckDB: cast them to join them to a `DATE`. Each value is a step from the one before, so months from the 31st of January go on from the 29th of February. `UNNEST(range(3))` is the same in `FROM`, and in a `SELECT` without one: `SELECT UNNEST(range(3)) AS n`.
- No `FROM`: one row of what the `SELECT` computes, as `SELECT CURRENT_DATE AS today, 'v2' AS version`. It may stand in a `WITH`, in brackets, in a `UNION ALL` or after `IN`, and may have a `WHERE`.
- `INNER`, `LEFT`, `RIGHT`, `FULL`, `SEMI` and `ANTI JOIN … ON`, several in one query. `ON` is best an equality of the two sides, of columns or of expressions such as `CAST(a.made_at AS DATE) = b.day`, with any conditions added with `AND`. With `OR`, each branch needs the equality: `(a.k = b.k AND …) OR (a.k = b.k AND …)`. Where such an `OR` stands beside other conditions, the equality must be of two columns.
- `USING (k)` in place of `ON a.k = b.k`, of one column or several. The query may then name `k` alone, also where a table joined later has a `k`.
- Tables separated by commas, `FROM a, b WHERE a.k = b.k`. A comma is a `CROSS JOIN`, which binds less than a `JOIN`.
- `CROSS JOIN` of two tables, and a join of two on any other condition, as `ON v.price >= r.least AND v.price < r.most`. Every pair of rows is tested, so the rows of the one table times those of the other may be 10 million at most, before any filter. Of a CSV file over 4 MiB WCOL counts the most rows that it has room for, which may be several times those it has. `CROSS JOIN` with a query of one row has no such limit.
- `SELECT *`, every column of every table in the order you write them, a `USING` column once, and `SELECT t.*`, those of one of them, beside other items too. `* EXCLUDE (a, b)` and `t.* EXCLUDE a` leave the named columns out.

In a join, a column needs no table's name if only one table has it. If two have it, name the table. In a subquery, a column that its own tables lack is the outer query's.

Where a nested or `WITH` query has two columns of one name, as `SELECT *` of a join often does, its reader knows the second as `id_1` and the third as `id_2`.

Inner joins of three or more tables run in the order that should make the fewest rows, however you write them. WCOL estimates it from what the files say about themselves. Where every table is a local file and a small one is filtered, WCOL may read that one first, to skip the big table's rows that match none of its keys. If it has one row for each whole-number key, as a table of customers does, WCOL keeps it in memory and looks each of the big table's rows up there.

Refused:

- A join on no equality, or with one in only some branches of an `OR`, of two tables with more than 10 million pairs of rows. Join them on an equality, or make one smaller in a query of its own, with `DISTINCT`, `GROUP BY` or `LIMIT`. A `WHERE` alone does not count.
- A join on no equality where a side is itself a join, or a query of one in the `FROM`, grouped or not: `FROM a, b, c` where nothing equates `c` with the others. The same runs with that side named in a `WITH`: `WITH ab AS (SELECT … FROM a, b WHERE …) SELECT … FROM ab, c`.
- An equality of floats or of two types between the sides.
- After a `FULL JOIN … USING (k)`, `k` alone and `SELECT *`. Write `COALESCE(a.k, b.k)`.
- `NATURAL`, `ASOF`, `POSITIONAL` and `LATERAL` joins.
- `t.*` under a name, as `t.* AS x`, in an expression or in an aggregate.
- In `VALUES`, anything computed or read from a table, a column of any other two types, and more than 1,000,000 rows or 4 MiB of them, of `VALUES` or of a series.
- `UNNEST` of anything but a series, and one beside an aggregate, a window, `WHERE` or `GROUP BY` in a `SELECT` without `FROM`.
- `PIVOT`, `USING SAMPLE`, table functions, and a table named with its schema, as `sales.orders`, but [in front of Athena](athena.md#what-happens-to-a-query).
- A name in quotes such as `"#1"` or `"#k0"`, a `#` with a number or one of a few short words, for a column or anything else: WCOL names its own columns so. Any other name with a `#`, such as `"# of rows"`, is yours to use.

## Set operations, `WITH` and nested queries

Runs:

- `UNION`, `UNION ALL`, `INTERSECT` and `EXCEPT` of at most 32 queries. A column may hold an integer in one and a float in another, and is then a float.
- `WITH` queries and queries in `FROM`: at most 16, counting subqueries.

Refused:

- Any other two types in one column.
- `INTERSECT ALL`, `EXCEPT ALL` and `BY NAME`.
- `SELECT *` of the table, but in `UNION ALL`.
- `WITH RECURSIVE` and `AS MATERIALIZED`.
- `SELECT *` without `FROM`; and one of subqueries' values alone written to Parquet: with any other column it runs.

## Subqueries

Runs:

- `x [NOT] IN (SELECT …)` in a condition, and a value `(SELECT …)` in `SELECT`, `WHERE` or `HAVING`, as in `WHERE ts > (SELECT MAX(ts) FROM loaded)`. A value of no rows is a NULL of its column's type, and one of several is an error.
- A value that depends on the outer row by equalities, if it is an aggregate: `(SELECT MAX(n) FROM hits b WHERE b.k = a.k)`.
- `[NOT] EXISTS` of a query of any shape that reads nothing of the outer row, wherever a condition or a value may be.
- `[NOT] EXISTS` that depends on the outer row by equalities, wherever a condition or a value may be: in `SELECT`, in `CASE`, inside an `OR`. In `WHERE`, outside an `OR`, by inequalities beside them too; and `EXISTS` there by one inequality alone.

Refused:

- `ANY`, `ALL` and `(a, b) IN (SELECT …)`.
- An `IN` that depends on the outer row, inside an `OR` or in `SELECT`.
- An `EXISTS` that depends on the outer row, of an aggregate or with `OFFSET` or `LIMIT 0`.
- A value that depends on the outer row by an inequality, or that may be several rows, such as `… ORDER BY id LIMIT 1`.
- A subquery of a `TIME` or `UUID` column, or of a `TIMESTAMP` in nanoseconds.
- The `DATE` or `TIMESTAMP` of a subquery in `HAVING`.
- `NOT IN` of more than 4 MiB of values (about 65,000 numbers) with a NULL among them.
- `GROUP BY` or `HAVING` of an alias beside several subqueries that depend on the outer row. Write the expression out.

## Window functions

Runs:

- `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `PERCENT_RANK`, `CUME_DIST`, `NTILE`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `COUNT_IF`, `BOOL_OR` and `BOOL_AND`.
- All of these within an expression, and over aggregates: `RANK() OVER (ORDER BY COUNT(*) DESC)`.
- `IGNORE NULLS` and `RESPECT NULLS` in `FIRST_VALUE` and `LAST_VALUE`, inside the parentheses as in DuckDB: `LAST_VALUE(x IGNORE NULLS) OVER (…)`.
- Any `ROWS` frame, and a `RANGE` frame from the partition's start to the current row or the partition's end.
- `SUM` and `AVG` of a `DECIMAL`, as the aggregates give them: the sum exact, the average a float.
- `QUALIFY`, and a window that a `WINDOW` clause names: `SUM(x) OVER w … WINDOW w AS (PARTITION BY g)`.

Refused:

- `NTH_VALUE`, and `STDDEV`, `VARIANCE`, `COVAR`, `CORR`, `MEDIAN` and the quantiles over a window.
- A fraction as the default of a `LAG` or `LEAD` of a computed `DECIMAL`, as in `LAG(x * 0.5, 1, 0.35)`, which DuckDB rounds to the places of `x * 0.5`. Write `CAST(x AS DOUBLE) * 0.5`.
- `NTILE` of anything but a whole number written in the query, at least 1. DuckDB also takes a column, and gives NULL for a NULL; it refuses 0 and less only where there are rows.
- `IGNORE NULLS` in `LAG` and `LEAD`, and after the parentheses, which DuckDB refuses too.
- `DISTINCT`, `GROUPS`, other `RANGE` frames, and a window made of a named one: `OVER (w ORDER BY x)`.
- A window in `WHERE`: write `QUALIFY`.
- `QUALIFY` by the alias of anything but a window or a group's value, or by an alias that is a column's name too, which DuckDB reads as the column.
- A subquery that depends on the outer row, in `QUALIFY` or in the `ORDER BY` of a query with one.

## Aggregates, `ORDER BY` and `LIMIT`

Runs:

- Any number of `COUNT`, `SUM`, `AVG`, `MIN`, `MAX` and `COUNT(DISTINCT x)`, and, of numbers, `APPROX_COUNT_DISTINCT`.
- `ANY_VALUE(x)`: the least of a group's values, and `NULL` only where all are. DuckDB gives the first it reads, which is not the same one every time. A query has at most 32 of texts, counting its `MIN`s and `MAX`es of texts too (and the keys of a `ROLLUP`, `CUBE` or `GROUPING SETS`, which are kept so), and the more it has the shorter each value may be: 16 KiB with up to three, about 16,000 bytes with four (13,000 beside a `GROUP BY` of text), 8,000 with eight (7,000) and 4,000 with sixteen (3,800). A longer value fails the query, naming the limit.
- `COUNT_IF(x > 1)`, `BOOL_OR` and `BOOL_AND` of a condition or a `BOOLEAN`. Of no rows, or of NULLs alone, each is NULL, `COUNT_IF` too, as in DuckDB; Trino's, in its dialect, is 0.
- `STDDEV`, `STDDEV_SAMP`, `STDDEV_POP`, `VARIANCE`, `VAR_SAMP`, `VAR_POP`, `COVAR_SAMP`, `COVAR_POP` and `CORR` of numbers, computed in `DOUBLE`.
- `MEDIAN(x)` and `QUANTILE_CONT(x, 0.9)` of numbers, and `QUANTILE_DISC(x, 0.9)` of any type but `BOOLEAN`. `PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY x)` and `PERCENTILE_DISC` are the same. WCOL reads the table once for each different value that a query has medians or quantiles of, and once more for the other aggregates beside several, or beside one a `COUNT(DISTINCT y)` or a `STDDEV`: `MEDIAN(a), MEDIAN(b), COUNT(DISTINCT c)` is three reads. `MEDIAN(a), QUANTILE_CONT(a, 0.9), COUNT(DISTINCT a), SUM(b)` is one. A nested query in `FROM` runs once. Where the query's tables have at most 100,000 rows together, one read does for all of them, but beside a `STDDEV`.
- Each of these with a `FILTER (WHERE …)`.
- `GROUP BY` and `ORDER BY` of columns, expressions, aliases and positions.
- `GROUP BY ALL`: the keys are the `SELECT` items that hold no aggregate and read a column, as DuckDB takes them. A constant is no key, so `SELECT 'k' FROM t GROUP BY ALL` keeps every row. A column that `HAVING` or `ORDER BY` reads outside an aggregate must be one of the items; DuckDB groups by one `HAVING` reads too.
- `ORDER BY ALL`: every `SELECT` item in turn, all in the one direction written after it, as `ORDER BY ALL DESC NULLS FIRST`. A column named `all` is written `"all"`, here and everywhere else.
- `ROLLUP`, `CUBE` and `GROUPING SETS` of at most 32 sets, and `GROUPING(k)`. WCOL reads the table once for each set.
- `HAVING`, with or without `GROUP BY`, `LIMIT` and `OFFSET`, or `OFFSET 10 ROWS FETCH FIRST 5 ROWS ONLY`.
- `SELECT DISTINCT`, of windows and of groups' windows too. Its `ORDER BY` reads only what it selects.
- `SELECT DISTINCT ON (g) …`: of the rows alike in `g`, the first in the query's `ORDER BY`. Without one, it is any of them. In a `UNION` it goes in brackets.

NULLs sort last, with `DESC` too, unless `NULLS FIRST` says otherwise. Rows that `ORDER BY` leaves tied come in any order.

The few most counted groups of one text column, as `SELECT url, COUNT(*) AS c … GROUP BY url ORDER BY c DESC LIMIT 10` asks for, are grouped by a 128-bit fingerprint of the text where the query reads 8 million rows or more, and the text is read only for the groups printed. Two different texts with one fingerprint would be counted as one group: among 18 million different texts the chance of any such pair is about 5 in 10²⁵.

Refused:

- Every other aggregate, such as `ARG_MAX` and `STRING_AGG`.
- `SUM(DISTINCT x)`, `AVG(DISTINCT x)`, `STDDEV(DISTINCT x)`, `MEDIAN(DISTINCT x)` and `COUNT(DISTINCT (a, b))`.
- `MEDIAN` and `QUANTILE_CONT` of a date, a time or a text, for which `QUANTILE_DISC(x, 0.5)` gives the middle value.
- A median or quantile of a `BOOLEAN` or a constant, several fractions in one call, `QUANTILE_DISC` of a fraction with more than 9 digits after its point, and one beside a `GROUP BY` of a whole number that is a constant.
- A median or quantile beside `STDDEV`, `VARIANCE`, `COVAR` or `CORR`, in one `SELECT` over a `JOIN` or with a subquery outside `FROM`.
- `DISTINCT ON` of a subquery, beside `QUALIFY`, of a place after a `*`, or of an expression that reads a `SELECT` item by its name.
- `GROUP BY ALL` of a `*`; of a `SELECT` item with both an aggregate and a column outside one, such as `a + COUNT(*)`; of a window over columns without an aggregate, such as `RANK() OVER (ORDER BY g)`; and of subqueries and constants alone.
- `ROLLUP`, `CUBE` and `GROUPING SETS` by a column that `SELECT` writes in another case.
- `ORDER BY ALL` of a `*`.

A quantile counts each different value of a group. The groups go to disk where they do not fit in memory, but the different values of any one group must fit, at about 75 bytes each, and 16 to 48 more for each other aggregate beside it: a median of a hundred million different numbers, without `GROUP BY`, is refused in less than some 8 GB. Between two infinities of a `FLOAT`, DuckDB's `QUANTILE_CONT` is NaN; WCOL's is infinity, as both have it of a `DOUBLE`.

`WHERE` reads the table's columns, not the aliases of `SELECT`. Where an alias and a column share a name, `ORDER BY` of the name alone reads the alias, and so does `HAVING` outside an aggregate, unless the query groups by that column. Everything else reads the column. Of an alias given twice, a clause reads the last, but `ORDER BY` after a set operation the first, as does a query that reads this one.

## Expressions

Runs:

- `+`, `-`, `*`, `/`, `%`, `ABS`, `SIGN`, `ROUND`, `FLOOR`, `CEIL`, `GREATEST`, `LEAST`.
- `SQRT`, `LN`, `LOG10`, `LOG`, `EXP`, `POWER` and `POW` of numbers, in `DOUBLE`. `LOG(x)` is of base 10 and `LOG(b, x)` of base `b`. Outside a function's domain the answer is NaN or an infinity, as DuckDB 2 gives it: `SQRT(-1)` is NaN, `LN(0)` is -infinity. The last digit of `LN`, `LOG10`, `LOG`, `EXP` and `POWER` follows the host's maths library, so in the browser and on Cloudflare it may differ from a native host's.
- `CASE WHEN`, `CASE x WHEN`, `IF`, `COALESCE`, `IFNULL`, `NULLIF`; casts of numbers and of text to `INTEGER`, `BIGINT` and `DOUBLE`, and of integers, `DATE` and `TIMESTAMP` to `VARCHAR`; `TRY_CAST` of the same, NULL where `CAST` would fail. A type may have any of DuckDB's names for it, as `FLOAT8` for `DOUBLE`.
- A text is the number DuckDB reads in it: `' 12 '`, `-1_000.5`, `.5`, `1e3`, and as an integer `0x1F` and `0b11` too, a half rounding away from zero. `CAST` of any other text, `''` among them, fails the query and names the column and the text. It is read only for the rows that need it: those `WHERE` keeps, in a `CASE` those of its branch, and after an `AND` or an `OR` those the terms before it leave open. So `CASE WHEN x <> '' THEN CAST(x AS INTEGER) END` runs. A condition in `WHERE` does not narrow a cast in a join's `ON`, though DuckDB applies some of them first. A `LIMIT` does not narrow them: a text past it that `WHERE` keeps can fail the query. Nor does a `CASE` narrow arithmetic or a number's cast to `INTEGER`: either fails if it overflows on a row of another branch. DuckDB reads three spellings WCOL does not: `'1e5.'`, `'+-5'` and `'nan(1)'`.
- `LENGTH`, `LOWER`, `UPPER`, `LEFT`, `RIGHT`, `SUBSTRING`, `REPLACE`, `REGEXP_REPLACE`, `REGEXP_EXTRACT`, `STRPOS`, `SPLIT_PART`, `CONCAT`, `CONCAT_WS`, `MD5`, `||`. `SPLIT_PART`'s separator and part are written in the query.
- `REGEXP_REPLACE(x, pattern, new, 'g')` replaces every match, and without `g` the first. Its other options are DuckDB's: `i`, `c`, `s`, `l` and the like.
- `REGEXP_EXTRACT(x, pattern, group, options)` is what a group of the first match holds, by its number, or the whole match without one. It is `''` where nothing matches. A list of names for the groups is not supported.
- `TRIM`, `LTRIM` and `RTRIM`, of spaces or of the characters named: `TRIM(x, '/.')` or `TRIM(LEADING '/' FROM x)`.
- `EXTRACT`, `DATE_TRUNC`, `EPOCH`, `YEAR`, `MONTH` and the like, `DATE_DIFF` and `DATE_SUB` ([Column types](#column-types)).
- In conditions: comparisons, `BETWEEN`, `IN`, `IS NULL`, `IS TRUE`, `IS DISTINCT FROM`, `AND`, `OR`, `NOT`, `LIKE`, `ILIKE`, `CONTAINS`, `STARTS_WITH`, `ENDS_WITH`, `REGEXP_MATCHES`, `~` and `SIMILAR TO`. `LIKE`'s pattern may be of each row's own, a column or an expression: `Title LIKE '%' || SearchPhrase || '%'`. An `IN` list may hold expressions, each compared as `=` compares it. Integer constants added, subtracted or multiplied, as in `year IN (1999, 1999+1)`, are their result, so row groups are skipped by them as by the value written out.

Refused:

- `ROUND`, `FLOOR`, `CEIL`, `SIGN`, `%` and casts to an integer of a number such as `x * 0.35`, which DuckDB computes in decimal digits and WCOL in a double: the two may fall on either side of a tie. Write `CAST(x AS DOUBLE) * 0.35`.
- `FLOOR`, `CEIL`, a cast to an integer or a text, and `ROUND` to fewer digits than it has, of a `DECIMAL` or its `SUM`. Cast it to `DOUBLE` first.
- A text compared with a number, even in quotes: `id = '1'`.
- `CAST` to `DOUBLE` of a key that is text, or of a text's `MIN` or `MAX`. Write `TRY_CAST`, which runs.
- Casts of a float, a `DECIMAL`, a `TIME` or a `UUID` to a text, `||` of a date or time without a cast and casts of a text to `BOOLEAN` or `DECIMAL`.
- `CASE x WHEN` where `x` holds a subquery.
- `\B` and `\p` in a regular expression.
- A pattern of each row's own but `LIKE`'s: `ILIKE`, `GLOB`, `LIKE … ESCAPE`, `CONTAINS`, `STARTS_WITH`, `ENDS_WITH` and a regular expression need one the query writes. `x LIKE y || '%'` can stand in for `STARTS_WITH(x, y)` where `y` has no `%` or `_`.
- `* REPLACE`, `COLUMNS`, an `INTERVAL` but [added to or taken from a date or time](#computing), and every other function, such as `REGEXP_EXTRACT_ALL` and `HASH`.

## Column types

A query reads each column as its Parquet file declares it. WCOL reads flat columns of these types, and prints them so:

| Logical type | Physical types | Printed |
|---|---|---|
| none, or an integer of any width ([unsigned ones](#columns-it-cannot-read) with a limit) | BOOLEAN, INT32, INT64, FLOAT, DOUBLE | a number; a whole number past ±(2⁵³ − 1) as text |
| UNKNOWN, of a column of NULLs alone | any but INT96 | `null`; its type is the physical one's, as in DuckDB: a whole number for the INT32 that pyarrow writes |
| none, STRING, ENUM, JSON | BYTE_ARRAY | text |
| DATE | INT32 | `"2020-01-02"` |
| TIME (MILLIS in INT32; MICROS or NANOS in INT64) | INT32, INT64 | `"12:30:00.5"`, or `"12:30:00.5+00"` in UTC |
| TIMESTAMP (MILLIS, MICROS or NANOS); a column [declared](command.md#dates-kept-as-numbers) `TIMESTAMP_S` | INT64 | `"2020-01-02 12:30:00.5"`, or `"2020-01-02 12:30:00.5+00"` in UTC |
| DECIMAL of up to 18 digits | INT32, INT64 | a number, `1.15`; one of more than about 15 digits as text |
| UUID | FIXED_LEN_BYTE_ARRAY(16) | `"cfcd2084-95d5-65ef-66e7-dff9f98764da"` |

"In UTC" is what Parquet calls `isAdjustedToUTC`. Dates and times print as DuckDB writes them: a year before 1 is `"0001-12-31 (BC)"`, and zeros at the end of a second are left out. Times from older files, which have only Parquet's legacy "converted type", print without `+00`. A `TIME` outside a day is an error.

### Comparing

- A text in quotes is read as the type of the column next to it: `'2020-01-02'` for a `DATE`, `'12:30:00.5'` for a `TIME`, and `'2020-01-02 12:30:00.5'` or `'2020-01-02T12:30:00.5'` for a `TIMESTAMP`. Any other form is an error.
- For a `TIMESTAMP` in UTC, the text may end in an offset (`Z`, `+01` or `-05:30`). Without one, it means UTC.
- `DATE '2020-01-02'` and `CAST('2020-01-02' AS DATE)` are a `DATE`. A time in the text is left out.
- `TIMESTAMP '2020-01-02 03:04:05'` and `CAST('…' AS TIMESTAMP)` compare with a `DATE`, or with a `TIMESTAMP` that is not in UTC. `TIMESTAMPTZ '…'`, or `TIMESTAMP WITH TIME ZONE '…'`, compares with one in UTC. Each can be a column of the answer too, and a value of `CASE`, `COALESCE`, `GREATEST` or `LAG`: `COALESCE(MAX(ts), TIMESTAMP '1900-01-01')`. There, as in a comparison, a text beside a `DATE` or `TIMESTAMP` is read as one: `COALESCE(ts, '1900-01-01')`.
- Two `TIMESTAMP`s of two units are compared in the finer one, so the query fails for a time past its range: in microseconds, after the year 294247. DuckDB cannot read such a time from a file.
- A `DATE` beside a `TIMESTAMP` in a `CASE` or `COALESCE`, or cast to one, is its midnight. One in UTC goes with neither, as in DuckDB that depends on the session's time zone.
- A `DATE` or `TIMESTAMP` moved by an [`INTERVAL`](#computing) compares as the `TIMESTAMP` it is: `d < DATE '2013-07-20' + INTERVAL 1 MONTH`.
- A `TIMESTAMPTZ '…'` that the query writes is taken in UTC where its time zone matters: beside a `DATE` or a `TIMESTAMP` that is not in UTC, cast to one, or moved by days or months. That is DuckDB's answer with its `TimeZone` set to `UTC`. A column in UTC is refused there.
- Digits past a microsecond are dropped, as in DuckDB, except next to a column of nanoseconds.
- A column of plain whole numbers next to `'2020-01-02'` is read as days since 1970.
- A number next to a `FLOAT`, as in `f = 0.1`, is the `FLOAT` nearest it, as in DuckDB. One with an exponent, such as `1e-1`, is a `DOUBLE`, and no `FLOAT` is equal to 0.1 as a `DOUBLE`.
- A `DECIMAL` compares exactly: `dec = 1.155` on a `DECIMAL(4, 2)` matches no row, and `dec > 1.155` matches the rows above 1.15.
- A condition is a `BOOLEAN`, and may stand where any value may: `SELECT a > b AS over, x IS NULL, status LIKE 'p%', TRUE`, `GROUP BY status = 'paid'`, `SUM(a > b)`. In a condition any number but 0 is true, so `WHERE b` and `NOT b` work. A text is not a condition.
- A `BOOLEAN` is 1 or 0 in a JSON answer, a column of a file or a condition alike. Arrow, Python, Node.js and an exported Parquet file have a boolean.
- Beside a number a `BOOLEAN` counts as 1 or 0: `b = 1`, `COALESCE(b, 5)`. `CAST(b AS VARCHAR)` is `true` or `false`. `CAST(x AS BOOLEAN)` takes a number or a `BOOLEAN`, but not a text. Arithmetic of a `BOOLEAN`, `b + 1` or `n + (SELECT MAX(b) FROM t)`, is refused, as in DuckDB: write `CAST(b AS INTEGER) + 1`. `AVG(b)`, `MAX(b) + 1` and a `BOOLEAN` beside a `DOUBLE` or `DECIMAL` in `CASE` or `COALESCE` run, with its 1 or 0, where DuckDB refuses them.
- `NULL` may stand where any value may, `SELECT NULL AS x` too, and `CAST(NULL AS VARCHAR)` is a `NULL` of that type. One without a cast takes the type of what it is beside, in a `CASE` or in the other queries of a `UNION`, and is an `INTEGER` alone, as in DuckDB. One with a cast gives way to a value beside it that WCOL does not cast to its type, where DuckDB may: `COALESCE(seen_at, CAST(NULL AS TIMESTAMP))` of a `TIMESTAMPTZ` is a `TIMESTAMPTZ`, and `CAST(NULL AS VARCHAR)` beside a number is a number.
- A `UUID` cannot be compared with a text.

### Computing

- `MIN`, `MAX`, `COUNT`, `COUNT(DISTINCT x)`, `GROUP BY` and `ORDER BY` take every type.
- `SUM` and `AVG` take numbers and `DECIMAL`. The `AVG` of a `DECIMAL` is a float.
- A `FLOAT` is computed with as a `DOUBLE`, where [DuckDB](queries.md#differences-from-duckdb) rounds each result to 32 bits. It prints as one too: 0.1 is `0.10000000149011612`.
- Arithmetic of a `DECIMAL` is exact. `+`, `-` and `%` keep as many digits after the point as the side with more, and `*` as many as both together. Next to a float, or divided, it becomes a float. `ABS`, `SIGN`, `GREATEST`, `LEAST`, `CASE`, `COALESCE` and `NULLIF` take one too. The `DECIMAL` a subquery gives, as `(SELECT MAX(price) FROM t)`, is exact as well.
- A `DECIMAL` computed for a row has at most 18 digits after its point and must fit in 64 bits, or the query fails. DuckDB has 38 digits and 128 bits. A `SUM` may be larger.
- `CAST(x AS DECIMAL(p, s))` takes a number, a `DECIMAL` or a `BOOLEAN`, and rounds half away from zero. Past `p` digits it fails the query, and `TRY_CAST` gives `NULL`. `p` may be up to 38, but a value past 64 bits fails the query under either. A number written with a point, and its products and sums with whole numbers, are cast by their digits: `CAST(n * 0.35 AS DECIMAL(10, 1))` is exact.
- An integer `SUM` past 64 bits that a subquery gives is exact as a result column and in a comparison. In arithmetic, `CASE`, `COALESCE`, `GREATEST` or `LEAST` of a row it is the float nearest it.
- `EXTRACT` takes the `YEAR`, `QUARTER`, `MONTH`, `WEEK`, `DAY`, `DOW`, `ISODOW`, `DOY`, `HOUR`, `MINUTE`, `SECOND` or `MILLISECOND` of a `DATE` or `TIMESTAMP`, as a whole number. Weeks are those of ISO 8601. `EPOCH` is a float, in seconds.
- `CURRENT_DATE` and `today()` are the `DATE`, `CURRENT_TIMESTAMP` and `now()` the `TIMESTAMP` in UTC, and `LOCALTIMESTAMP` the `TIMESTAMP` when WCOL accepted the query, by the clock in UTC: one time for all of the query. `CURRENT_TIMESTAMP - INTERVAL 1 DAY` works beside any `TIMESTAMP`. A query run again reads the clock again. `CURRENT_TIME` is refused.
- `DATE_TRUNC` of a `DATE` or `TIMESTAMP`, from `'year'` to `'millisecond'`, is a `TIMESTAMP`.
- A `DATE` and a number of days is a `DATE`: `day - 7`, `CURRENT_DATE + 1`, `MAX(day) - 1`. The number must be an `INTEGER`, as in DuckDB: one written in the query, a column of 32 bits or fewer, or arithmetic of those. Cast any other: `day - CAST(n AS INTEGER)`, also for a `COUNT`, a `ROW_NUMBER()` or an integer that a nested query aggregates. An infinite `DATE` stays infinite, and a result past the range of a `DATE` fails the query.
- One `DATE` less another is the days between them, a `BIGINT`: `CURRENT_DATE - day`, or `MAX(day) - MIN(day)`. Between two `TIMESTAMP`s DuckDB gives an `INTERVAL`, which is refused: use `DATE_DIFF` or `DATE_SUB`.
- `DATE_DIFF` counts the boundaries crossed, and `DATE_SUB` the whole units, from `'year'` to `'millisecond'`, `DATE_DIFF` not in weeks: from 23:00 to 01:00 is a day by the first and none by the second. Between two `TIMESTAMP`s in UTC with microseconds `DATE_SUB` is exact, and DuckDB's may differ.
- `CAST(x AS DATE)` of a `TIMESTAMP` that is not in UTC is its day. A text column cannot be cast to a `DATE`.
- `INTERVAL '1 year'`, `INTERVAL '3' MONTH`, `INTERVAL 5 DAY` and `'1 day'::INTERVAL` can be added to or taken from a `DATE` or `TIMESTAMP`, a literal or a column, which gives a `TIMESTAMP`, as in DuckDB: in microseconds, or in nanoseconds of a `TIMESTAMP` in nanoseconds. An interval is one constant: whole numbers of `microsecond`, `millisecond`, `second`, `minute`, `hour`, `day`, `week`, `month`, `quarter`, `year`, `decade`, `century` or `millennium`, singular or plural. Months are added first, and a day past the end of the new month becomes its last day: `DATE '2020-01-31' + INTERVAL 1 MONTH` is `2020-02-29 00:00:00`. A result past the range of a `TIMESTAMP` fails the query.
- An infinite date or time in a file prints as `infinity`, and stays infinite in `DATE_TRUNC`, moved by an `INTERVAL` and cast to a `TIMESTAMP` or `DATE`. Its `EXTRACT`, `DATE_DIFF` and `DATE_SUB` are `NULL`.
- A `DATE` past what a `TIMESTAMP` holds, the years 290309 BC to 294247, fails the query in `DATE_TRUNC`, moved by an `INTERVAL` or cast to a `TIMESTAMP`, as in DuckDB.
- A column of `TIMESTAMP` in UTC takes hours and shorter units only: DuckDB moves one by days and months in its time zone. A column, a result or a sum of intervals cannot itself be an `INTERVAL`.
- `CAST(x AS VARCHAR)` of a `DATE` or `TIMESTAMP` is DuckDB's text, a `TIMESTAMP` in UTC with `+00` after it: `2020-01-02`, `2020-01-02 03:04:05.12`, and `0044-03-15 (BC)`.
- `STRFTIME(x, format)` of a `DATE` or `TIMESTAMP` is DuckDB's text, of one format for every row: `%Y`, `%y`, `%m`, `%d`, `%H`, `%M`, `%S`, `%b`, `%B`, `%a`, `%A`, `%j` and `%%`, and any other text as it stands. Other codes, an empty format and one that writes more than 256 bytes are refused. A fraction of a second is dropped. A `TIMESTAMP` in UTC is written in UTC, as `EXTRACT` reads it, which is DuckDB's answer with its `TimeZone` set to `UTC`.
- Other arithmetic, `LIKE` and other functions of a date, time or `UUID` are errors.
- A query in `FROM` or `WITH` may hold every type.
- [Written to Parquet](transform.md), a `DATE` stays a `DATE` and a `TIMESTAMP` a `TIMESTAMP`, unless it was declared `TIMESTAMP_S`. `TIME`, `DECIMAL` and `UUID` cannot be written yet, and a [model](job-api.md#create-model) cannot be trained on them.

### Columns it cannot read

- Nested columns.
- `INTERVAL`, `FLOAT16` and INT96 timestamps.
- `DECIMAL` of more than 18 digits, or stored as FIXED_LEN_BYTE_ARRAY.
- Unsigned integers of 32 or 64 bits, unless the file's statistics show that all values are below 2³¹ or 2⁶³.

A query that reads one fails before it starts, and names the column and its type. A column that the query does not read may be of any type.

## Trino's and Athena's SQL

`wcol-server --dialect trino` reads queries as Trino's SQL, which is Athena's too. It gives Trino's answer, or refuses. The `wcol` command, the packages and jobs read DuckDB's.

It is a part of what the lists above run. These mean what they do in Trino:

| Trino | Here |
|---|---|
| `day_of_week`, `dow` | 1 to 7, Sunday 7 |
| `day_of_month`, `day_of_year`, `doy`, `week_of_year` | the same, also in `EXTRACT` |
| `to_unixtime(t)`, `date(t)`, `mod(a, b)`, `approx_distinct(x)`, `arbitrary(x)` | the same |
| `date_trunc` of a `DATE` | a `DATE` |
| `date_diff` | whole units, as `DATE_SUB` counts, from `'millisecond'` to `'year'` |
| `trim`, `ltrim`, `rtrim` | line breaks and tabs are stripped too |
| `regexp_like(x, p)`, `regexp_count(x, p)` | the same |
| `regexp_replace(x, p, '$1')` | every match, its groups named by `$` |
| `regexp_extract(x, p, 1)` | the group, or NULL without a match |
| `concat`, `greatest`, `least` with a NULL | NULL |
| `CAST(2.5 AS BIGINT)` of a `DOUBLE` | 3: a tie goes away from zero |
| a column without a name | `_col0`, by its place; every name in lower case |

Refused, as the answer would differ or might:

- `/` that may be of two integers, or by 0; `%` that may be by 0.
- A comparison, `MIN`, `MAX`, `GREATEST` or `LEAST` of a `DOUBLE` column, for its `NaN`.
- Arithmetic of a number with a point, such as `x * 0.35`, which Trino does in decimal digits. Write `x * 35e-2`.
- `DECIMAL`, `REAL`, `BOOLEAN`, `TIME` and `UUID` columns, and a `TIMESTAMP` in UTC or of nanoseconds.
- `CURRENT_TIMESTAMP`, `now()` and `LOCALTIMESTAMP`, which hold milliseconds there. `CURRENT_DATE` runs: it is the day in UTC, as in Athena.
- Arithmetic of a `DATE`: there one less another is an `INTERVAL`, one and an `INTERVAL` is a `DATE`, and one and a number is an error. `date_diff` counts the days between two.
- `CAST(x AS VARCHAR)` of a `DATE` or `TIMESTAMP`, whose fraction keeps its zeros there.
- `CAST(x AS TIMESTAMP)`, which rounds to milliseconds there, but of a text of at most three digits after the second.
- A regular expression but of characters, `.`, `^`, a `$` at the end, sets such as `[a-z0-9]`, groups, `|`, repeats, and `(?i)` at the start. So `\d`, `\w` and `\s`, which by its source take digits, letters and spaces past ASCII in Trino, `\b`, `\p`, `(?s)`, lookaheads, `\1` and `a*+` are refused, and a repeat of what may be empty, as `(a*)+`.
- `regexp_replace` and `regexp_count` of a pattern that may match nothing, as `x*`, and `regexp_extract` of a group that a match may leave out, as in `(a)?b`.
- `regexp_split`, `regexp_extract_all` and `regexp_position`.
- `GROUP BY ALL`, `ORDER BY ALL`, medians, quantiles, `STDDEV` and its kin, `ROLLUP`, `CUBE`, `GROUPING SETS`, `JOIN … USING` and `t.*`.
- An alias that is also another column's name, or another alias, and `ORDER BY` of a name that two columns of the `SELECT` have.

The answer still differs from Trino's in these:

- `upper('ß')` is `ẞ`. In Trino it stays `ß`.
- `approx_distinct` estimates in another way: close to the true count, but not Trino's number.
- In `regexp_replace`, `regexp_extract` and `regexp_count`, `$` is the end of the text alone. In Trino it is also before a line break that ends the text, as `regexp_like` has it here too.
- `(?i)` matches letter by letter. In Trino, `ss` may also match `ß`.
- `SUM` and `AVG` of a `DOUBLE` may differ in their last digits, as they do in Trino from run to run.
- `to_unixtime` takes a `TIMESTAMP` to be in UTC, where Trino takes the session's time zone. Of microseconds, its last digit may differ.
- A `SUM` of integers past 64 bits is exact. Trino stops the query with an error.
- A `TIMESTAMP` is read to its microsecond. Trino reads one of a Hive table to the millisecond, unless told otherwise.
- What Trino turns away, WCOL may answer: a `DATE` compared with a text, `GROUP BY` of an alias, `concat` of numbers.

These come from Trino's documentation and source. No Trino or Athena has been run beside WCOL to check them.
