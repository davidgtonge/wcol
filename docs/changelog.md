# Changelog

What each release changed for the people who use it. [The releases](https://github.com/davidgtonge/wcol/releases) on GitHub have the programs, and longer notes on the older versions. WCOL is still experimental.

## Not released yet

- **Cloudflare: a query that follows another does not wait for containers to start.** Queries one after another use the same containers, which wait 5 minutes for the next query before they stop. [`WCOL_CONTAINER_IDLE_SECONDS`](deploy.md#settings) sets the time, and waiting containers cost money: `0` stops them with their query, as before. A query that overlaps another has objects of its own. As containers now wait, every query that groups by more than a few values uses them, where before only the largest did. **The id in an answer may now start with `shared_`.** Your own id finds the job as well. One at a time, ClickBench's 43 queries took 76 s repeated, against 98 s in ClickBench's [published results for Amazon Athena](https://wcol.dev/benchmarks/#athena).

## v0.4.0

2 January 2027. Some sorted queries came back in the wrong order in v0.2.4 and v0.3.0, with no error, so move to this version if you use either. `@wcol/node` takes parameters, reads S3, runs several queries at once and gives Arrow. Joins are much faster.

### Wrong answers, now right

- **`ORDER BY` an alias could put the rows in the order of another column, in v0.2.4 and v0.3.0, with no error.** With a `LIMIT`, they could be the wrong rows too. It took an alias that is also the name of an earlier column of the `SELECT`, and `ORDER BY` with that name alone, as in `SELECT city, SUM(pages) AS city … ORDER BY city`. Most such queries of one table were right. Wrong were those with `ROLLUP`, `CUBE`, `GROUPING SETS`, `MEDIAN` or another quantile, `QUALIFY` or `DISTINCT ON`, those that compute with aggregates, such as a `CASE` of a `SUM`, and nested queries with a `LIMIT`. So were joins of three tables or more, and of a table to a query of one row. After an `INTERSECT` or `EXCEPT`, where such a name is the earlier column's, the order was the alias's. Releases before v0.2.4 may have it too: we did not try them. In those releases, give the column an alias that no other column has as its name.
- **An alias that the `SELECT` gives twice is the last of the two, as in DuckDB.** `SELECT id AS q, -id AS q … ORDER BY q` was in the order of the first. `HAVING q > 3`, `ORDER BY q + 1`, `DISTINCT ON (q)` and `GROUP BY ROLLUP (q)` read the first as well, so they could keep other rows than DuckDB does. `QUALIFY` by such an alias, which was refused, is answered. Still the first's is the name that another query reads it by, and that of an `ORDER BY` after an `INTERSECT` or `EXCEPT`, as in DuckDB. In Trino's SQL an `ORDER BY` of such a name is refused, as Trino does.

### In Node.js

[The package's page](https://github.com/davidgtonge/wcol/blob/main/nodejs/README.md) shows how to use each.

- **Parameters.** `db.query('SELECT * FROM hits WHERE Title = ? LIMIT ?', { params: [title, 10] })`. `?`, `$1` and `$name` all work, and nothing in a value is ever read as SQL. ([#999](https://github.com/davidgtonge/wcol/pull/999))
- **Files in S3 and at URLs,** with the option `remote: true`. It is off by default, because whoever names a file there has your process send requests with its credentials. ([#1008](https://github.com/davidgtonge/wcol/pull/1008))
- **Several queries at once on a connection,** with `connect(tables, { concurrency: 4 })`, so that a short one need not wait behind a long one. They share the connection's memory in equal parts. ([#1014](https://github.com/davidgtonge/wcol/pull/1014), [#1016](https://github.com/davidgtonge/wcol/pull/1016))
- **Arrow.** `.arrow()` gives an answer as an Arrow IPC stream, which any Arrow library reads. ([#1021](https://github.com/davidgtonge/wcol/pull/1021))
- **Your program goes on while it reads a large answer.** Before, Node.js did nothing else until the last row: a server answered nobody, and `AbortSignal.timeout` was seen only at the end. ([#1010](https://github.com/davidgtonge/wcol/pull/1010))
- **Memory in a container.** The page now says what to leave beside `memory`: 256 MiB, so 1,280 MiB for a `memory` of 1 GiB. ([#1026](https://github.com/davidgtonge/wcol/pull/1026))

### Faster

- **Joins of files on your machine.** Our 22 queries derived from TPC-H's, over 3.4 GB of Parquet at its scale 10, take 54 to 55% of v0.3.0's time in all, and none takes longer. That is with 4 threads, on an AMD EPYC 7763 and an Arm Neoverse-N2. A small table is looked up as the large one is read, rows are added up before a join that needs only their sums, and the large table's rows that match nothing are dropped early. ([#931](https://github.com/davidgtonge/wcol/pull/931), [#937](https://github.com/davidgtonge/wcol/pull/937), [#1004](https://github.com/davidgtonge/wcol/pull/1004))
- **Groups by a few short texts,** such as a status or a flag, take about half the time. ([#939](https://github.com/davidgtonge/wcol/pull/939))
- **`HAVING` on one `SUM`** of whole numbers or decimals. One such query over 30 million rows went from 990 to 165 ms. ([#940](https://github.com/davidgtonge/wcol/pull/940))
- **Snappy.** Columns with repeats unpack faster, those of numbers most, and Parquet files that WCOL writes are 4 to 15% smaller in about the same time. ([#938](https://github.com/davidgtonge/wcol/pull/938), [#1005](https://github.com/davidgtonge/wcol/pull/1005), [#1036](https://github.com/davidgtonge/wcol/pull/1036))
- **Filters with a sum of constants,** as `month BETWEEN 1200 AND 1200 + 11`, skip the parts of a file that they rule out, as if you had written the result. ([#998](https://github.com/davidgtonge/wcol/pull/998))

### More SQL

[SQL in full](sql.md) has the rules of each.

- **`IN` lists that hold expressions,** as `year IN (1999, 1999 + 1)`. ([#998](https://github.com/davidgtonge/wcol/pull/998))
- **`SUM` and `AVG` of a `DECIMAL` over a window.** ([#997](https://github.com/davidgtonge/wcol/pull/997))
- **More than three `MIN`s and `MAX`es of texts in a query,** and `ROLLUP`, `CUBE` and `GROUPING SETS` by more than three texts. The more there are, the shorter each text may be, and the query fails if one is longer. ([#995](https://github.com/davidgtonge/wcol/pull/995))
- **Joins on an equality that stands in every branch of an `OR`,** also where the `OR` is beside other conditions, as in `a.day = 1 AND ((a.k = b.k AND b.x = 2) OR (a.k = b.k AND b.y = 3))`. ([#1023](https://github.com/davidgtonge/wcol/pull/1023))
- **`HAVING` by an alias in a join of three tables or more,** as `HAVING revenue > 100`. ([#937](https://github.com/davidgtonge/wcol/pull/937))
- **`SUBSTRING` from 0 or with a negative length,** and with a start that a subquery gives. ([#1002](https://github.com/davidgtonge/wcol/pull/1002))

### For programs in Rust

- **[`wcol-snappy`](https://crates.io/crates/wcol-snappy)** is new: Snappy in safe Rust, with no dependencies. [How it works](https://wcol.dev/how-it-works/snappy/) ([#986](https://github.com/davidgtonge/wcol/pull/986), [#1000](https://github.com/davidgtonge/wcol/pull/1000), [#1036](https://github.com/davidgtonge/wcol/pull/1036))
- **`wcol-datafusion`.** Several queries at once share the session's memory. Before, two could leave the others none, and those failed. More of the queries for the first few groups are now left to DataFusion, where WCOL would have sorted every group. Joins are planned as they are without WCOL. [How to use it](datafusion.md) ([#934](https://github.com/davidgtonge/wcol/pull/934))
- **Delta Lake, as a first version.** With the feature `delta`, which is off by default, a Delta table in a folder on your machine takes the place of a file. Partitions and checkpoints are read, and the rows that the table has deleted are left out. Tables with timestamps of the old `INT96` kind, which many that Spark wrote have, are refused. ([#936](https://github.com/davidgtonge/wcol/pull/936), [#1003](https://github.com/davidgtonge/wcol/pull/1003), [#1007](https://github.com/davidgtonge/wcol/pull/1007))

### Before you upgrade

- **An alias given twice,** as above, may now keep other rows, or be refused where the last of the two has a type that the clause can't take.
- **Products and sums past 32 bits in a join** may now fail, as they do in a query of one table and in DuckDB. v0.3.0 answers `SELECT MAX(d.id * 1000000) FROM f JOIN d ON f.fk = d.id` where `d.id` is a 32-bit column that holds 5,000, and this version says that it overflows. Write `CAST(d.id AS BIGINT) * 1000000`. ([#937](https://github.com/davidgtonge/wcol/pull/937))
- **Cloudflare.** Deploy both Workers together.
- **Rust programs.** Ask for `0.4.0`. The crates ask for exactly each other's version, so move them together.

## v0.3.0

1 January 2027. WCOL's engine is on crates.io, for programs in Rust. This release also puts right a wrong answer that v0.2.4 can give with little memory, so move to it if you use v0.2.4. Two kinds of query that were refused now run.

### A wrong answer, now right

- **A `LIMIT` in a nested query could be lost in v0.2.4, with no error.** It took a query that keeps the rows whose key is in a list, as `WHERE id IN (SELECT … LIMIT 10)`, a join inside that list's query, and a memory limit near the least that the query runs in. In our tests that was about 8 MB for each thread or less. Earlier versions were not affected. Queries with joins and as little memory could also fail with `Parquet footer: its Thrift is not well-formed`. Now they answer, or say that they need more memory. ([#932](https://github.com/davidgtonge/wcol/pull/932))

### For programs in Rust

Three crates are for you to use. WCOL runs inside your program, over Parquet and CSV files and Arrow tables in memory, and keeps to the memory you give it.

- **[`wcol-engine`](https://crates.io/crates/wcol-engine)** is the engine. It gives answers as typed columns, through Arrow's C interface, or as Parquet files. The library in it is called `wcol`, so your code says `use wcol::`. The crate named `wcol` on crates.io is another project's. Turn its default features off: they are for the `wcol` command. It needs Rust 1.94. [How to use it](arrow.md)
- **[`wcol-arrow`](https://crates.io/crates/wcol-arrow)** takes and gives record batches of the `arrow` crates, version 60. [How to use it](arrow.md)
- **[`wcol-datafusion`](https://crates.io/crates/wcol-datafusion)** runs parts of a DataFusion 56 query in WCOL. It needs Rust 1.95. [How to use it](datafusion.md)

The crates are new, and their names may still change in a later minor version. The other nine crates named `wcol-` are internal: they are there because these three are built on them.

### More SQL

[SQL in full](sql.md) has the rules of each.

- **`EXISTS` that reads the outer row** runs wherever a value may be: in `SELECT`, in a `CASE`, under an `OR` and in `ORDER BY`. It was refused outside a plain `WHERE`. It must match the outer row by equal columns there. ([#920](https://github.com/davidgtonge/wcol/pull/920))
- **`LIKE` with a pattern of each row's own,** as in `Title LIKE '%' || SearchPhrase || '%'`. `ILIKE`, `CONTAINS` and the others like them still need one pattern for all rows. ([#924](https://github.com/davidgtonge/wcol/pull/924))

### Before you upgrade

- **The `wcol` command and Node.js** need no change.
- **Cloudflare.** Deploy both Workers together.
- **Rust programs built from the repository.** `Column` and `Batch` are now made with `Column::new` and `Batch::new`, and a pattern that takes `Written` or `Exported` apart needs `..` at its end. So later versions can add fields to them without breaking your program. ([#922](https://github.com/davidgtonge/wcol/pull/922)) `Query::export` takes `Threads`, and no longer the place to write before the end. `Target::Folder` holds a `Folder`, made by `Folder::new`. `WcolError::source`, which gave the number of a table, is now `source_index`, so `std::error::Error::source` is no longer hidden. ([#926](https://github.com/davidgtonge/wcol/pull/926))
- **To move from the repository to crates.io,** name `wcol-engine` in place of `wcol` in `Cargo.toml`. Your code stays the same. ([#922](https://github.com/davidgtonge/wcol/pull/922))

## v0.2.4

1 January 2027. Much more of DuckDB's SQL, faster joins and window functions, and several wrong answers put right.

### Wrong answers, now right

- **`FLOAT` columns.** `f = 0.1` found nothing where `f` is a 32-bit `FLOAT`, and `f > 0.1` also gave the rows equal to it. `DOUBLE` columns were not affected. ([#821](https://github.com/davidgtonge/wcol/pull/821))
- **Whole numbers past 2⁵³** beside a number with a point, as in `id = 9007199254740993.0`, could match the numbers next to them. ([#800](https://github.com/davidgtonge/wcol/pull/800))
- **Very large `DECIMAL` sums.** Where a group's sum needs more than 18 digits, `HAVING` could take two sums that differ by a cent as equal. ([#827](https://github.com/davidgtonge/wcol/pull/827))
- **Whole-number sums past 64 bits.** Two `SUM`s from subqueries were compared as texts, so a sum could come out greater than its double. ([#806](https://github.com/davidgtonge/wcol/pull/806))
- **Results too large for their type.** Where some of the files have no statistics, `GROUP BY x, x + 1` could give a number past the type's range. Now the query fails, as it does for other files. ([#795](https://github.com/davidgtonge/wcol/pull/795))
- **Files written by Parquet.Net.** They can give the wrong range for a column of timestamps. WCOL believed it, so `MIN`, `MAX` and filters could be wrong. ([#734](https://github.com/davidgtonge/wcol/pull/734))
- **A query nested in another, where both join three tables,** could read a column of the wrong query. Such a query is now refused. ([#553](https://github.com/davidgtonge/wcol/pull/553))
- **Files that change while a query reads them.** A file on your machine that was overwritten in place could give an answer made of two versions. Now the query fails and says so, in the browser too. ([#595](https://github.com/davidgtonge/wcol/pull/595), [#573](https://github.com/davidgtonge/wcol/pull/573))
- **Broken Iceberg tables.** Damaged metadata could be read as an empty table, leave rows out or bring deleted ones back. Now the query fails. ([#634](https://github.com/davidgtonge/wcol/pull/634), [#654](https://github.com/davidgtonge/wcol/pull/654))
- **`1_000`** in a `SELECT` list, with no name after it, was read as 1. ([#806](https://github.com/davidgtonge/wcol/pull/806))
- **`SELECT ALL id`** gave the column named `all`, where the table had one. ([#567](https://github.com/davidgtonge/wcol/pull/567))
- **`DATE_DIFF` in quarters** could be one off for a date before year 1. ([#881](https://github.com/davidgtonge/wcol/pull/881))
- Some rare forms that gave wrong answers are now refused: in a pattern, a count with a zero before it, as `a{01}`, or a set within a set, as `[a&&b]`; a window's frame that ends before it starts; and a fraction as the default of a `LAG` or `LEAD` of a whole number times a fraction, as `LAG(n * 0.5, 1, 0.35)`. ([#885](https://github.com/davidgtonge/wcol/pull/885), [#772](https://github.com/davidgtonge/wcol/pull/772), [#870](https://github.com/davidgtonge/wcol/pull/870), [#614](https://github.com/davidgtonge/wcol/pull/614))

### More SQL

[SQL in full](sql.md) has the rules of each.

- **Dates.** `INTERVAL`, `STRFTIME`, `CURRENT_DATE`, `NOW()`, `DATE_SUB`, a `DATE` plus or minus days, and the days between two.
- **Conditions as values,** as in `SELECT a > b AS over`, and `COUNT_IF`, `BOOL_OR`, `BOOL_AND` and `IS DISTINCT FROM`.
- **Text and numbers.** `REGEXP_EXTRACT`, `SPLIT_PART`, `MD5`, `SQRT`, `LN`, `LOG`, `EXP`, `POWER`, `TRY_CAST`, and casts of text to numbers and of numbers to `DECIMAL`.
- **Groups.** `GROUP BY ALL`, `ORDER BY ALL`, `SELECT DISTINCT ON`, `ANY_VALUE` and `* EXCLUDE`.
- **Windows.** `NTILE`, `PERCENT_RANK`, `CUME_DIST`, the `WINDOW` clause, `LAG` and `MAX` of a text, and `IGNORE NULLS` in `FIRST_VALUE` and `LAST_VALUE`.
- **Rows without a file.** `VALUES`, a `SELECT` without `FROM`, and `generate_series` and `range`.
- **Joins and subqueries.** `EXISTS` in more places, `IN` of a large set beside a join, and joins of a `DATE` with a day that the query computes.

### Faster

- **Windows.** A query that keeps the first rows of each group, as with `WHERE rn = 1`, drops the other rows as it reads them. Windows over many rows use more of the threads. Six window queries over 100 million rows took 104 s in all on a 4-CPU arm64 machine, where v0.2.3 took 184 s. ([#629](https://github.com/davidgtonge/wcol/pull/629), [#902](https://github.com/davidgtonge/wcol/pull/902))
- **Joins.** A join runs on every thread, skips rows of the large table that the small one cannot match, and several joins run in a better order. TPC-H's 22 queries took 28% of the time they did at scale 1. At scale 10, 18 of them took 42%, and four that failed now run. ([#894](https://github.com/davidgtonge/wcol/pull/894), [#862](https://github.com/davidgtonge/wcol/pull/862), [#818](https://github.com/davidgtonge/wcol/pull/818))
- **Sorted Parquet exports** sort on every thread, where memory has room. ([#717](https://github.com/davidgtonge/wcol/pull/717))

### Also new

- A query that has no room for its usual number of tasks is planned again with fewer, where it was refused. ([#851](https://github.com/davidgtonge/wcol/pull/851))
- WCOL reads valid Parquet files from Spark, Parquet.Net and early versions of DuckDB that it refused. ([#688](https://github.com/davidgtonge/wcol/pull/688), [#702](https://github.com/davidgtonge/wcol/pull/702), [#721](https://github.com/davidgtonge/wcol/pull/721))
- `wcol` reads S3 with the role that EKS or ECS gives a container. ([#513](https://github.com/davidgtonge/wcol/pull/513))
- A cast no longer fails for a value in a row that `WHERE` leaves out. ([#612](https://github.com/davidgtonge/wcol/pull/612))
- In Node.js, a Worker that was the first to load the package and then ended could crash the process later. ([#687](https://github.com/davidgtonge/wcol/pull/687))

You can also build these from source. They are not in the downloads yet: a [query server](server.md), an [accelerator for Athena](athena.md), an [ADBC driver](adbc.md), and [WCOL inside DataFusion](datafusion.md).

### Before you upgrade

- **A column named `all`** needs quotes: `"all"`.
- **Exit codes.** A file that changes while it is read gives 3. Text that is not SQL, such as a string that never ends, gives 1 and a message that starts with `invalid sql`.
- **Cloudflare.** Deploy both Workers together. A build needs Node 22.18 and `wasm-metadce`, which comes with `wasm-opt`.
- **Rust programs** that take Arrow get it from a crate of its own, `wcol-arrow`, and some public types have changed. [How to use it](arrow.md)

## v0.2.3

26 December 2026. Fixes one fault of v0.2.2: a large query with a window function or a join could fail for lack of memory while memory was free. ([#554](https://github.com/davidgtonge/wcol/pull/554))

[Notes and downloads](https://github.com/davidgtonge/wcol/releases/tag/v0.2.3)

## v0.2.2

26 December 2026.

- Reads Parquet files in S3 and at URLs, and only the parts that a query needs.
- Medians and quantiles, `STDDEV` and its like, `ROLLUP`, `CUBE`, `GROUPING SETS`, and `JOIN … USING`.
- The most common values of a text column, such as the top 10 URLs, are more than twice as fast within 1 GiB.
- On a slow disk, Linux could kill a query that spills under a memory limit. WCOL now waits for the disk.
- New exit codes say whose fault a failure is.

[Notes and downloads](https://github.com/davidgtonge/wcol/releases/tag/v0.2.2)

## v0.2.1

23 December 2026.

- WCOL for Node.js is on npm, as `@wcol/node`.
- All 43 ClickBench queries run on 100 million rows within a 96 MB limit. Before, Linux could kill some of them.
- The answer of a join can be written as Parquet.
- Programs that take many rows get them faster.

[Notes and downloads](https://github.com/davidgtonge/wcol/releases/tag/v0.2.1)

## v0.2.0

23 December 2026.

- Queries over several tables, each of one or many files, with joins that spill to disk.
- Reads CSV, and writes an answer as Parquet.
- Exact `DECIMAL` arithmetic, `QUALIFY`, and `NULLS FIRST` and `NULLS LAST`.
- On Cloudflare, a build option reads Iceberg tables.

[Notes and downloads](https://github.com/davidgtonge/wcol/releases/tag/v0.2.0)

## v0.1.3

23 December 2026.

- The command is now `wcol`. It was `native_run`.
- Joins of a table with itself, `UNION`, `INTERSECT` and `EXCEPT`.
- Window functions spill to disk when memory runs out.
- Fixes crashes on macOS and Windows.

[Notes and downloads](https://github.com/davidgtonge/wcol/releases/tag/v0.1.3)

## v0.1.2

22 December 2026. Fixes wrong answers of an `EXISTS` with a `WITH` of its own, and runs window functions and sorts in less memory.

[Notes and downloads](https://github.com/davidgtonge/wcol/releases/tag/v0.1.2)

## v0.1.1

22 December 2026. Programs for macOS and Windows, and fixes for wrong answers in joins, `EXISTS` and nested queries.

[Notes and downloads](https://github.com/davidgtonge/wcol/releases/tag/v0.1.1)

## v0.1.0

22 December 2026. The first release. It runs all 43 ClickBench queries, with DuckDB's answers on the full dataset.

[Notes](https://github.com/davidgtonge/wcol/releases/tag/v0.1.0)
