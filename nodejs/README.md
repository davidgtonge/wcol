# @wcol/node

SQL over Parquet and CSV files on disk, inside Node.js. The [WCOL](https://wcol.dev) engine is
written in Rust and runs on every core of your machine, in the same process as your code. There is
no server and no database file.

```sh
npm install @wcol/node
```

```js
import { query } from '@wcol/node';

const sql = `
  SELECT RegionID, COUNT(*) AS visits, SUM(UserID) AS ids
  FROM hits GROUP BY RegionID ORDER BY visits DESC LIMIT 10`;

for await (const row of query({ hits: 'hits.parquet' }, sql)) {
  console.log(row); // { RegionID: 229, visits: 235008, ids: 598570440268490874131795n }
}
```

The first argument names the tables. Each is one file or a list of files with the same columns:
`{ orders: ['2025.parquet', '2026.parquet'], customers: 'customers.parquet' }`.

Or from the shell, where the answer prints as JSON:

```sh
npx @wcol/node visits.parquet 'SELECT COUNT(*) FROM visits' --table visits
```

This is the `wcol` command that WCOL's releases have, with the same options. Without `--table`, the
table is called `hits`. It can also read several tables and write Parquet files: see
[its options](https://github.com/davidgtonge/wcol/blob/main/docs/command.md). Which SQL runs is in
[the SQL reference](https://github.com/davidgtonge/wcol/blob/main/docs/sql.md).

## Reading an answer

Nothing runs until you read the answer. You can read it once, in one of three ways.

```js
// A row at a time. The query waits for you, so a large answer does not fill memory.
for await (const row of query(tables, sql)) { … }

// Every row at once.
const rows = await query(tables, sql).all();

// Batches of typed arrays: about three times as fast as rows for columns of numbers.
for await (const { rows, columns } of query(tables, sql).columns()) {
  const { name, type, values, valid } = columns[0];
  // valid[i] is 0 where row i is NULL
}
```

Leave the loop early, with `break` or an error, and the query stops.

Between two batches Node.js has a turn for your timers and requests, whichever way you read. A batch
has up to some 60,000 rows, which may take 50 ms to bring into JavaScript.

## Parameters

Give the values of a query beside its SQL. Never write into the SQL what came from a user.

```js
const sql = 'SELECT * FROM hits WHERE Title = ? AND CounterID > ? LIMIT 10';
const rows = await query(tables, sql, { params: [title, 60] }).all();
```

A value takes the place of a literal once the SQL has been read, so no text in it is ever SQL. The
same works with `db.query`. You can write parameters in three ways, one for each query:

- `?`, in order, with an array;
- `$1`, `$2` and on, with an array, where one may be used many times;
- `$title`, with an object: `{ params: { title } }`.

| Value | In SQL |
| --- | --- |
| a `number` that is a safe integer, a `bigint` of 64 bits | INTEGER, or BIGINT where it needs to be |
| any other finite `number` | DOUBLE |
| `string` | text |
| `boolean` | BOOLEAN |
| `Date`, of the years 1 to 9999 | TIMESTAMP, in UTC |
| `null` | NULL |

- **Anything else throws** a `TypeError` at once: `undefined`, `NaN`, an array, an object.
- **Every parameter needs a value, and every value a parameter.** Otherwise the query fails with
  `WCOL_BAD_INPUT`.
- **Lists.** Write one parameter for each value: `` `id IN (${ids.map(() => '?')})` ``.
- **Dates.** `DATE ?` is not SQL. Write `CAST(? AS DATE)`, or compare the column with text:
  `EventDate = ?` with `'2013-07-15'`.
- **NULL.** `x = ?` with `null` finds no rows, as `x = NULL` does. `x IS NOT DISTINCT FROM ?` finds
  those where `x` is NULL.
- **A parameter is not a name.** It cannot stand for a table or a column, nor be a whole key of
  `GROUP BY` or `ORDER BY`. If a user picks the column, look it up in a list of your own.

## A connection

`connect` keeps the files open for many queries, which run one at a time:

```js
import { connect } from '@wcol/node';

const db = connect({ hits: 'hits.parquet' });
const [visits, regions] = await Promise.all([
  db.query('SELECT COUNT(*) AS n FROM hits').all(),
  db.query('SELECT DISTINCT RegionID FROM hits').all(),
]);
await db.close();
```

- **Order.** A query takes its place in the queue when you start to read its answer. The next one
  starts once it has ended, failed or been stopped. A `signal` takes a waiting query out of the
  queue: `db.query(sql, { signal })`.
- **Do not wait for a query inside a loop over another's rows.** The second waits for the first to
  end, and the first waits for your loop. With a small first answer it works, and once that answer
  grows it hangs. Read the first with `all()`, or use `query()` for one of them.
- **Memory.** `connect(tables, { threads, memory })` sets them for every query. As only one runs,
  `memory` is the limit for all of them together. The default is half of what the process may use.
- **Files that change.** Each query reads the files as they are when it starts. If one of them is
  written to while a query reads it, that query fails with `WCOL_RETRYABLE`.
- **Closing.** `close()` waits for the answers being read, then closes the files. A query read after
  it fails with `WCOL_CLOSED`. A program can exit without it.

`query()` is for one query, and many of them may run at once. With one file, a connection saves
little: it is for the queue, and for tables of many files, which it opens only once. In the queue,
queries asked at once do not share out the CPU and memory between them.

[`examples/server.js`](https://github.com/davidgtonge/wcol/blob/main/nodejs/examples/server.js) puts
a connection behind HTTP, and
[`examples/clickbench.js`](https://github.com/davidgtonge/wcol/blob/main/nodejs/examples/clickbench.js)
sends it the 43 queries of ClickBench all at once. The server has no login: it is for your own
machine.

## Values

What a value is depends on its column's type, never on the value.

| Column | In a row | In `columns()` |
| --- | --- | --- |
| INT8, INT16, INT32 | `number` | `Int32Array` |
| INT64, and `SUM` of any integers | `bigint` | `BigInt64Array` |
| `COUNT` | `number` | `Float64Array` |
| FLOAT, DOUBLE, `AVG` | `number` | `Float64Array` |
| BOOLEAN | `boolean` | `Uint8Array` |
| text, UUID | `string` | `string[]` |
| DECIMAL | `string`, `'12.50'` | `BigInt64Array`, `1250n` with `scale: 2` |
| DATE | `string`, `'2026-12-23'` | `Int32Array` of days since 1970 |
| TIME, TIMESTAMP | `string`, `'2026-12-23 09:30:00'` | `BigInt64Array`, with its `unit` |
| NULL | `null` | `0` in `valid` |

`JSON.stringify` does not take a `bigint`. In SQL, `CAST(x AS DOUBLE)` gives a `number`, which is
exact up to 2^53.

A sum of integers can pass 64 bits. A row then still has all of its digits, and `columns()` refuses
the query, as a typed array cannot hold it.

A column of bytes (BLOB) reads as text, and bytes that are not UTF-8 become `U+FFFD`, the
replacement character. The JSON does the same.

The strings of a row share memory with the rows read around it. If you keep a few rows of a large
answer for a long time, copy their strings.

## Options

```js
query(tables, sql, {
  threads: 4, // default: one for each core
  memory: 512 * 1024 * 1024, // bytes; default: a quarter of what the process may use
  signal: AbortSignal.timeout(5000), // stops the query
});
```

- `memory` is for one query. Five queries at once may use five times as much.
- What queries have freed goes back to the system a second after the last one ends.
- Past its memory, a query writes to temporary files. If it cannot, it is refused.
- Integer columns that hold dates can be named:
  `{ hits: { files: 'hits.parquet', types: { EventDate: 'DATE', EventTime: 'TIMESTAMP_S' } } }`.
- A table can be one CSV file, whose name ends in `.csv`. Its columns' types come from samples of
  it, and `types: { Code: 'VARCHAR' }` reads a column as text instead. See
  [how CSV is read](https://github.com/davidgtonge/wcol/blob/main/docs/csv.md).
- For TypeScript, `query<{ RegionID: number; visits: number }>(…)` types the rows.

## Errors

A query that fails throws a `WcolError` with a `code`:

- `WCOL_REFUSED`: WCOL does not support this SQL, or cannot run it in this much memory.
- `WCOL_BAD_INPUT`: a file or column that is not there, a file that is not valid Parquet or CSV, or text that is not SQL, such as a string that never ends.
- `WCOL_RETRYABLE`: the machine failed, such as a full disk, or a file was written to meanwhile.
- `WCOL_CLOSED`: the connection was closed before the query was read.
- `WCOL_BUG`: a fault in WCOL. Please [report it](https://github.com/davidgtonge/wcol/issues).

## Where it runs

Node.js 22.12 or later, on:

- Linux x64 and arm64, with glibc 2.28 or later. Alpine does not have glibc: use an image such as
  `node:24-slim`.
- macOS on Apple silicon.
- Windows x64.

On x64 the CPU needs AVX2: Intel since 2013, AMD since 2015. Electron does not work, as it does not
let an add-on share its memory.

`query` and `connect` read files on local disk. They refuse a name in S3 or at a URL: a server that
takes names from its users would let them send requests from its network, with its credentials. The
`wcol` command in this package
[reads both](https://github.com/davidgtonge/wcol/blob/main/docs/command.md#files-in-s3-and-at-urls).
WCOL does not read from a `Buffer`, and it does not return Arrow yet.

## Licence

MIT. The native packages include the licences of the libraries inside them.
