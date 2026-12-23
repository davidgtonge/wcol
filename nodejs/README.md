# wcol

SQL over Parquet and CSV files on disk, inside Node.js. The [WCOL](https://wcol.dev) engine is
written in Rust and runs on every core of your machine, in the same process as your code. There is
no server and no database file.

```sh
npm install wcol
```

```js
import { query } from 'wcol';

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
npx wcol visits.parquet 'SELECT COUNT(*) FROM visits' --table visits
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
- A table has at most 128 files. Each is read on its own, so more files need more memory.
- Integer columns that hold dates can be named:
  `{ hits: { files: 'hits.parquet', types: { EventDate: 'DATE', EventTime: 'TIMESTAMP_S' } } }`.
- A table can be one CSV file, whose name ends in `.csv`. Its columns' types come from samples of
  it, and `types: { Code: 'VARCHAR' }` reads a column as text instead. See
  [how CSV is read](https://github.com/davidgtonge/wcol/blob/main/docs/csv.md).
- For TypeScript, `query<{ RegionID: number; visits: number }>(…)` types the rows.

## Errors

A query that fails throws a `WcolError` with a `code`:

- `WCOL_REFUSED`: WCOL does not support this SQL, or cannot run it in this much memory.
- `WCOL_BAD_INPUT`: a file or column that is not there, or a file that is not valid Parquet or CSV.
- `WCOL_RETRYABLE`: the machine failed, such as a full disk.
- `WCOL_BUG`: a fault in WCOL. Please [report it](https://github.com/davidgtonge/wcol/issues).

## Where it runs

Node.js 22.12 or later, on:

- Linux x64 and arm64, with glibc 2.28 or later. Alpine does not have glibc: use an image such as
  `node:24-slim`.
- macOS on Apple silicon.
- Windows x64.

On x64 the CPU needs AVX2: Intel since 2013, AMD since 2015. Electron does not work, as it does not
let an add-on share its memory.

It reads files on local disk. It does not read over HTTP or from a `Buffer`, and it does not return
Arrow yet.

## Licence

MIT. The native packages include the licences of the libraries inside them.
