// What a program in TypeScript may write: checked by `npm run typecheck`, never run.

import { connect, query, WcolError, type Batch, type Row } from '../index.js';

export async function reads(signal: AbortSignal): Promise<number> {
  const tables = { hits: { files: ['a.parquet', 'b.parquet'], types: { EventDate: 'DATE' } } } as const;
  // @ts-expect-error: DATETIME is not a type a column can be read as.
  query({ hits: { files: 'a.parquet', types: { EventDate: 'DATETIME' } } }, 'SELECT 1');

  for await (const row of query(tables, 'SELECT 1', { signal, threads: 2 })) {
    const value: Row[string] | undefined = row.x;
    if (typeof value === 'bigint') return Number(value);
  }

  const given = { params: [1, 2n, 'x', null, true, new Date()] } as const;
  for await (const row of connect(tables).query('SELECT ?', given)) if (row.x) return 1;
  query(tables, 'SELECT $a', { params: { a: 1 } });
  connect({ hits: 's3://bucket/a.parquet' }, { remote: true, threads: 2, concurrency: 4 });
  // @ts-expect-error: it is a connection's.
  query(tables, 'SELECT 1', { concurrency: 4 });
  // @ts-expect-error: a list is not a value.
  query(tables, 'SELECT ?', { params: [[1]] });

  const rows = await query<{ n: number; s: bigint }>({ hits: 'a.parquet' }, 'SELECT 1').all();
  const sum: bigint = rows[0]?.s ?? 0n;

  let total = Number(sum);
  for await (const batch of query({ hits: 'a.parquet' }, 'SELECT 1').columns()) total += added(batch);
  for await (const piece of query(tables, 'SELECT 1').arrow()) total += piece.byteLength;
  return total;
}

function added({ rows, columns: [column] }: Batch): number {
  if (column === undefined) return rows;
  if (column.type === 'int64') return Number(column.values[0]);
  if (column.type === 'timestamp') return column.unit === 'ms' ? 1 : Number(column.values[0]);
  if (column.type === 'text') return column.values[0]?.length ?? 0;
  return rows;
}

export const refused = (error: unknown) =>
  error instanceof WcolError && error.code === 'WCOL_REFUSED';
