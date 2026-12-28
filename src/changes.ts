import { isDeepStrictEqual } from 'node:util';
import { encodeRow } from './binary.js';
import { select, type Row, type TableSchema } from './schema.js';

export type Change<R extends Row> =
  | { snapshotId: number; kind: 'insert'; before: null; after: R }
  | { snapshotId: number; kind: 'update'; before: R; after: R }
  | { snapshotId: number; kind: 'delete'; before: R; after: null };

// The schema fixes each value's type, so a byte string, bigint and map have unambiguous encodings.
function rowId(row: Row): string {
  return JSON.stringify(row, (_, v) => {
    // JSON would otherwise collapse the two floating-point zeros into one group.
    if (Object.is(v, -0)) return '-0';
    if (typeof v === 'bigint') return v.toString();
    if (v instanceof Map) return [...v];
    if (v instanceof Uint8Array) return Buffer.from(v).toString('base64');
    return v;
  });
}

export function* diff<R extends Row>(
  schema: TableSchema, previous: R[], current: R[], snapshotId: number, signal?: AbortSignal,
): Generator<Change<R>> {
  signal?.throwIfAborted();
  const key = select(schema.fields, schema.primaryKeys);
  const id = key.length ? (row: R) => encodeRow(key, row).toString('base64') : rowId;
  const old = new Map<string, R[]>();
  for (const row of previous) {
    const k = id(row);
    const group = old.get(k) ?? [];
    group.push(row);
    old.set(k, group);
  }
  for (const row of current) {
    signal?.throwIfAborted();
    const before = old.get(id(row))?.pop();
    if (!before) yield { snapshotId, kind: 'insert', before: null, after: row };
    else if (!isDeepStrictEqual(before, row)) yield { snapshotId, kind: 'update', before, after: row };
  }
  for (const group of old.values()) {
    for (const before of group) {
      signal?.throwIfAborted();
      yield { snapshotId, kind: 'delete', before, after: null };
    }
  }
}
