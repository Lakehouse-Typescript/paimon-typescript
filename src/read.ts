import { streamParquet, type RangeFile } from 'parquet-typescript';
import { avroRows } from './avro.js';
import { bucketFor, decodeRow, encodeRow } from './binary.js';
import { check, requireSynchronous, supported, valid } from './errors.js';
import { describe, type DataFile, type Entry } from './manifest.js';
import { schemaAt } from './metadata.js';
import { bucketFields, keys, optionFields, select, type DataField, type Row, type TableSchema } from './schema.js';
import type { Storage } from './storage.js';
import { compare, convertValue, copyValue, evolve, isColumnRecord, normalize, project } from './values.js';
import { groupKey, newer, type VersionedRow } from './write.js';

export type Predicate<R extends Row> = Partial<R> | ((row: R) => boolean);
export interface ReadOptions<R extends Row, K extends keyof R & string = keyof R & string> {
  columns?: readonly K[];
  where?: Predicate<R>;
  limit?: number;
  signal?: AbortSignal;
}
interface Planned {
  entry: Entry;
  file: DataFile;
  source: TableSchema;
}

function equality(fields: DataField[], condition?: Row) {
  if (!condition) return [];
  return select(fields, Object.keys(condition)).map(f => {
    check(typeof f.type === 'string', 'Use a predicate function for nested values');
    check(condition[f.name] !== undefined, 'Undefined filter value for ' + f.name);
    return { field: f, value: condition[f.name] === null ? null : normalize(f.type, condition[f.name], f.name) };
  });
}

function lookupBucket(source: TableSchema, equals: ReturnType<typeof equality>): number | null {
  if ((source.options['bucket-function.type'] ?? 'default') !== 'default') return null;
  const fields = bucketFields(source);
  if (!fields.length) return null;
  const row: Row = Object.create(null);
  for (const field of fields) {
    const condition = equals.find(e => e.field.id === field.id);
    if (!condition || condition.field.type !== field.type) return null;
    row[field.name] = condition.value;
  }
  return bucketFor(fields, row, Number(source.options.bucket));
}

function possible(schema: TableSchema, plan: Planned, equals: ReturnType<typeof equality>): boolean {
  const { file, entry, source } = plan;
  const metadata = entry._FILE;
  const keyed = schema.primaryKeys.length > 0;
  const fields = keyed ? keys(source) : source.fields;
  const stats = keyed ? metadata._KEY_STATS : metadata._VALUE_STATS;
  let min: Row | undefined;
  let max: Row | undefined;
  for (const { field, value } of equals) {
    if (Object.hasOwn(file.partition, field.name)) {
      if (compare(field.type, file.partition[field.name], value)) return false;
      continue;
    }
    // A non-key predicate must run after merging, or an older value can resurface.
    if (keyed && !schema.primaryKeys.includes(field.name)) continue;
    const i = fields.findIndex(f => f.id === field.id);
    if (i < 0) {
      if (value !== null) return false;
      continue;
    }
    if (!stats || (!keyed && metadata._VALUE_STATS_COLS) || stats._NULL_COUNTS?.length !== fields.length) continue;
    const nulls = stats._NULL_COUNTS[i];
    if (value === null) {
      if (nulls === 0n) return false;
      continue;
    }
    if (nulls === metadata._ROW_COUNT) return false;
    const old = fields[i]!;
    min ??= decodeRow(fields, stats._MIN_VALUES);
    max ??= decodeRow(fields, stats._MAX_VALUES);
    const lower = convertValue(old.type, field.type, min[old.name]);
    const upper = convertValue(old.type, field.type, max[old.name]);
    if ((lower != null && compare(field.type, lower, value) > 0) ||
        (upper != null && compare(field.type, upper, value) < 0)) return false;
  }
  return true;
}

export function query<R extends Row>(schema: TableSchema, options: ReadOptions<R>) {
  const { columns, limit, where } = options;
  check(limit === undefined || (Number.isSafeInteger(limit) && limit >= 0), 'Expected a nonnegative limit');
  if (columns) select(schema.fields, columns);
  check(where === undefined || typeof where === 'function' || isColumnRecord(where),
    'Expected a plain filter object or function');
  const equals = equality(schema.fields, typeof where === 'function' ? undefined : where);
  const buckets = new Map<TableSchema, number | null>();
  const needed = columns && typeof where !== 'function' ? new Set([
    ...columns, ...equals.map(e => e.field.name), ...schema.primaryKeys,
    ...optionFields(schema, 'sequence.field').map(f => f.name),
  ]) : undefined;
  return {
    fields: needed ? schema.fields.filter(f => needed.has(f.name)) : schema.fields,
    test: (row: Row) => {
      if (typeof where === 'function') {
        const result = where(row as R);
        requireSynchronous(result, 'A predicate');
        check(typeof result === 'boolean', 'A predicate must return a boolean');
        return result;
      }
      return equals.every(({ field, value }) => compare(field.type, row[field.name], value) === 0);
    },
    possible: (p: Planned) => {
      if (!equals.length) return true;
      // Each file carries its original bucket count. Fall back to statistics for mixed layouts.
      const { file, source } = p;
      if (file.totalBuckets > 1 && file.totalBuckets === Number(source.options.bucket) && file.bucket < file.totalBuckets) {
        let bucket = buckets.get(source);
        if (bucket === undefined) {
          bucket = lookupBucket(source, equals);
          buckets.set(source, bucket);
        }
        if (bucket !== null && bucket !== file.bucket) return false;
      }
      return possible(schema, p, equals);
    },
  };
}

export async function planFiles(io: Storage, schema: TableSchema, entries: Entry[], filter: (p: Planned) => boolean) {
  const schemas = new Map([[schema.id, schema]]);
  const plans: Planned[] = [];
  for (const entry of entries) {
    const file = describe(schema, entry);
    let source = schemas.get(file.schemaId);
    if (!source) {
      source = await schemaAt(io, file.schemaId);
      schemas.set(file.schemaId, source);
    }
    const plan = { entry, file, source };
    if (filter(plan)) plans.push(plan);
  }
  return plans;
}

async function ranges(io: Storage, file: DataFile): Promise<RangeFile> {
  if (io.readRange) return { size: file.size, read: (start, len) => io.readRange!(file.path, start, len) };
  const bytes = await io.read(file.path);
  valid(bytes.length === file.size, 'Unexpected file size for ' + file.path);
  return { size: bytes.length, async read(start, len) { return bytes.subarray(start, start + len); } };
}

async function* physical(io: Storage, plan: Planned, fields: DataField[], signal?: AbortSignal) {
  signal?.throwIfAborted();
  const { source, file } = plan;
  const keyed = source.primaryKeys.length > 0;
  const avro = file.path.endsWith('.avro');
  supported(avro || file.path.endsWith('.parquet'), 'Unsupported data file ' + file.path);
  const selected = source.fields.filter(f => fields.some(t => t.id === f.id));
  const columns = selected.map(f => f.name);
  if (keyed) columns.push('_SEQUENCE_NUMBER', '_VALUE_KIND');
  const thin = keyed && source.options['data-file.thin-mode'] === 'true';
  if (!columns.length) columns.push(source.fields[0]!.name);
  let seen = 0;
  const input = await ranges(io, file);
  const rows: AsyncIterable<Row> = avro ? avroRows(input, selected, signal)
    : streamParquet(input, { ...(!thin && { columns }), ...(signal && { signal }) });
  for await (const data of rows) {
    seen++;
    if (thin) {
      for (const f of keys(source)) data[f.name] ??= data['_KEY_' + f.name];
      for (const f of source.partitionKeys) data[f] ??= file.partition[f];
    }
    const sequence = keyed ? data._SEQUENCE_NUMBER : 0n;
    const kind = keyed ? data._VALUE_KIND : 0;
    valid(typeof sequence === 'bigint' && typeof kind === 'number' && [0, 1, 2, 3].includes(kind),
      'Invalid primary-key metadata in ' + file.path);
    yield { row: evolve(source.fields, fields, data), sequence, kind };
  }
  valid(seen === file.rowCount, 'Unexpected row count in ' + file.path);
}

export async function* merged(io: Storage, schema: TableSchema, plans: Planned[], fields: DataField[], signal?: AbortSignal) {
  if (!schema.primaryKeys.length) {
    for (const plan of plans) yield* physical(io, plan, fields, signal);
    return;
  }
  const key = keys(schema);
  const wins = newer(schema);
  const groups = new Map<string, Planned[]>();
  for (const plan of plans) {
    const id = groupKey(plan.entry._PARTITION, plan.file.bucket);
    const group = groups.get(id) ?? [];
    group.push(plan);
    groups.set(id, group);
  }
  for (const group of groups.values()) {
    const latest = new Map<string, VersionedRow>();
    for (const plan of group) {
      for await (const current of physical(io, plan, fields, signal)) {
        const id = encodeRow(key, current.row).toString('base64');
        const previous = latest.get(id);
        if (!previous || wins(current, previous)) latest.set(id, current);
      }
    }
    yield* latest.values();
  }
}

export async function* scan<R extends Row, K extends keyof R & string>(
  io: Storage, schema: TableSchema, entries: Entry[], options: ReadOptions<R, K>,
): AsyncGenerator<Pick<R, K>> {
  const q = query(schema, options);
  const callback = typeof options.where === 'function';
  if (options.limit === 0) return;
  const plans = await planFiles(io, schema, entries, q.possible);
  let count = 0;
  for await (const { row, kind } of merged(io, schema, plans, q.fields, options.signal)) {
    options.signal?.throwIfAborted();
    if (kind % 2 || !q.test(callback ? copyValue(row) as Row : row)) continue;
    options.signal?.throwIfAborted();
    yield (options.columns ? project(row, options.columns) : row) as Pick<R, K>;
    if (++count === options.limit) return;
  }
}
