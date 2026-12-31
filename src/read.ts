import type { RangeFile } from 'parquet-typescript';
import { avroRows } from './avro.js';
import { binaryFieldReader, bucketFor, decodeRow, keyReader, type KeyId } from './binary.js';
import { check, PaimonError, requireSynchronous, supported, valid } from './errors.js';
import { describe, type DataFile, type Entry, type FileMeta } from './manifest.js';
import { schemaAt } from './metadata.js';
import { parquetRows } from './parquet.js';
import { base, bucketFields, keys, optionFields, parameters, required, select,
  type DataField, type DataType, type Row, type TableSchema } from './schema.js';
import type { Storage } from './storage.js';
import { compare, compareRows, convertValue, copyValue, isColumnRecord, normalize, normalizeRow,
  rowConverter, rowProjector } from './values.js';
import { groupKey, newer, type VersionedRow } from './write.js';

export type Predicate<R extends Row> = Partial<R> | ((row: R) => boolean);
export interface ReadOptions<R extends Row, K extends keyof R & string = keyof R & string> {
  columns?: readonly K[];
  where?: Predicate<R>;
  limit?: number;
  signal?: AbortSignal;
}
export interface Planned {
  entry: Entry;
  file: DataFile;
  source: TableSchema;
}

function equality(fields: DataField[], condition?: Row) {
  if (!condition) return [];
  return select(fields, Object.keys(condition)).map(f => {
    check(typeof f.type === 'string', 'Use a predicate function for nested values');
    const value = condition[f.name];
    check(value !== undefined, 'Undefined filter value for ' + f.name);
    return { field: f, value: value === null ? null : normalize(f.type, value, f.name) };
  });
}

// Hash in the source bucket order, using the current names for renamed fields.
function bucketHash(source: TableSchema, available: DataField[]) {
  const count = Number(source.options.bucket);
  if (!(count > 1) || (source.options['bucket-function.type'] ?? 'default') !== 'default') { return; }
  const fields: DataField[] = [];
  for (const old of bucketFields(source)) {
    const field = available.find(f => f.id === old.id);
    if (!field || field.type !== old.type) { return; }
    fields.push(field);
  }
  if (!fields.length) { return; }
  return (row: Row) => bucketFor(fields, row, count);
}

// A restored file can have intact rows and conflicting column statistics.
// Keep the other columns available for pruning and read this one from data.
function statisticsFor(fields: DataField[], file: FileMeta, keyed: boolean) {
  const stats = keyed ? file._KEY_STATS : file._VALUE_STATS;
  const counts = stats?._NULL_COUNTS;
  if ((!keyed && file._VALUE_STATS_COLS) || counts?.length !== fields.length) return;
  let min: ReturnType<typeof binaryFieldReader> | undefined;
  let max: ReturnType<typeof binaryFieldReader> | undefined;
  return (i: number) => {
    const { type } = fields[i]!;
    const nulls = counts[i];
    if (nulls != null && (nulls < 0n || nulls > file._ROW_COUNT || (nulls > 0n && required(type)))) return;
    try {
      min ??= binaryFieldReader(fields, stats._MIN_VALUES);
      max ??= binaryFieldReader(fields, stats._MAX_VALUES);
      const lower = min(i);
      const upper = max(i);
      if (nulls === file._ROW_COUNT && (lower != null || upper != null)) return;
      if (lower != null && upper != null && compare(type, lower, upper) > 0) return;
      return { lower, upper, nulls };
    } catch (error) {
      // Optional statistics have their own BinaryRows. Required partition,
      // key and record metadata are checked independently.
      if (error instanceof PaimonError && error.code === 'CORRUPT_DATA') return;
      throw error;
    }
  };
}

function inRange(type: DataType, value: unknown, lower: unknown, upper: unknown) {
  return (lower == null || compare(type, lower, value) <= 0) &&
    (upper == null || compare(type, upper, value) >= 0);
}

// A missed tombstone can resurrect an older row. The first and last keys
// are actual rows, so each component must fit its own bounds before pruning.
function fitsKeys(fields: DataField[], file: FileMeta, i: number, lower: unknown, upper: unknown) {
  const fits = (value: unknown) => value != null && inRange(fields[i]!.type, value, lower, upper);
  return fits(binaryFieldReader(fields, file._MIN_KEY)(i)) && fits(binaryFieldReader(fields, file._MAX_KEY)(i));
}

// Resolve predicate columns by ID once per source schema, across all its files.
function fileFilter(schema: TableSchema, source: TableSchema, equals: ReturnType<typeof equality>) {
  const keyed = schema.primaryKeys.length > 0;
  const fields = keyed ? keys(source) : source.fields;
  // A non-key predicate must run after merging, or an older value can resurface.
  const tests = equals.filter(({ field }) => !keyed || schema.primaryKeys.includes(field.name))
    .map(({ field, value }) => ({ field, value, index: fields.findIndex(f => f.id === field.id) }));
  const count = Number(source.options.bucket);
  const hash = bucketHash(source, equals.map(e => e.field));
  const bucket = hash?.(Object.fromEntries(equals.map(e => [e.field.name, e.value])));
  return ({ file, entry }: Planned) => {
    // Each file carries its original bucket count. Fall back to statistics for mixed layouts.
    if (bucket !== undefined && file.totalBuckets === count && file.bucket < count && bucket !== file.bucket) { return false; }
    const metadata = entry._FILE;
    let stats: ReturnType<typeof statisticsFor>;
    for (const { field, value, index: i } of tests) {
      if (Object.hasOwn(file.partition, field.name)) {
        if (compare(field.type, file.partition[field.name], value)) return false;
        continue;
      }
      if (i < 0) {
        if (value !== null) return false;
        continue;
      }
      stats ??= statisticsFor(fields, metadata, keyed);
      const bounds = stats?.(i);
      if (!bounds) continue;
      if (value === null) {
        if (bounds.nulls === 0n) return false;
        continue;
      }
      if (bounds.nulls === metadata._ROW_COUNT) return false;
      const old = fields[i]!;
      const lower = convertValue(old.type, field.type, bounds.lower);
      const upper = convertValue(old.type, field.type, bounds.upper);
      if (inRange(field.type, value, lower, upper)) { continue; }
      if (keyed && !fitsKeys(fields, metadata, i, bounds.lower, bounds.upper)) { continue; }
      return false;
    }
    return true;
  };
}

interface Requests {
  positions: Map<KeyId, number>;
  keys: Row[];
  selectors: Map<TableSchema, (plan: Planned) => boolean>;
}

// Each key lies between the tuples of column minima and maxima. Searching
// tuples keeps (tenant, id) together when several tenants share a bucket.
function batchRanges(fields: DataField[], order: DataField[], requests: Row[]) {
  let sorted: Row[] | undefined;
  return ({ entry }: Planned) => {
    const file = entry._FILE;
    const stats = statisticsFor(fields, file, true);
    if (!stats) { return true; }
    const lower: Row = Object.create(null);
    const upper: Row = Object.create(null);
    // The full sort order is also valid for any leading columns we can trust.
    const prefix: DataField[] = [];
    for (const [i, field] of order.entries()) {
      const bounds = stats(i);
      if (bounds?.lower == null || bounds.upper == null) { break; }
      if (!fitsKeys(fields, file, i, bounds.lower, bounds.upper)) { break; }
      lower[field.name] = convertValue(fields[i]!.type, field.type, bounds.lower);
      upper[field.name] = convertValue(fields[i]!.type, field.type, bounds.upper);
      prefix.push(field);
    }
    if (!prefix.length) { return true; }
    // Find the first request at or above the lower bound. Keep request order
    // separate from the sorted view, which is shared by all files in the bucket.
    sorted ??= requests.toSorted((a, b) => compareRows(order, a, b));
    let lo = 0, hi = sorted.length;
    while (lo < hi) {
      const mid = Math.floor((lo + hi) / 2);
      if (compareRows(prefix, sorted[mid]!, lower) < 0) { lo = mid + 1; }
      else { hi = mid; }
    }
    return lo < sorted.length && compareRows(prefix, sorted[lo]!, upper) <= 0;
  };
}

function bucketRanges(primary: DataField[], source: TableSchema, fields: DataField[], requests: Row[]) {
  const order: DataField[] = [];
  for (const old of fields) {
    const field = primary.find(f => f.id === old.id);
    if (!field) { return () => true; }
    order.push(field);
  }
  const hash = bucketHash(source, primary);
  if (!hash) { return batchRanges(fields, order, requests); }
  const count = Number(source.options.bucket);
  const selectors = new Map<number, ReturnType<typeof batchRanges>>();
  for (const [bucket, group] of Map.groupBy(requests, hash)) {
    selectors.set(bucket, batchRanges(fields, order, group));
  }
  return (plan: Planned) => {
    const { bucket, totalBuckets } = plan.file;
    if (totalBuckets !== count || bucket >= count) { return true; }
    return selectors.get(bucket)?.(plan) ?? false;
  };
}

function batchSelector(schema: TableSchema, source: TableSchema, primary: DataField[], group: Requests) {
  const fields = keys(source);
  // For a few composite keys, test the exact combinations of columns.
  if (group.keys.length === 1 || (fields.length > 1 && group.keys.length <= 8)) {
    const conditions = (row: Row) => primary.map(field => ({ field, value: row[field.name] }));
    const selectors = group.keys.map(row => fileFilter(schema, source, conditions(row)));
    return (plan: Planned) => selectors.some(test => test(plan));
  }
  // Dense batches often need every file. A hit on the first key proves we
  // can keep that file without hashing or sorting the whole request list.
  const idOf = keyReader(fields);
  let matches: ReturnType<typeof bucketRanges> | undefined;
  return (plan: Planned) => {
    if (!matches && group.positions.has(idOf(decodeRow(fields, plan.entry._FILE._MIN_KEY)))) { return true; }
    matches ??= bucketRanges(primary, source, fields, group.keys);
    return matches(plan);
  };
}

export function keyBatch(schema: TableSchema, input: Iterable<Row>, signal?: AbortSignal) {
  check(schema.primaryKeys.length, 'Batch lookup requires a primary key');
  check(input && typeof input !== 'string' && typeof input[Symbol.iterator] === 'function', 'Expected a list of keys');
  const primary = select(schema.fields, schema.primaryKeys);
  const partition = select(schema.fields, schema.partitionKeys);
  const partitionOf = partition.length ? keyReader(partition) : () => '';
  const idOf = keyReader(keys(schema));
  const groups = new Map<KeyId, Requests>();
  let size = 0;
  for (const key of input) {
    signal?.throwIfAborted();
    // Capture before the next pull, including byte ranges in a reused key.
    const row = normalizeRow(primary, key, 'key.');
    const part = partitionOf(row);
    let group = groups.get(part);
    if (!group) {
      group = { positions: new Map(), keys: [], selectors: new Map() };
      groups.set(part, group);
    }
    const id = idOf(row);
    if (!group.positions.has(id)) {
      group.positions.set(id, size++);
      group.keys.push(row);
    }
  }
  signal?.throwIfAborted();
  return {
    size,
    positions: (row: Row) => groups.get(partitionOf(row))!.positions,
    position: (row: Row) => groups.get(partitionOf(row))?.positions.get(idOf(row)),
    possible: (plan: Planned) => {
      const group = groups.get(partitionOf(plan.file.partition));
      if (!group) return false;
      let selector = group.selectors.get(plan.source);
      if (!selector) {
        selector = batchSelector(schema, plan.source, primary, group);
        group.selectors.set(plan.source, selector);
      }
      return selector(plan);
    },
  };
}

export function query<R extends Row>(schema: TableSchema, options: ReadOptions<R>) {
  const { signal, limit, where } = options;
  signal?.throwIfAborted();
  const columns = options.columns?.slice();
  check(limit === undefined || (Number.isSafeInteger(limit) && limit >= 0), 'Expected a nonnegative limit');
  const output = columns ? select(schema.fields, columns) : schema.fields;
  check(where === undefined || typeof where === 'function' || isColumnRecord(where),
    'Expected a plain filter object or function');
  const equals = equality(schema.fields, typeof where === 'function' ? undefined : where);
  const filters = new Map<TableSchema, ReturnType<typeof fileFilter>>();
  const needed = columns && typeof where !== 'function' ? new Set([
    ...columns, ...equals.map(e => e.field.name), ...schema.primaryKeys,
    ...optionFields(schema, 'sequence.field').map(f => f.name),
  ]) : undefined;
  return {
    project: rowProjector(output, columns), limit, signal,
    partitionOnly: typeof where !== 'function' && equals.every(({ field }) => schema.partitionKeys.includes(field.name)),
    earlyFilters: schema.primaryKeys.length ? equals.filter(({ field }) => schema.primaryKeys.includes(field.name)
      && !schema.partitionKeys.includes(field.name)) : equals,
    fields: needed ? schema.fields.filter(f => needed.has(f.name)) : schema.fields,
    test: (row: Row) => {
      if (typeof where === 'function') {
        const result = where(copyValue(row) as R);
        requireSynchronous(result, 'A predicate');
        check(typeof result === 'boolean', 'A predicate must return a boolean');
        return result;
      }
      return equals.every(({ field, value }) => compare(field.type, row[field.name], value) === 0);
    },
    possible: (p: Planned) => {
      if (!equals.length) return true;
      let filter = filters.get(p.source);
      if (!filter) {
        filter = fileFilter(schema, p.source, equals);
        filters.set(p.source, filter);
      }
      return filter(p);
    },
  };
}

export async function planFiles(io: Storage, schema: TableSchema, entries: Entry[],
  schemas = new Map([[schema.id, schema]])) {
  const plans: Planned[] = [];
  for (const entry of entries) {
    const file = describe(schema, entry);
    let source = schemas.get(file.schemaId);
    if (!source) {
      source = await schemaAt(io, file.schemaId);
      schemas.set(file.schemaId, source);
    }
    plans.push({ entry, file, source });
  }
  return plans;
}

async function ranges(io: Storage, file: DataFile): Promise<RangeFile> {
  if (io.readRange) return { size: file.size, read: (start, len) => io.readRange!(file.path, start, len) };
  const bytes = await io.read(file.path);
  valid(bytes.length === file.size, 'Unexpected file size for ' + file.path);
  return { size: bytes.length, async read(start, len) { return bytes.subarray(start, start + len); } };
}

type EarlyFilters = ReturnType<typeof equality>;

async function* physical(io: Storage, plan: Planned, fields: DataField[], signal?: AbortSignal,
  earlyFilters?: EarlyFilters) {
  signal?.throwIfAborted();
  const { source, file } = plan;
  const keyed = source.primaryKeys.length > 0;
  const avro = file.path.endsWith('.avro');
  supported(avro || file.path.endsWith('.parquet'), 'Unsupported data file ' + file.path);
  const ids = new Set(fields.map(f => f.id));
  const selected = source.fields.filter(f => ids.has(f.id));
  const columns = selected.map(f => f.name);
  if (keyed) columns.push('_SEQUENCE_NUMBER', '_VALUE_KIND');
  const thin = keyed && source.options['data-file.thin-mode'] === 'true';
  const thinKeys = thin ? keys(source) : [];
  const convert = rowConverter(source.fields, fields);
  // Append scans can test all scalar equalities. Keyed scans can only test
  // stable keys before version selection. Widened values and physical INT96
  // bytes need conversion before comparison.
  const early = earlyFilters?.flatMap(({ field, value }) => {
    const old = source.fields.find(o => o.id === field.id);
    if (base(field.type).startsWith('TIMESTAMP(') && parameters(field.type)[0]! > 6) return [];
    return old?.type === field.type ? [{ field: old, value }] : [];
  });
  let seen = 0;
  const input = await ranges(io, file);
  const rows: AsyncIterable<Row> = avro ? avroRows(input, selected, signal)
    : await parquetRows(input, source, selected, columns, thin, signal);
  for await (const data of rows) {
    seen++;
    if (thin) {
      for (const f of thinKeys) data[f.name] ??= data['_KEY_' + f.name];
      for (const f of source.partitionKeys) data[f] ??= file.partition[f];
    }
    const sequence = keyed ? data._SEQUENCE_NUMBER : 0n;
    const kind = keyed ? data._VALUE_KIND : 0;
    valid(typeof sequence === 'bigint' && typeof kind === 'number' && [0, 1, 2, 3].includes(kind),
      'Invalid primary-key metadata in ' + file.path);
    if (early?.length && early.some(({ field, value }) =>
      data[field.name] != null && compare(field.type, data[field.name], value) !== 0)) continue;
    yield { row: convert(data), sequence, kind };
  }
  valid(seen === file.rowCount, 'Unexpected row count in ' + file.path);
}

// Nanoseconds have a narrower date range than microseconds. Check the live
// files before publishing a schema that would make an existing value unreadable.
export async function checkTimestampRange(io: Storage, before: TableSchema, after: TableSchema,
  plans: () => Promise<Planned[]>) {
  const widened = after.fields.filter(f => {
    if (!base(f.type).startsWith('TIMESTAMP(') || parameters(f.type)[0]! <= 6) return false;
    const old = before.fields.find(o => o.id === f.id);
    return old && parameters(old.type)[0]! <= 6;
  });
  if (!widened.length) return;
  for (const plan of await plans()) {
    const fields = plan.source.fields;
    const meta = plan.entry._FILE;
    const stats = statisticsFor(fields, meta, false);
    const scan: DataField[] = [];
    for (const field of widened) {
      const i = fields.findIndex(f => f.id === field.id);
      if (i < 0) continue;
      const bounds = stats?.(i);
      if (bounds?.nulls === meta._ROW_COUNT) continue;
      if (bounds?.lower != null && bounds.upper != null) {
        convertValue(fields[i]!.type, field.type, bounds.lower, field.name);
        convertValue(fields[i]!.type, field.type, bounds.upper, field.name);
        continue;
      }
      scan.push(field);
    }
    // A Java table can store partial statistics. Project only unchecked fields.
    if (scan.length) for await (const _ of physical(io, plan, scan)) { /* conversion checks the range */ }
  }
}

export async function* merged(io: Storage, schema: TableSchema, plans: Planned[], fields: DataField[],
  signal?: AbortSignal, earlyFilters?: EarlyFilters, batch?: ReturnType<typeof keyBatch>) {
  if (!schema.primaryKeys.length) {
    for (const plan of plans) yield* physical(io, plan, fields, signal, earlyFilters);
    return;
  }
  const keyOf = keyReader(keys(schema));
  const wins = newer(schema);
  const groups = new Map<string, Planned[]>();
  for (const plan of plans) {
    const id = groupKey(plan.entry._PARTITION, plan.file.bucket);
    const group = groups.get(id) ?? [];
    group.push(plan);
    groups.set(id, group);
  }
  for (const group of groups.values()) {
    const wanted = batch?.positions(group[0]!.file.partition);
    const latest = new Map<KeyId, VersionedRow>();
    for (const plan of group) {
      for await (const current of physical(io, plan, fields, signal, earlyFilters)) {
        const id = keyOf(current.row);
        if (wanted && !wanted.has(id)) continue;
        const previous = latest.get(id);
        if (!previous || wins(current, previous)) latest.set(id, current);
      }
    }
    yield* latest.values();
  }
}

export async function* scan<R extends Row, K extends keyof R & string>(
  io: Storage, schema: TableSchema, plans: Planned[], q: ReturnType<typeof query<R>>,
): AsyncGenerator<Pick<R, K>> {
  const { project, limit, signal } = q;
  signal?.throwIfAborted();
  if (limit === 0) return;
  let count = 0;
  for await (const { row, kind } of merged(io, schema, plans.filter(q.possible), q.fields, signal, q.earlyFilters)) {
    signal?.throwIfAborted();
    if (kind % 2 || !q.test(row)) continue;
    signal?.throwIfAborted();
    yield project(row) as Pick<R, K>;
    if (++count === limit) return;
  }
}
