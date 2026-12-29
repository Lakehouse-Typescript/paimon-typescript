import { randomUUID } from 'node:crypto';
import { avroData } from './avro.js';
import { writeParquet } from 'parquet-typescript';
import { bucketFor, encodeRow, stats } from './binary.js';
import { check, supported } from './errors.js';
import { bucketPath, writeLists, type Entry, type Inventory } from './manifest.js';
import { ids, json, snapshotAt, type Snapshot } from './metadata.js';
import { bucketFields, keys, optionFields, parquetField, select, validateSchema, type DataField, type Row, type TableSchema } from './schema.js';
import { component, createFile, type Storage } from './storage.js';
import { compareRows, isColumnRecord } from './values.js';

export interface WriteOptions {
  properties?: Record<string, string>;
  maxRowsPerFile?: number;
  signal?: AbortSignal;
}

// A checkpoint belongs to the submitted batch. Only its cancellation signal stays live.
export function captureWriteOptions({ signal, maxRowsPerFile = 100000, properties }: WriteOptions) {
  signal?.throwIfAborted();
  check(Number.isSafeInteger(maxRowsPerFile) && maxRowsPerFile > 0, 'maxRowsPerFile must be a positive integer');
  check(properties === undefined || isColumnRecord(properties), 'Expected string properties');
  const metadata = properties && { ...properties };
  check(!metadata || Object.values(metadata).every(x => typeof x === 'string'), 'Expected string properties');
  return { signal, maxRowsPerFile, properties: metadata };
}
export type CapturedWriteOptions = ReturnType<typeof captureWriteOptions>;

export interface Mutation { row: Row; kind: number }
export type Removal = Entry[] | 'all' | 'partitions';
export interface VersionedRow extends Mutation { sequence: bigint }

export function newer(schema: TableSchema) {
  const fields = optionFields(schema, 'sequence.field');
  const direction = schema.options['sequence.field.sort-order']?.toLowerCase() === 'descending' ? -1 : 1;
  return (a: VersionedRow, b: VersionedRow) => {
    const order = compareRows(fields, a.row, b.row) * direction;
    if (order) return order > 0;
    if (a.sequence !== b.sequence) return a.sequence > b.sequence;
    return a.kind % 2 <= b.kind % 2;
  };
}

export function groupKey(partition: Uint8Array, bucket: number) {
  return Buffer.from(partition).toString('base64') + ':' + bucket;
}

interface Group {
  partition: Buffer;
  bucket: number;
  rows: VersionedRow[];
  keyed: Map<string, VersionedRow>;
  sequence: bigint;
}

function groupRows(schema: TableSchema, previous: Inventory, mutations: Mutation[]) {
  const key = keys(schema);
  const partitions = select(schema.fields, schema.partitionKeys);
  const bucketKeys = bucketFields(schema, key);
  const count = Number(schema.options.bucket ?? -1);
  const after = newer(schema);
  const groups = new Map<string, Group>();
  const next = new Map<string, bigint>();
  for (const e of previous.files) {
    const id = groupKey(e._PARTITION, e._BUCKET);
    const n = e._FILE._MAX_SEQUENCE_NUMBER + 1n;
    if (n > (next.get(id) ?? 0n)) next.set(id, n);
  }
  for (const mutation of mutations) {
    const row = mutation.row;
    const partition = encodeRow(partitions, row);
    const bucket = bucketFor(bucketKeys, row, count);
    const id = groupKey(partition, bucket);
    let group = groups.get(id);
    if (!group) {
      group = { partition, bucket, rows: [], keyed: new Map(), sequence: next.get(id) ?? 0n };
      groups.set(id, group);
    }
    const record = { row, kind: mutation.kind, sequence: group.sequence++ };
    check(record.sequence <= 9223372036854775807n, 'Sequence overflow');
    if (key.length) {
      const name = encodeRow(key, row).toString('base64');
      const old = group.keyed.get(name);
      if (!old || after(record, old)) group.keyed.set(name, record);
    } else group.rows.push(record);
  }
  if (key.length) {
    for (const group of groups.values()) {
      group.rows = [...group.keyed.values()].sort((a, b) => compareRows(key, a.row, b.row));
      group.keyed.clear();
    }
  }
  return groups;
}

async function writeData(io: Storage, schema: TableSchema, group: Group, records: VersionedRow[], compact: boolean): Promise<Entry> {
  const key = keys(schema);
  const rows = records.map(r => r.row);
  const fields: DataField[] = [...schema.fields];
  const prefix = schema.options['data-file.thin-mode'] === 'true' ? [] : key;
  if (key.length) {
    fields.unshift(...prefix.map(f => ({ ...f, name: '_KEY_' + f.name })),
      { id: 2147483646, name: '_SEQUENCE_NUMBER', type: 'BIGINT NOT NULL' },
      { id: 2147483645, name: '_VALUE_KIND', type: 'TINYINT NOT NULL' });
  }
  const data = key.length ? records.map(({ row, sequence, kind }) => ({
    ...Object.fromEntries(prefix.map(f => ['_KEY_' + f.name, row[f.name]])),
    _SEQUENCE_NUMBER: sequence, _VALUE_KIND: kind, ...row,
  })) : rows;
  const format = (schema.options['file.format'] ?? 'parquet').toLowerCase();
  const name = component((schema.options['data-file.prefix'] ?? 'data-') + randomUUID() + '-0.' + format);
  const bytes = format === 'avro' ? avroData(fields, data)
    : writeParquet(fields.map(parquetField), data, { compression: 'zstd', pageVersion: 'v1' });
  await createFile(io, bucketPath(schema, rows[0]!, group.bucket) + '/' + name, bytes);
  const sequences = records.map(r => r.sequence);
  return {
    _VERSION: 2, _KIND: 0, _PARTITION: group.partition, _BUCKET: group.bucket,
    _TOTAL_BUCKETS: Number(schema.options.bucket ?? -1),
    _FILE: {
      _FILE_NAME: name, _FILE_SIZE: BigInt(bytes.length), _ROW_COUNT: BigInt(records.length),
      _MIN_KEY: encodeRow(key, rows[0]!), _MAX_KEY: encodeRow(key, rows.at(-1)!),
      _KEY_STATS: stats(key, rows), _VALUE_STATS: stats(schema.fields, rows),
      _MIN_SEQUENCE_NUMBER: sequences.reduce((a, b) => a < b ? a : b),
      _MAX_SEQUENCE_NUMBER: sequences.reduce((a, b) => a > b ? a : b),
      _SCHEMA_ID: BigInt(schema.id), _LEVEL: 0, _EXTRA_FILES: [], _CREATION_TIME: BigInt(Date.now()),
      _DELETE_ROW_COUNT: BigInt(records.filter(r => r.kind % 2 === 1).length),
      _EMBEDDED_FILE_INDEX: null, _FILE_SOURCE: compact ? 1 : 0, _VALUE_STATS_COLS: null,
      _EXTERNAL_PATH: null, _FIRST_ROW_ID: null, _WRITE_COLS: null, _WRITE_COLS_SEQUENCES: null,
    },
  };
}

export async function assertCurrent(io: Storage, schema: TableSchema, snap?: Snapshot) {
  const [schemas, snapshots] = await Promise.all([ids(io, 'schema'), ids(io, 'snapshot')]);
  const message = 'The table changed. Refresh before writing.';
  check(schemas.at(-1) === schema.id && snapshots.at(-1) === snap?.id, message, 'CONFLICT');
  if (snap) {
    const current = await snapshotAt(io, snap.id);
    check(current.uuid === snap.uuid && current.deltaManifestList === snap.deltaManifestList, message, 'CONFLICT');
  }
}

export async function commit(
  io: Storage, schema: TableSchema, snap: Snapshot | undefined, previous: Inventory,
  mutations: Mutation[], remove: Removal, kind: Snapshot['commitKind'], options: CapturedWriteOptions,
): Promise<Snapshot | undefined> {
  validateSchema(schema, true);
  supported(!snap?.indexManifest, 'Writing a table with an index manifest requires index maintenance');
  const cap = options.maxRowsPerFile;
  options.signal?.throwIfAborted();
  await assertCurrent(io, schema, snap);
  if (remove === 'all') remove = previous.files;
  if (!mutations.length && (remove === 'partitions' || !remove.length)) return snap;
  const groups = groupRows(schema, previous, mutations);
  if (remove === 'partitions') {
    // Replace exactly the partitions for which we will write data, across all buckets.
    const partitions = new Set(Array.from(groups.values(), group => group.partition.toString('base64')));
    remove = previous.files.filter(e => partitions.has(Buffer.from(e._PARTITION).toString('base64')));
  }
  const changes = remove.map(e => ({ ...e, _KIND: 1 }));
  for (const group of groups.values()) {
    for (let i = 0; i < group.rows.length; i += cap) {
      options.signal?.throwIfAborted();
      changes.push(await writeData(io, schema, group, group.rows.slice(i, i + cap), kind === 'COMPACT'));
    }
  }
  const lists = await writeLists(io, schema, previous, changes);
  const delta = changes.reduce((sum, e) => sum + Number(e._FILE._ROW_COUNT) * (e._KIND ? -1 : 1), 0);
  const total = previous.files.reduce((sum, e) => sum + Number(e._FILE._ROW_COUNT), 0) + delta;
  const id = (snap?.id ?? 0) + 1;
  check(Number.isSafeInteger(total) && Number.isSafeInteger(id), 'Snapshot counters exceed the safe range');
  const result: Snapshot = {
    version: 3, uuid: randomUUID(), id, schemaId: schema.id, ...lists,
    commitUser: randomUUID(), commitIdentifier: 9223372036854775807n, commitKind: kind,
    writerVersion: 'paimon-typescript-0.1.0', timeMillis: Math.max(Date.now(), (snap?.timeMillis ?? 0) + 1),
    totalRecordCount: total, deltaRecordCount: delta, nextRowId: 0,
    ...(options.properties && { properties: options.properties }),
  };
  await assertCurrent(io, schema, snap);
  options.signal?.throwIfAborted();
  try {
    await createFile(io, 'snapshot/snapshot-' + id, json(result), true);
  } catch (error) {
    // A retried conditional PUT can report a conflict after the first response was lost.
    const published = await snapshotAt(io, id).catch(() => undefined);
    if (published?.uuid !== result.uuid) throw error;
  }
  // Publication is complete. A hint failure must never cause a caller to retry this commit.
  await Promise.allSettled([
    io.replace('snapshot/LATEST', Buffer.from(String(id))),
    ...(id === 1 ? [io.replace('snapshot/EARLIEST', Buffer.from('1'))] : []),
  ]);
  return result;
}
