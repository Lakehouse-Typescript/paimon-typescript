import { randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { avroData } from './avro.js';
import { bucketFor, encodeRow, keyReader, stats, type KeyId } from './binary.js';
import { check, supported } from './errors.js';
import { bucketPath, writeLists, type Entry, type Inventory, type StageFile } from './manifest.js';
import { ids, json, schemaAt, snapshotAt, type Snapshot } from './metadata.js';
import { parquetData } from './parquet.js';
import { bucketFields, keys, optionFields, select, validateSchema, type DataField, type Row, type TableSchema } from './schema.js';
import { component, createFile, type Storage } from './storage.js';
import { compareRows, isColumnRecord } from './values.js';

export interface WriteOptions {
  properties?: Record<string, string>;
  maxRowsPerFile?: number;
  signal?: AbortSignal;
}

export interface AppendOptions extends WriteOptions {
  /** Publish a snapshot even when an append or upsert contains zero rows. */
  commitEmpty?: boolean;
}

// A checkpoint belongs to the submitted batch. Only its cancellation signal stays live.
export function captureWriteOptions({ signal, maxRowsPerFile = 100000, properties }: WriteOptions, commitEmpty = false) {
  signal?.throwIfAborted();
  check(typeof commitEmpty === 'boolean', 'Expected a boolean commitEmpty');
  check(Number.isSafeInteger(maxRowsPerFile) && maxRowsPerFile > 0, 'maxRowsPerFile must be a positive integer');
  check(properties === undefined || isColumnRecord(properties), 'Expected string properties');
  const metadata = properties && { ...properties };
  check(!metadata || Object.values(metadata).every(x => typeof x === 'string'), 'Expected string properties');
  return { signal, maxRowsPerFile, properties: metadata, commitEmpty };
}
export type CapturedWriteOptions = ReturnType<typeof captureWriteOptions>;

export interface Mutation { row: Row; kind: number }
export type Removal = Entry[] | 'all' | 'partitions';
export interface VersionedRow extends Mutation { sequence: bigint }

export function newer(schema: TableSchema) {
  const fields = optionFields(schema, 'sequence.field');
  const descending = schema.options['sequence.field.sort-order'] === 'descending';
  return (a: VersionedRow, b: VersionedRow) => {
    const order = compareRows(fields, a.row, b.row, descending);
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
  keyed: Map<KeyId, VersionedRow>;
  sequence: bigint;
}

function groupRows(schema: TableSchema, previous: Inventory, mutations: Mutation[]) {
  const key = keys(schema);
  const keyOf = keyReader(key);
  const partitions = select(schema.fields, schema.partitionKeys);
  const bucketKeys = bucketFields(schema, key);
  const count = Number(schema.options.bucket ?? -1);
  const unpartitioned = partitions.length ? undefined : encodeRow([], {});
  const singleGroup = unpartitioned && count <= 1 ? groupKey(unpartitioned, 0) : undefined;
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
    const partition = unpartitioned ?? encodeRow(partitions, row);
    const bucket = bucketFor(bucketKeys, row, count);
    const id = singleGroup ?? groupKey(partition, bucket);
    let group = groups.get(id);
    if (!group) {
      group = { partition, bucket, rows: [], keyed: new Map(), sequence: next.get(id) ?? 0n };
      groups.set(id, group);
    }
    const record = { row, kind: mutation.kind, sequence: group.sequence++ };
    check(record.sequence <= 9223372036854775807n, 'Sequence overflow');
    if (key.length) {
      const name = keyOf(row);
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

// Each partition merges versions inside a bucket. A new hash layout can put
// an update or tombstone in a different bucket than its original row.
async function checkBuckets(io: Storage, schema: TableSchema, previous: Inventory, groups: Map<string, Group>) {
  const count = Number(schema.options.bucket);
  const checked = new Set([schema.id]);
  const layout = (source: TableSchema) => JSON.stringify([
    source.options['bucket-function.type'] ?? 'default', bucketFields(source).map(f => [f.id, f.type]),
  ]);
  const message = 'Bucket layout changed. Use overwrite, overwritePartitions or compact to rewrite the partition first.';
  let touched: Set<string> | undefined;
  for (const entry of previous.files) {
    const sourceId = Number(entry._FILE._SCHEMA_ID);
    if (entry._TOTAL_BUCKETS === count && (count === 1 || checked.has(sourceId))) continue;
    touched ??= new Set(Array.from(groups.values(), group => group.partition.toString('base64')));
    if (!touched.has(Buffer.from(entry._PARTITION).toString('base64'))) continue;
    supported(entry._TOTAL_BUCKETS === count, message);
    supported(layout(await schemaAt(io, sourceId)) === layout(schema), message);
    checked.add(sourceId);
  }
}

async function writeData(stage: StageFile, schema: TableSchema, group: Group, records: VersionedRow[], compact: boolean): Promise<Entry> {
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
  const bytes = format === 'avro' ? avroData(fields, data) : parquetData(fields, data);
  await stage(bucketPath(schema, rows[0]!, group.bucket) + '/' + name, bytes);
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
  // A restored table can reuse numeric IDs while changing field mappings or the base manifest.
  const [stored, current] = await Promise.all([schemaAt(io, schema.id), snap && snapshotAt(io, snap.id)]);
  check(isDeepStrictEqual(stored, schema) && isDeepStrictEqual(current, snap), message, 'CONFLICT');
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
  const checkpoint = kind === 'APPEND' && options.commitEmpty;
  if (!mutations.length && (remove === 'partitions' || !remove.length) && !checkpoint) return snap;
  const groups = groupRows(schema, previous, mutations);
  if (kind === 'APPEND' && schema.primaryKeys.length) await checkBuckets(io, schema, previous, groups);
  if (remove === 'partitions') {
    // Replace exactly the partitions for which we will write data, across all buckets.
    const partitions = new Set(Array.from(groups.values(), group => group.partition.toString('base64')));
    remove = previous.files.filter(e => partitions.has(Buffer.from(e._PARTITION).toString('base64')));
  }
  const staged: string[] = [];
  const stage: StageFile = async (path, bytes) => {
    options.signal?.throwIfAborted();
    if (await createFile(io, path, bytes, 'stage')) staged.push(path);
  };
  let discard = true;
  let result: Snapshot;
  try {
    const changes = remove.map(e => ({ ...e, _KIND: 1 }));
    // Keep small uploads in flight together, in manifest order. Settle every
    // create before cleanup, including the siblings of a failed upload.
    const pending: Promise<Entry>[] = [];
    let buffered = 0;
    const flush = async () => {
      const results = await Promise.allSettled(pending);
      pending.length = 0;
      buffered = 0;
      for (const result of results) {
        if (result.status === 'rejected') throw result.reason;
        changes.push(result.value);
      }
    };
    for (const group of groups.values()) {
      for (let i = 0; i < group.rows.length; i += cap) {
        const records = group.rows.slice(i, i + cap);
        if (pending.length && buffered + records.length > 100000) await flush();
        pending.push(writeData(stage, schema, group, records, kind === 'COMPACT'));
        buffered += records.length;
        if (pending.length === 4) await flush();
      }
    }
    if (pending.length) await flush();
    const lists = await writeLists(stage, schema, previous, changes);
    const delta = changes.reduce((sum, e) => sum + Number(e._FILE._ROW_COUNT) * (e._KIND ? -1 : 1), 0);
    const total = previous.files.reduce((sum, e) => sum + Number(e._FILE._ROW_COUNT), 0) + delta;
    const id = (snap?.id ?? 0) + 1;
    check(Number.isSafeInteger(total) && Number.isSafeInteger(id), 'Snapshot counters exceed the safe range');
    result = {
      version: 3, uuid: randomUUID(), id, schemaId: schema.id, ...lists,
      commitUser: randomUUID(), commitIdentifier: 9223372036854775807n, commitKind: kind,
      writerVersion: 'paimon-typescript-0.1.0', timeMillis: Math.max(Date.now(), (snap?.timeMillis ?? 0) + 1),
      totalRecordCount: total, deltaRecordCount: delta, nextRowId: 0,
      ...(options.properties && { properties: options.properties }),
    };
    await assertCurrent(io, schema, snap);
    options.signal?.throwIfAborted();
    const bytes = json(result);
    // A failed acknowledgement can mean the snapshot and every referenced file are already live.
    discard = false;
    try {
      const path = 'snapshot/snapshot-' + id;
      check(await io.create(path, bytes), 'File already exists at ' + path, 'CONFLICT');
    } catch (error) {
      const published = await snapshotAt(io, id).catch(() => undefined);
      if (!isDeepStrictEqual(published, result)) {
        discard = !!published && published.uuid !== result.uuid &&
          published.baseManifestList !== result.baseManifestList && published.deltaManifestList !== result.deltaManifestList;
        throw error;
      }
    }
  } catch (error) {
    if (discard) {
      // Only remove files whose exclusive creation succeeded in this attempt.
      for (const path of staged.reverse()) {
        try { await io.remove(path); } catch { /* Leave unreachable files for warehouse retention. */ }
      }
    }
    throw error;
  }
  // Publication is complete. A hint failure must never cause a caller to retry this commit.
  const hint = async (path: string) => io.replace('snapshot/' + path, Buffer.from(String(result.id)));
  await Promise.allSettled([hint('LATEST'), ...(result.id === 1 ? [hint('EARLIEST')] : [])]);
  return result;
}
