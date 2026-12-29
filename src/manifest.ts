import { randomUUID } from 'node:crypto';
import { readAvro, writeAvro } from 'avro-type';
import entrySchema from './manifest-entry.json' with { type: 'json' };
import listSchema from './manifest-list.json' with { type: 'json' };
import { decodeRow, stats, type Stats } from './binary.js';
import { integer, supported, valid } from './errors.js';
import type { Snapshot } from './metadata.js';
import { base, select, type Row, type TableSchema } from './schema.js';
import { component, type Storage } from './storage.js';

export interface FileMeta {
  _FILE_NAME: string;
  _FILE_SIZE: bigint;
  _ROW_COUNT: bigint;
  _MIN_KEY: Uint8Array;
  _MAX_KEY: Uint8Array;
  _KEY_STATS: Stats;
  _VALUE_STATS: Stats;
  _MIN_SEQUENCE_NUMBER: bigint;
  _MAX_SEQUENCE_NUMBER: bigint;
  _SCHEMA_ID: bigint;
  _LEVEL: number;
  _EXTRA_FILES: string[];
  _CREATION_TIME: bigint | null;
  _DELETE_ROW_COUNT: bigint | null;
  _EMBEDDED_FILE_INDEX: Uint8Array | null;
  _FILE_SOURCE: number | null;
  _VALUE_STATS_COLS: string[] | null;
  _EXTERNAL_PATH: string | null;
  _FIRST_ROW_ID: bigint | null;
  _WRITE_COLS: string[] | null;
  _WRITE_COLS_SEQUENCES: bigint[] | null;
}

export interface Entry {
  _VERSION: number;
  _KIND: number;
  _PARTITION: Uint8Array;
  _BUCKET: number;
  _TOTAL_BUCKETS: number;
  _FILE: FileMeta;
}
interface Manifest {
  _VERSION: number;
  _FILE_NAME: string;
  _FILE_SIZE: bigint;
  _NUM_ADDED_FILES: bigint;
  _NUM_DELETED_FILES: bigint;
  _PARTITION_STATS: Stats;
  _SCHEMA_ID: bigint;
  _MIN_BUCKET?: number | null;
  _MAX_BUCKET?: number | null;
  _MIN_LEVEL?: number | null;
  _MAX_LEVEL?: number | null;
  _TOTAL_BUCKETS?: number | null;
}
export interface Inventory { files: Entry[]; manifests: Manifest[] }
export type StageFile = (path: string, bytes: Uint8Array) => Promise<void>;

export async function records<T extends { _VERSION: number }>(io: Storage, name: string, size?: number): Promise<T[]> {
  const bytes = await io.read('manifest/' + component(name));
  valid(size == null || size === bytes.length, 'Unexpected manifest size for ' + name);
  const rows = [...readAvro(bytes).records] as T[];
  for (const row of rows) supported(row._VERSION === 2, 'Unsupported manifest version in ' + name);
  return rows;
}

export function identity(entry: Entry): string {
  const f = entry._FILE;
  return JSON.stringify([Buffer.from(entry._PARTITION).toString('base64'), entry._BUCKET, f._LEVEL,
    f._FILE_NAME, f._EXTRA_FILES, f._EMBEDDED_FILE_INDEX, f._EXTERNAL_PATH ?? null]);
}
export async function inventory(io: Storage, snap?: Snapshot): Promise<Inventory> {
  if (!snap) return { files: [], manifests: [] };
  const lists = await Promise.all([
    records<Manifest>(io, snap.baseManifestList, snap.baseManifestListSize),
    records<Manifest>(io, snap.deltaManifestList, snap.deltaManifestListSize),
  ]);
  const live = new Map<string, Entry>();
  for await (const e of readEntries(io, lists[0])) applyEntry(live, e);
  for await (const e of readEntries(io, lists[1], snap)) applyEntry(live, e);
  const files = [...live.values()];
  if (snap.totalRecordCount != null) {
    const total = files.reduce((n, e) => n + e._FILE._ROW_COUNT, 0n);
    valid(total === BigInt(snap.totalRecordCount), 'Record count mismatch in snapshot ' + snap.id);
  }
  return { files, manifests: lists.flat() };
}

export function applyEntry(live: Map<string, Entry>, e: Entry) {
  const key = identity(e);
  if (e._KIND === 1) valid(live.delete(key), 'Unmatched file deletion ' + e._FILE._FILE_NAME);
  else {
    valid(!live.has(key), 'Repeated file addition ' + e._FILE._FILE_NAME);
    live.set(key, e);
  }
}

export async function deltaEntries(io: Storage, snap: Snapshot) {
  const manifests = await records<Manifest>(io, snap.deltaManifestList, snap.deltaManifestListSize);
  return Array.fromAsync(readEntries(io, manifests, snap));
}

async function* readEntries(io: Storage, manifests: Manifest[], delta?: Snapshot) {
  let count = 0n;
  for (const manifest of manifests) {
    const entries = await records<Entry>(io, manifest._FILE_NAME, Number(manifest._FILE_SIZE));
    let added = 0;
    for (const e of entries) {
      valid(e._FILE && e._PARTITION instanceof Uint8Array && (e._KIND === 0 || e._KIND === 1), 'Invalid manifest entry');
      component(e._FILE._FILE_NAME);
      integer(e._BUCKET, 'bucket');
      integer(Number(e._FILE._SCHEMA_ID), 'file schema id');
      integer(Number(e._FILE._FILE_SIZE), 'data file size');
      valid(typeof e._FILE._ROW_COUNT === 'bigint', 'Invalid data file row count');
      integer(Number(e._FILE._ROW_COUNT), 'row count');
      if (e._KIND === 0) added++;
      if (delta) count += e._KIND === 0 ? e._FILE._ROW_COUNT : -e._FILE._ROW_COUNT;
      yield e;
    }
    valid(BigInt(added) === manifest._NUM_ADDED_FILES && BigInt(entries.length - added) === manifest._NUM_DELETED_FILES,
      'Manifest count mismatch in ' + manifest._FILE_NAME);
  }
  if (delta?.deltaRecordCount != null)
    valid(count === BigInt(delta.deltaRecordCount), 'Delta record count mismatch in snapshot ' + delta.id);
}

export function partitionOf(schema: TableSchema, entry: Entry): Row {
  return decodeRow(select(schema.fields, schema.partitionKeys), entry._PARTITION);
}

function escapePath(name: string) {
  let out = '';
  for (const c of name) {
    const code = c.charCodeAt(0);
    out += code < 32 || code === 127 || `"#%'*/:=?\\{}[]^`.includes(c)
      ? '%' + code.toString(16).toUpperCase().padStart(2, '0') : c;
  }
  return out;
}
export function bucketPath(schema: TableSchema, row: Row, bucket: number): string {
  const parts = select(schema.fields, schema.partitionKeys).map(f => {
    let value = row[f.name] == null ? '' : String(row[f.name]);
    if (value && base(f.type) === 'DATE' && schema.options['partition.legacy-name'] === 'false') {
      value = new Date(Number(value) * 86400000).toISOString().split('T')[0]!;
    }
    if (!value.trim()) value = schema.options['partition.default-name'] ?? '__DEFAULT_PARTITION__';
    return escapePath(f.name) + '=' + escapePath(value);
  });
  const dir = schema.options['data-file.path-directory'];
  const root = dir ? dir.split('/').map(component) : [];
  return [...root, ...parts, 'bucket-' + bucket].join('/');
}
export interface DataFile {
  path: string;
  partition: Row;
  bucket: number;
  totalBuckets: number;
  size: number;
  rowCount: number;
  schemaId: number;
  level: number;
  minSequenceNumber: bigint;
  maxSequenceNumber: bigint;
}
export function describe(schema: TableSchema, e: Entry): DataFile {
  const f = e._FILE;
  supported(!f._EXTERNAL_PATH && !f._WRITE_COLS, 'External and partial-column data files require a dedicated reader');
  const partition = partitionOf(schema, e);
  return {
    path: bucketPath(schema, partition, e._BUCKET) + '/' + component(f._FILE_NAME), partition,
    bucket: e._BUCKET, totalBuckets: e._TOTAL_BUCKETS, size: Number(f._FILE_SIZE),
    rowCount: Number(f._ROW_COUNT), schemaId: Number(f._SCHEMA_ID), level: f._LEVEL,
    minSequenceNumber: f._MIN_SEQUENCE_NUMBER, maxSequenceNumber: f._MAX_SEQUENCE_NUMBER,
  };
}

async function writeManifest(stage: StageFile, schema: TableSchema, entries: Entry[]): Promise<Manifest[]> {
  if (!entries.length) return [];
  const bytes = writeAvro(entrySchema, entries, { codec: 'zstandard' });
  const name = 'manifest-' + randomUUID() + '-0';
  await stage('manifest/' + name, bytes);
  const added = entries.filter(e => !e._KIND).length;
  const buckets = entries.map(e => e._BUCKET);
  const levels = entries.map(e => e._FILE._LEVEL);
  const total = entries[0]!._TOTAL_BUCKETS;
  return [{
    _VERSION: 2, _FILE_NAME: name, _FILE_SIZE: BigInt(bytes.length),
    _NUM_ADDED_FILES: BigInt(added), _NUM_DELETED_FILES: BigInt(entries.length - added),
    _PARTITION_STATS: stats(select(schema.fields, schema.partitionKeys), entries.map(e => partitionOf(schema, e))),
    _SCHEMA_ID: BigInt(schema.id),
    _MIN_BUCKET: buckets.reduce((a, b) => Math.min(a, b)), _MAX_BUCKET: buckets.reduce((a, b) => Math.max(a, b)),
    _MIN_LEVEL: levels.reduce((a, b) => Math.min(a, b)), _MAX_LEVEL: levels.reduce((a, b) => Math.max(a, b)),
    _TOTAL_BUCKETS: total > 0 && entries.every(e => e._TOTAL_BUCKETS === total) ? total : null,
  }];
}

export async function writeLists(stage: StageFile, schema: TableSchema, previous: Inventory, changes: Entry[]) {
  const base = previous.manifests.length >= 32 ? await writeManifest(stage, schema, previous.files) : previous.manifests;
  const delta = await writeManifest(stage, schema, changes);
  const prefix = 'manifest-list-' + randomUUID();
  async function writeList(id: number, files: Manifest[]) {
    const bytes = writeAvro(listSchema, files, { codec: 'zstandard' });
    await stage('manifest/' + prefix + '-' + id, bytes);
    return bytes.length;
  }
  // Finish both creates before a failed write starts removing its files.
  const [left, right] = await Promise.allSettled([writeList(0, base), writeList(1, delta)]);
  if (left.status === 'rejected') throw left.reason;
  if (right.status === 'rejected') throw right.reason;
  return { baseManifestList: prefix + '-0', deltaManifestList: prefix + '-1',
    baseManifestListSize: left.value, deltaManifestListSize: right.value };
}
