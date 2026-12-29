import { check, integer, PaimonError, supported, valid } from './errors.js';
import { validateSchema, type TableSchema } from './schema.js';
import { component, type Storage } from './storage.js';

export interface Snapshot {
  version: number;
  id: number;
  uuid?: string;
  schemaId: number;
  baseManifestList: string;
  baseManifestListSize?: number;
  deltaManifestList: string;
  deltaManifestListSize?: number;
  changelogManifestList?: string;
  indexManifest?: string;
  commitUser: string;
  commitIdentifier: number | bigint;
  commitKind: 'APPEND' | 'COMPACT' | 'OVERWRITE' | 'ANALYZE';
  timeMillis: number;
  totalRecordCount?: number;
  deltaRecordCount?: number;
  writerVersion?: string;
  nextRowId?: number;
  properties?: Record<string, string>;
}
export interface OpenOptions {
  snapshotId?: number;
  tag?: string;
  asOf?: Date | number;
}

export async function ids(io: Storage, dir: 'schema' | 'snapshot') {
  const pattern = new RegExp('^' + dir + '-(0|[1-9][0-9]*)$');
  return (await io.list(dir)).filter(name => pattern.test(name))
    .map(name => integer(Number(name.slice(dir.length + 1)), dir + ' id')).sort((a, b) => a - b);
}

export function json(value: unknown): Buffer {
  return Buffer.from(JSON.stringify(value, (_, v) => typeof v === 'bigint' ? JSON.rawJSON(v.toString()) : v, 2));
}

export async function readJson<T>(io: Storage, path: string): Promise<T> {
  const raw = await io.read(path);
  try {
    // Java batch commits commonly use Long.MAX_VALUE as their identifier.
    return JSON.parse(Buffer.from(raw).toString(), (_key: string, v: unknown, ctx?: { source?: string }) =>
      typeof v === 'number' && !Number.isSafeInteger(v) && ctx?.source && /^-?\d+$/.test(ctx.source)
        ? BigInt(ctx.source) : v);
  } catch (cause) { throw new PaimonError('CORRUPT_DATA', 'Invalid JSON in ' + path, { cause }); }
}

export async function schemaAt(io: Storage, id: number): Promise<TableSchema> {
  const schema = await readJson<TableSchema>(io, 'schema/schema-' + integer(id, 'schema id'));
  validateSchema(schema);
  valid(schema.id === id, 'Mismatched schema id');
  return schema;
}

export async function snapshotAt(io: Storage, id: number | string): Promise<Snapshot> {
  const path = typeof id === 'string' ? 'tag/tag-' + component(id) : 'snapshot/snapshot-' + integer(id, 'snapshot id');
  const snap = await readJson<Snapshot>(io, path);
  valid(snap && integer(snap.id, 'snapshot id') > 0 && (typeof id === 'string' || id === snap.id), 'Mismatched snapshot id');
  supported([1, 2, 3].includes(snap.version), 'Unsupported snapshot version ' + snap.version);
  supported(['APPEND', 'OVERWRITE', 'COMPACT', 'ANALYZE'].includes(snap.commitKind),
    'Unsupported snapshot commit kind ' + snap.commitKind);
  integer(snap.schemaId, 'schema id');
  integer(snap.timeMillis, 'snapshot timestamp');
  for (const count of [snap.totalRecordCount, snap.deltaRecordCount]) {
    if (count != null) valid(typeof count === 'bigint' || Number.isSafeInteger(count), 'Invalid snapshot record count');
  }
  component(snap.baseManifestList);
  component(snap.deltaManifestList);
  return snap;
}

export async function resolveSnapshot(
  io: Storage, snapshotId?: number, tag?: string, asOf?: Date | number,
): Promise<Snapshot | undefined> {
  check([snapshotId, tag, asOf].filter(x => x !== undefined).length <= 1, 'Choose one snapshot selector');
  if (tag !== undefined) {
    check((await io.list('tag')).includes('tag-' + component(tag)), 'Unknown tag ' + tag, 'NOT_FOUND');
    return snapshotAt(io, tag);
  }
  const time = asOf === undefined ? undefined : Number(asOf);
  const history = await ids(io, 'snapshot');
  if (time !== undefined) {
    check(Number.isSafeInteger(time), 'Invalid asOf timestamp');
    for (const id of history.reverse()) {
      const snap = await snapshotAt(io, id);
      if (snap.timeMillis <= time) return snap;
    }
    throw new PaimonError('NOT_FOUND', 'No snapshot at ' + time);
  }
  if (snapshotId !== undefined) check(history.includes(snapshotId), 'Unknown snapshot ' + snapshotId, 'NOT_FOUND');
  const id = snapshotId ?? history.at(-1);
  return id === undefined ? undefined : snapshotAt(io, id);
}

export function freeze<T>(value: T): T {
  if (value && typeof value === 'object' && !Object.isFrozen(value)) {
    for (const v of Object.values(value)) freeze(v);
    Object.freeze(value);
  }
  return value;
}
