import { encodeRow } from './binary.js';
import { diff, type Change } from './changes.js';
import type { Entry } from './manifest.js';
import { merged, planFiles } from './read.js';
import { keys, type Row, type TableSchema } from './schema.js';
import type { Storage } from './storage.js';
import { groupKey, newer, type VersionedRow } from './write.js';

interface Bucket {
  order: number;
  files: Entry[];
}
interface Winner {
  order: number;
  record: VersionedRow;
}

// Keep recent buckets up to this many keys, or one large bucket as in a keyed scan.
const retainedKeys = 16384;

// Copy just the visible bytes. A short binary value can share a whole Parquet page.
function copyValue(value: unknown): unknown {
  if (value instanceof Uint8Array) return Uint8Array.from(value);
  if (Array.isArray(value)) return value.map(copyValue);
  if (value instanceof Map) return new Map(Array.from(value, ([k, v]) => [copyValue(k), copyValue(v)]));
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, copyValue(v)]));
  }
  return value;
}

/** Reuse winning versions while a sequence of commits only adds files. */
export function replayAppends<R extends Row>(
  io: Storage, schema: TableSchema, initial: Iterable<Entry>, signal?: AbortSignal,
) {
  const key = keys(schema);
  const wins = newer(schema);
  const buckets = new Map<string, Bucket>();
  const cache = new Map<Bucket, Map<string, Winner>>();
  let retained = 0;

  function bucketOf(entry: Entry) {
    const id = groupKey(entry._PARTITION, entry._BUCKET);
    let bucket = buckets.get(id);
    if (!bucket) {
      bucket = { order: buckets.size, files: [] };
      buckets.set(id, bucket);
    }
    return bucket;
  }
  for (const entry of initial) bucketOf(entry).files.push(entry);

  async function* versions(files: Entry[]) {
    const plans = await planFiles(io, schema, files, () => true);
    for await (const record of merged(io, schema, plans, schema.fields, signal)) {
      signal?.throwIfAborted();
      yield { id: encodeRow(key, record.row).toString('base64'), record };
    }
  }

  async function take(bucket: Bucket) {
    const cached = cache.get(bucket);
    if (cached) {
      cache.delete(bucket);
      retained -= cached.size;
      return cached;
    }
    const state = new Map<string, Winner>();
    for await (const { id, record } of versions(bucket.files)) state.set(id, { order: state.size, record });
    return state;
  }

  return async function* replay(delta: Entry[], snapshotId: number): AsyncGenerator<Change<R>> {
    const added = new Map<Bucket, Entry[]>();
    for (const entry of delta) {
      const bucket = bucketOf(entry);
      const files = added.get(bucket) ?? [];
      files.push(entry);
      added.set(bucket, files);
    }
    const before: R[] = [];
    const after: R[] = [];
    // A scan visits buckets and keys in first-seen order, including previously deleted keys.
    for (const [bucket, files] of [...added].sort(([a], [b]) => a.order - b.order)) {
      const state = await take(bucket);
      const changed = [];
      for await (const { id, record } of versions(files)) {
        const old = state.get(id);
        if (old && !wins(record, old.record)) continue;
        const order = old?.order ?? state.size;
        state.set(id, { order, record });
        changed.push({ order, previous: old?.record, record });
      }
      for (const { previous, record } of changed.sort((a, b) => a.order - b.order)) {
        if (previous && previous.kind % 2 === 0) before.push(previous.row as R);
        if (record.kind % 2 === 0) after.push(record.row as R);
      }
      for (const file of files) bucket.files.push(file);
      for (const [other, rows] of cache) {
        if (retained + state.size <= retainedKeys) break;
        cache.delete(other);
        retained -= rows.size;
      }
      if (state.size) cache.set(bucket, state);
      retained += state.size;
    }
    for (const change of diff(schema, before, after, snapshotId, signal)) {
      // Callers may reuse the emitted row and any nested values while replay continues.
      yield copyValue(change) as Change<R>;
    }
  };
}
