import { setTimeout as delay } from 'node:timers/promises';
import { isDeepStrictEqual } from 'node:util';
import { diff, type Change } from './changes.js';
import { check, observeRejectedInputs, requireSynchronous, valid } from './errors.js';
import { changeSchema, type SchemaChange } from './evolution.js';
import { applyEntry, deltaEntries, identity, inventory, type DataFile, type Entry, type Inventory } from './manifest.js';
import { freeze, ids, json, resolveSnapshot, schemaAt, snapshotAt, type OpenOptions, type Snapshot } from './metadata.js';
import { checkTimestampRange, keyBatch, merged, planFiles, query, scan, type Planned, type Predicate, type ReadOptions } from './read.js';
import { replayAppends } from './replay.js';
import { newSchema, select, type CreateOptions, type Infer, type Input, type Row, type Shape, type TableSchema } from './schema.js';
import { component, createFile, storage, type Location, type Storage } from './storage.js';
import { copyValue, isColumnRecord, normalizeRow } from './values.js';
import { assertCurrent, captureWriteOptions, commit, groupKey,
  type AppendOptions, type CapturedWriteOptions, type Mutation, type Removal, type WriteOptions } from './write.js';

type Name<R extends Row> = keyof R & string;

function checkCheckpoint(expected: Snapshot, actual: Snapshot, tagged: boolean) {
  const pinned: Record<string, unknown> = { ...expected };
  const stored: Record<string, unknown> = { ...actual };
  if (tagged) {
    delete pinned.tagCreateTime;
    delete pinned.tagTimeRetained;
    // Java 1.4 tags omit these newer fields even when tagging a 2.x snapshot.
    for (const field of ['uuid', 'writerVersion', 'operation']) {
      if (!Object.hasOwn(pinned, field)) delete stored[field];
    }
  }
  check(isDeepStrictEqual(pinned, stored), 'Snapshot ' + expected.id + ' was replaced. Refresh before replaying.', 'CONFLICT');
}

async function changeSnapshot(io: Storage, id: number) {
  try {
    return await snapshotAt(io, id);
  } catch (error) {
    // List only to distinguish a gap from a storage or decoding failure.
    const history = await ids(io, 'snapshot').catch(() => undefined);
    check(!history || history.includes(id), 'Missing snapshot ' + id + ' in change range', 'NOT_FOUND');
    throw error;
  }
}

async function* changeRange(io: Storage, after: number, expected: Snapshot, tagged: boolean, signal?: AbortSignal) {
  let next = after + 1;
  let pinned: Snapshot | undefined;
  for (;;) {
    // Keep the first pull cheap. Before yielding any subsequent batch, verify
    // the end again *after* reading its descriptors, in case a restore reused IDs.
    const stop = Math.min(next + (pinned ? 16 : 1), expected.id);
    const batch: Snapshot[] = [];
    while (next < stop) {
      signal?.throwIfAborted();
      batch.push(await changeSnapshot(io, next++));
    }
    signal?.throwIfAborted();
    const end = await changeSnapshot(io, expected.id);
    checkCheckpoint(pinned ?? expected, end, !pinned && tagged);
    pinned = end;
    yield* batch;
    if (next === expected.id) {
      yield end;
      return;
    }
  }
}

function capturePatch(schema: TableSchema, patch: unknown) {
  try {
    check(isColumnRecord(patch) && Object.keys(patch).length, 'Expected a nonempty update patch');
    check(!schema.primaryKeys.some(k => Object.hasOwn(patch, k)), 'Use delete and upsert to change a primary key');
    return normalizeRow(select(schema.fields, Object.keys(patch)), patch);
  } catch (error) {
    observeRejectedInputs(patch);
    throw error;
  }
}

export interface WatchOptions {
  after?: number;
  intervalMs?: number;
  signal?: AbortSignal;
}

export class Table<R extends Row = Row> {
  readonly schema: TableSchema;
  readonly snapshot: Snapshot | undefined;
  readonly #io: Storage;
  readonly #tagged: boolean;
  #inventory: Promise<Inventory> | undefined;
  #planning: Promise<Planned[]> | undefined;

  /** @internal */
  constructor(io: Storage, schema: TableSchema, snapshot?: Snapshot, tagged = false) {
    this.#io = io;
    this.#tagged = tagged;
    this.schema = freeze(schema);
    this.snapshot = freeze(snapshot);
  }

  get snapshotId() { return this.snapshot?.id ?? 0; }

  #files() {
    return this.#inventory ??= inventory(this.#io, this.snapshot).catch(e => {
      this.#inventory = undefined;
      throw e;
    });
  }

  // One handle pins the same files and source schemas across lookups.
  #plans() {
    return this.#planning ??= this.#files()
      .then(({ files }) => planFiles(this.#io, this.schema, files))
      .catch(error => {
        this.#planning = undefined;
        throw error;
      });
  }

  refresh(): Promise<Table<R>> { return openTable<R>(this.#io); }
  at(selector: number | string | Date): Promise<Table<R>> {
    return openTable<R>(this.#io, typeof selector === 'number' ? { snapshotId: selector }
      : typeof selector === 'string' ? { tag: selector } : { asOf: selector });
  }
  async history(): Promise<Snapshot[]> {
    const history = await ids(this.#io, 'snapshot');
    const result = [];
    for (const id of history) result.push(await snapshotAt(this.#io, id));
    return result;
  }
  /** Find the most recent write of a property at or before this snapshot. */
  async latestProperty(key: string, signal?: AbortSignal): Promise<{ snapshotId: number; value: string } | undefined> {
    check(typeof key === 'string' && key.length > 0, 'Expected a snapshot property name');
    signal?.throwIfAborted();
    const end = this.snapshot;
    if (!end) return;
    let found: { snapshotId: number; value: string } | undefined;
    for (let id = end.id; id >= 1; id--) {
      const snap = id === end.id ? end : await changeSnapshot(this.#io, id);
      signal?.throwIfAborted();
      if (snap.properties == null) continue;
      valid(isColumnRecord(snap.properties), 'Invalid snapshot properties');
      if (Object.hasOwn(snap.properties, key)) {
        const value = snap.properties[key];
        valid(typeof value === 'string', 'Invalid snapshot property ' + key);
        found = { snapshotId: id, value };
        break;
      }
    }
    // A restore can reuse numeric IDs. Check the pinned end after reading any older descriptors.
    if (end.id > 1 && found?.snapshotId !== end.id) {
      checkCheckpoint(end, await changeSnapshot(this.#io, end.id), this.#tagged);
      signal?.throwIfAborted();
    }
    return found;
  }
  async schemas(): Promise<TableSchema[]> {
    const result = [];
    for (const id of await ids(this.#io, 'schema')) result.push(await schemaAt(this.#io, id));
    return result;
  }
  async tags(): Promise<string[]> {
    return (await this.#io.list('tag')).filter(n => n.startsWith('tag-')).map(n => n.slice(4)).sort();
  }
  async createTag(name: string): Promise<void> {
    check(this.snapshot, 'Commit a snapshot before tagging');
    check(name.trim(), 'Expected a tag name');
    await createFile(this.#io, 'tag/tag-' + component(name), json(this.snapshot));
  }
  async dropTag(name: string): Promise<void> {
    check((await this.tags()).includes(name), 'Unknown tag ' + name, 'NOT_FOUND');
    await this.#io.remove('tag/tag-' + component(name));
  }

  async plan(options: Pick<ReadOptions<R>, 'where'> = {}): Promise<DataFile[]> {
    const q = query(this.schema, options);
    return (await this.#plans()).filter(q.possible).map(({ file }) => ({ ...file, partition: { ...file.partition } }));
  }
  async *scan<K extends Name<R> = Name<R>>(options: ReadOptions<R, K> = {}): AsyncGenerator<Pick<R, K>> {
    // The first pull owns the selection, including while the inventory loads.
    const q = query(this.schema, options);
    if (q.limit === 0) return;
    yield* scan<R, K>(this.#io, this.schema, await this.#plans(), q);
  }
  async read<K extends Name<R> = Name<R>>(options: ReadOptions<R, K> = {}): Promise<Pick<R, K>[]> {
    return Array.fromAsync(this.scan(options));
  }
  async count(where?: Predicate<R>): Promise<number> {
    const q = query<R>(this.schema, { columns: [], ...(where !== undefined && { where }) });
    const plans = await this.#plans();
    let count = 0;
    // Every row in an append file has its manifest partition. Keyed rows
    // still need version selection, including tombstones and late arrivals.
    if (!this.schema.primaryKeys.length && q.partitionOnly) {
      for (const { file } of plans) if (where === undefined || q.test(file.partition)) count += file.rowCount;
      valid(Number.isSafeInteger(count), 'Row count exceeds the safe range');
      return count;
    }
    for await (const _ of scan<R, Name<R>>(this.#io, this.schema, plans, q)) count++;
    return count;
  }
  async get(key: Partial<R>): Promise<R | undefined> {
    const names = this.schema.primaryKeys;
    check(names.length && names.length === Object.keys(key).length && names.every(n => Object.hasOwn(key, n)),
      'Provide exactly the primary key columns');
    return (await this.read({ where: key, limit: 1 }))[0] as R | undefined;
  }

  /** Return each visible match once, in first-request order across partitions and buckets. */
  async getAll<K extends Name<R> = Name<R>>(keys: Iterable<Partial<R>>,
    options: Pick<ReadOptions<R, K>, 'columns' | 'signal'> = {}): Promise<Pick<R, K>[]> {
    const { fields, project, signal } = query<R>(this.schema, options);
    const batch = keyBatch(this.schema, keys, signal);
    if (!batch.size) return [];
    const plans = (await this.#plans()).filter(batch.possible);
    const found = new Array<Pick<R, K> | undefined>(batch.size);
    for await (const { row, kind } of merged(this.#io, this.schema, plans, fields, signal, undefined, batch)) {
      signal?.throwIfAborted();
      if (kind % 2) continue;
      const position = batch.position(row);
      if (position !== undefined) found[position] = project(row) as Pick<R, K>;
    }
    signal?.throwIfAborted();
    return found.filter(row => row !== undefined);
  }

  async #write(mutations: Mutation[], remove: Removal, kind: Snapshot['commitKind'], options: CapturedWriteOptions) {
    options.signal?.throwIfAborted();
    const snap = await commit(this.#io, this.schema, this.snapshot, await this.#files(), mutations, remove, kind, options);
    return new Table<R>(this.#io, this.schema, snap);
  }
  async #insert(rows: readonly Input<R>[], mode: 'append' | 'upsert' | 'all' | 'partitions', input: AppendOptions) {
    const mutations: Mutation[] = [];
    let options: CapturedWriteOptions;
    try {
      options = captureWriteOptions(input, mode === 'append' || mode === 'upsert' ? input.commitEmpty : false);
      if (mode === 'upsert') check(this.schema.primaryKeys.length, 'Upsert requires a primary key');
      if (mode === 'partitions') check(this.schema.partitionKeys.length, 'Expected a partitioned table');
      check(Array.isArray(rows), 'Expected an array of rows');
      const count = rows.length;
      for (let i = 0; i < count; i++) {
        check(Object.hasOwn(rows, i), 'Missing row at index ' + i);
        mutations.push({ row: rows[i]!, kind: 0 });
      }
      // Capture external values before the first await. Rewrites already own their decoded rows
      // and validated patches, including untouched IEEE values from Java files.
      options.signal?.throwIfAborted();
      for (const mutation of mutations) mutation.row = normalizeRow(this.schema.fields, mutation.row);
    } catch (error) {
      observeRejectedInputs([mutations, rows]);
      throw error;
    }
    return mode === 'append' || mode === 'upsert'
      ? this.#write(mutations, [], 'APPEND', options)
      : this.#write(mutations, mode, 'OVERWRITE', options);
  }
  append(rows: readonly Input<R>[], options: AppendOptions = {}): Promise<Table<R>> {
    return this.#insert(rows, 'append', options);
  }
  upsert(rows: readonly Input<R>[], options: AppendOptions = {}): Promise<Table<R>> {
    return this.#insert(rows, 'upsert', options);
  }
  overwrite(rows: readonly Input<R>[], options: WriteOptions = {}): Promise<Table<R>> {
    return this.#insert(rows, 'all', options);
  }
  overwritePartitions(rows: readonly Input<R>[], options: WriteOptions = {}): Promise<Table<R>> {
    return this.#insert(rows, 'partitions', options);
  }
  async delete(where: Predicate<R>, options: WriteOptions = {}): Promise<Table<R>> {
    check(where && (typeof where === 'function' || Object.keys(where).length), 'Use overwrite([]) to clear a table');
    return this.#modify(where, undefined, options);
  }

  async update(where: Predicate<R>, patch: Partial<R> | ((row: Readonly<R>) => Partial<R>),
    options: WriteOptions = {}): Promise<Table<R>> {
    try {
      requireSynchronous(patch, 'An update patch');
      check(where !== undefined, 'Provide a filter or {} to update all rows');
      check(patch && (typeof patch === 'object' || typeof patch === 'function'), 'Expected an update patch');
      return await this.#modify(where, patch, options);
    } catch (error) {
      observeRejectedInputs([where, patch]);
      throw error;
    }
  }

  async #modify(where: Predicate<R>, patch: Partial<R> | ((row: Readonly<R>) => Partial<R>) | undefined,
    input: WriteOptions) {
    const options = captureWriteOptions(input);
    const q = query(this.schema, { where });
    const fixed = patch && typeof patch !== 'function' ? capturePatch(this.schema, patch) : undefined;
    // Callbacks can retain or edit nested values. Keep the row used for
    // tombstones, unchanged columns and surviving records private.
    const matches = (row: Row) => {
      options.signal?.throwIfAborted();
      const match = q.test(row);
      options.signal?.throwIfAborted();
      return match;
    };
    const update = (row: Row) => {
      if (typeof patch !== 'function') return { ...row, ...fixed };
      const partial = patch(copyValue(row) as R);
      requireSynchronous(partial, 'An update callback');
      options.signal?.throwIfAborted();
      return { ...row, ...capturePatch(this.schema, partial) };
    };
    const plans = (await this.#plans()).filter(q.possible);
    const remove: Entry[] = [];
    const changes: Mutation[] = [];
    const keyed = this.schema.primaryKeys.length > 0;
    if (keyed) {
      for await (const { row, kind } of merged(this.#io, this.schema, plans, q.fields, options.signal, q.earlyFilters)) {
        if (kind % 2 || !matches(row)) continue;
        changes.push(patch ? { row: update(row), kind: 2 } : { row, kind: 3 });
      }
    } else {
      for (const p of plans) {
        const survivors: Mutation[] = [];
        let changed = false;
        for await (const rec of merged(this.#io, this.schema, [p], q.fields, options.signal)) {
          if (!matches(rec.row)) survivors.push(rec);
          else {
            changed = true;
            if (patch) survivors.push({ row: update(rec.row), kind: 0 });
          }
        }
        if (changed) {
          remove.push(p.entry);
          for (const rec of survivors) changes.push(rec);
        }
      }
    }
    return this.#write(changes, remove, keyed ? 'APPEND' : 'OVERWRITE', options);
  }

  async compact(input: WriteOptions = {}): Promise<Table<R>> {
    const options = captureWriteOptions(input);
    const files = (await this.#files()).files;
    const plans = await this.#plans();
    const rows: Mutation[] = [];
    for await (const rec of merged(this.#io, this.schema, plans, this.schema.fields, options.signal)) {
      // Ordering fields can keep a late insert older than a delete even after compaction.
      if (rec.kind % 2 === 0 || this.schema.options['sequence.field']) rows.push(rec);
    }
    return this.#write(rows, files, 'COMPACT', options);
  }
  async alter(...changes: SchemaChange[]): Promise<Table> {
    const schema = changeSchema(this.schema, changes);
    await checkTimestampRange(this.#io, this.schema, schema, () => this.#plans());
    await assertCurrent(this.#io, this.schema, this.snapshot);
    await createFile(this.#io, 'schema/schema-' + schema.id, json(schema), 'alter');
    return new Table(this.#io, schema, this.snapshot);
  }

  /** Logical changes for (after, this.snapshotId], projected onto this handle's schema. */
  async *changes(after = 0, signal?: AbortSignal): AsyncGenerator<Change<R>> {
    check(Number.isSafeInteger(after) && after >= 0 && after <= this.snapshotId, 'Invalid starting snapshot');
    signal?.throwIfAborted();
    if (after === this.snapshotId) return;
    const live = new Map<string, Entry>();
    const keyed = this.schema.primaryKeys.length > 0;
    let replay: ReturnType<typeof replayAppends<R>> | undefined;
    if (after) {
      const start = await changeSnapshot(this.#io, after);
      if (keyed) {
        const initial = await inventory(this.#io, start);
        for (const entry of initial.files) live.set(identity(entry), entry);
      }
    }
    const all = query<R>(this.schema, signal ? { signal } : {});
    // A history can contain hundreds of buckets written under the same earlier schema.
    const schemas = new Map([[this.schema.id, this.schema]]);
    const io = this.#io;
    const schema = this.schema;
    async function* stream(entries: Entry[]) {
      yield* scan<R, Name<R>>(io, schema, await planFiles(io, schema, entries, schemas), all);
    }
    const rows = (entries: Entry[]) => Array.fromAsync(stream(entries)) as Promise<R[]>;
    for await (const snap of changeRange(io, after, this.snapshot!, this.#tagged, signal)) {
      signal?.throwIfAborted();
      const id = snap.id;
      const delta = await deltaEntries(this.#io, snap);
      if (!keyed) {
        // Append tables need just the files retired and introduced by this commit.
        if (snap.commitKind === 'COMPACT') continue;
        if (delta.every(e => e._KIND === 0)) {
          // Each added row is a distinct event, including repeated equal rows.
          for await (const after of stream(delta)) yield { snapshotId: id, kind: 'insert', before: null, after: after as R };
        } else {
          const before = await rows(delta.filter(e => e._KIND === 1));
          const afterRows = await rows(delta.filter(e => e._KIND === 0));
          yield* diff(this.schema, before, afterRows, id, signal);
        }
      } else if (snap.commitKind === 'APPEND' && delta.every(e => e._KIND === 0)) {
        replay ??= replayAppends<R>(this.#io, this.schema, live.values(), schemas, signal);
        for (const entry of delta) applyEntry(live, entry);
        yield* replay(delta, id);
      } else {
        // File retirement can expose a previous version. Rebuild from the new inventory on demand.
        replay = undefined;
        const group = (e: Entry) => groupKey(e._PARTITION, e._BUCKET);
        const touched = new Set(delta.map(group));
        const affected = () => [...live.values()].filter(e => touched.has(group(e)));
        const before = affected();
        for (const entry of delta) applyEntry(live, entry);
        if (snap.commitKind !== 'COMPACT') {
          yield* diff(this.schema, await rows(before), await rows(affected()), id, signal);
        }
      }
    }
  }

  async *watch(options: WatchOptions = {}): AsyncGenerator<Change<R>> {
    let after = options.after ?? this.snapshotId;
    let cursor = after === this.snapshotId ? this.snapshot : undefined;
    const ms = options.intervalMs ?? 1000;
    check(Number.isSafeInteger(ms) && ms > 0 && ms <= 2147483647, 'Invalid polling interval');
    for (;;) {
      options.signal?.throwIfAborted();
      const latest = await this.refresh();
      if (cursor) {
        check(latest.snapshotId >= cursor.id, 'History moved behind the watch cursor. Refresh before replaying.', 'CONFLICT');
        const stored = latest.snapshotId === cursor.id ? latest.snapshot! : await snapshotAt(this.#io, cursor.id);
        checkCheckpoint(cursor, stored, cursor === this.snapshot && this.#tagged);
      }
      yield* latest.changes(after, options.signal);
      after = latest.snapshotId;
      cursor = latest.snapshot;
      await delay(ms, undefined, { signal: options.signal });
    }
  }
}

export async function createTable<const S extends Shape>(
  location: Location, shape: S, options: CreateOptions<NoInfer<keyof S & string>> = {},
): Promise<Table<Infer<S>>> {
  const io = storage(location);
  const schema = newSchema(shape, options);
  check(!(await ids(io, 'schema')).length && !(await ids(io, 'snapshot')).length,
    'Table already exists', 'ALREADY_EXISTS');
  await createFile(io, 'schema/schema-0', json(schema));
  return new Table<Infer<S>>(io, schema);
}

export async function openTable<R extends Row = Row>(location: Location, options: OpenOptions = {}): Promise<Table<R>> {
  const io = storage(location);
  const { snapshotId, tag, asOf } = options;
  const historical = snapshotId !== undefined || tag !== undefined || asOf !== undefined;
  const snap = await resolveSnapshot(io, snapshotId, tag, asOf);
  const schemaId = historical ? snap?.schemaId : (await ids(io, 'schema')).at(-1);
  if (snap) valid(schemaId !== undefined && schemaId >= snap.schemaId, 'Missing schema for snapshot ' + snap.id);
  check(schemaId !== undefined, 'Paimon table not found', 'NOT_FOUND');
  return new Table<R>(io, await schemaAt(io, schemaId), snap, tag !== undefined);
}

export type { Name as ColumnName };
