import { setTimeout as delay } from 'node:timers/promises';
import { diff, type Change } from './changes.js';
import { check, observeRejectedInputs, requireSynchronous } from './errors.js';
import { changeSchema, type SchemaChange } from './evolution.js';
import { applyEntry, deltaEntries, identity, inventory, type DataFile, type Entry, type Inventory } from './manifest.js';
import { freeze, ids, json, resolveSnapshot, schemaAt, snapshotAt, type OpenOptions, type Snapshot } from './metadata.js';
import { merged, planFiles, query, scan, type Predicate, type ReadOptions } from './read.js';
import { replayAppends } from './replay.js';
import { newSchema, select, type CreateOptions, type Infer, type Input, type Row, type Shape, type TableSchema } from './schema.js';
import { component, createFile, storage, type Location, type Storage } from './storage.js';
import { copyValue, isColumnRecord, normalizeRow } from './values.js';
import { assertCurrent, captureWriteOptions, commit, groupKey,
  type CapturedWriteOptions, type Mutation, type Removal, type WriteOptions } from './write.js';

type Name<R extends Row> = keyof R & string;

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
  #inventory: Promise<Inventory> | undefined;

  /** @internal */
  constructor(io: Storage, schema: TableSchema, snapshot?: Snapshot) {
    this.#io = io;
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
    return (await planFiles(this.#io, this.schema, (await this.#files()).files, q.possible)).map(p => p.file);
  }
  async *scan<K extends Name<R> = Name<R>>(options: ReadOptions<R, K> = {}): AsyncGenerator<Pick<R, K>> {
    // The first pull owns the selection, including while the inventory loads.
    const q = query(this.schema, options);
    yield* scan<R, K>(this.#io, this.schema, (await this.#files()).files, q);
  }
  async read<K extends Name<R> = Name<R>>(options: ReadOptions<R, K> = {}): Promise<Pick<R, K>[]> {
    return Array.fromAsync(this.scan(options));
  }
  async count(where?: Predicate<R>): Promise<number> {
    if (where === undefined && !this.schema.primaryKeys.length) {
      return (await this.plan()).reduce((n, f) => n + f.rowCount, 0);
    }
    let count = 0;
    for await (const _ of this.scan({ columns: [], ...(where !== undefined && { where }) })) count++;
    return count;
  }
  async get(key: Partial<R>): Promise<R | undefined> {
    const names = this.schema.primaryKeys;
    check(names.length && names.length === Object.keys(key).length && names.every(n => Object.hasOwn(key, n)),
      'Provide exactly the primary key columns');
    return (await this.read({ where: key, limit: 1 }))[0] as R | undefined;
  }

  async #write(mutations: Mutation[], remove: Removal, kind: Snapshot['commitKind'], options: CapturedWriteOptions) {
    try {
      options.signal?.throwIfAborted();
      // Capture caller-owned rows, including nested values, before the first await.
      for (const mutation of mutations) mutation.row = normalizeRow(this.schema.fields, mutation.row);
    } catch (error) {
      observeRejectedInputs(mutations);
      throw error;
    }
    const snap = await commit(this.#io, this.schema, this.snapshot, await this.#files(), mutations, remove, kind, options);
    return new Table<R>(this.#io, this.schema, snap);
  }
  async #insert(rows: readonly Input<R>[], mode: 'append' | 'upsert' | 'all' | 'partitions', input: WriteOptions) {
    const mutations: Mutation[] = [];
    let options: CapturedWriteOptions;
    try {
      options = captureWriteOptions(input);
      if (mode === 'upsert') check(this.schema.primaryKeys.length, 'Upsert requires a primary key');
      if (mode === 'partitions') check(this.schema.partitionKeys.length, 'Expected a partitioned table');
      check(Array.isArray(rows), 'Expected an array of rows');
      const count = rows.length;
      for (let i = 0; i < count; i++) {
        check(Object.hasOwn(rows, i), 'Missing row at index ' + i);
        mutations.push({ row: rows[i]!, kind: 0 });
      }
    } catch (error) {
      observeRejectedInputs([mutations, rows]);
      throw error;
    }
    return mode === 'append' || mode === 'upsert'
      ? this.#write(mutations, [], 'APPEND', options)
      : this.#write(mutations, mode, 'OVERWRITE', options);
  }
  append(rows: readonly Input<R>[], options: WriteOptions = {}): Promise<Table<R>> {
    return this.#insert(rows, 'append', options);
  }
  upsert(rows: readonly Input<R>[], options: WriteOptions = {}): Promise<Table<R>> {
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
    const plans = await planFiles(this.#io, this.schema, (await this.#files()).files, q.possible);
    const remove: Entry[] = [];
    const changes: Mutation[] = [];
    const keyed = this.schema.primaryKeys.length > 0;
    if (keyed) {
      for await (const { row, kind } of merged(this.#io, this.schema, plans, q.fields, options.signal)) {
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
    const plans = await planFiles(this.#io, this.schema, files, () => true);
    const rows: Mutation[] = [];
    for await (const rec of merged(this.#io, this.schema, plans, this.schema.fields, options.signal)) {
      // Ordering fields can keep a late insert older than a delete even after compaction.
      if (rec.kind % 2 === 0 || this.schema.options['sequence.field']) rows.push(rec);
    }
    return this.#write(rows, files, 'COMPACT', options);
  }
  async alter(...changes: SchemaChange[]): Promise<Table> {
    const schema = changeSchema(this.schema, changes);
    await assertCurrent(this.#io, this.schema, this.snapshot);
    await createFile(this.#io, 'schema/schema-' + schema.id, json(schema), true);
    return new Table(this.#io, schema, this.snapshot);
  }

  /** Logical changes for (after, this.snapshotId], projected onto this handle's schema. */
  async *changes(after = 0, signal?: AbortSignal): AsyncGenerator<Change<R>> {
    check(Number.isSafeInteger(after) && after >= 0 && after <= this.snapshotId, 'Invalid starting snapshot');
    signal?.throwIfAborted();
    if (after === this.snapshotId) return;
    const history = new Set(await ids(this.#io, 'snapshot'));
    const live = new Map<string, Entry>();
    const keyed = this.schema.primaryKeys.length > 0;
    let replay: ReturnType<typeof replayAppends<R>> | undefined;
    if (after) {
      check(history.has(after), 'Missing snapshot ' + after + ' in change range', 'NOT_FOUND');
      if (keyed) {
        const initial = await inventory(this.#io, await snapshotAt(this.#io, after));
        for (const entry of initial.files) live.set(identity(entry), entry);
      }
    }
    const all = query<R>(this.schema, signal ? { signal } : {});
    const rows = (entries: Entry[]) =>
      Array.fromAsync(scan<R, Name<R>>(this.#io, this.schema, entries, all)) as Promise<R[]>;
    for (let id = after + 1; id <= this.snapshotId; id++) {
      signal?.throwIfAborted();
      check(history.has(id), 'Missing snapshot ' + id + ' in change range', 'NOT_FOUND');
      const snap = await snapshotAt(this.#io, id);
      const delta = await deltaEntries(this.#io, snap);
      if (!keyed) {
        // Append tables need just the files retired and introduced by this commit.
        if (snap.commitKind !== 'COMPACT') {
          const before = await rows(delta.filter(e => e._KIND === 1));
          const afterRows = await rows(delta.filter(e => e._KIND === 0));
          yield* diff(this.schema, before, afterRows, id, signal);
        }
      } else if (snap.commitKind === 'APPEND' && delta.every(e => e._KIND === 0)) {
        replay ??= replayAppends<R>(this.#io, this.schema, live.values(), signal);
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
    const ms = options.intervalMs ?? 1000;
    check(Number.isSafeInteger(ms) && ms > 0 && ms <= 2147483647, 'Invalid polling interval');
    for (;;) {
      options.signal?.throwIfAborted();
      const latest = await this.refresh();
      yield* latest.changes(after, options.signal);
      after = latest.snapshotId;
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
  check(schemaId !== undefined, 'Paimon table not found', 'NOT_FOUND');
  return new Table<R>(io, await schemaAt(io, schemaId), snap);
}
