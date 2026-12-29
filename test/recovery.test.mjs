import assert from 'node:assert/strict';
import test from 'node:test';
import { readAvro, writeAvro } from 'avro-type';
import { createTable, MemoryStorage, openTable, s } from 'paimon-typescript';
import manifestList from '../dist/manifest-list.json' with { type: 'json' };
import { json } from '../dist/metadata.js';

const conflict = { code: 'CONFLICT' };
const corrupt = { code: 'CORRUPT_DATA' };

async function files(io) {
  return [...await io.list('bucket-0'), ...await io.list('manifest')].sort();
}

test('writing checks the stored schema even when its ID is reused during staging', async () => {
  const io = new MemoryStorage();
  const table = await createTable(io, { id: s.int(), note: s.nullable(s.string()) });
  const replacement = structuredClone(table.schema);
  replacement.fields[1].name = 'description';
  const create = io.create.bind(io);
  io.create = async (path, bytes) => {
    if (path.endsWith('.parquet')) await io.replace('schema/schema-0', json(replacement));
    return create(path, bytes);
  };
  await assert.rejects(table.append([{ id: 1, note: 'original' }]), conflict);
  await assert.rejects(table.alter({ comment: 'old' }), conflict);
  assert.deepEqual(await files(io), []);
  assert.deepEqual(await io.list('snapshot'), []);
  assert.deepEqual((await table.refresh()).schema, replacement);
});

test('a snapshot ahead of the last available schema cannot be overwritten as an older table', async () => {
  const io = new MemoryStorage();
  const table = await createTable(io, { id: s.int() });
  const revised = await table.alter({ add: 'amount', column: s.nullable(s.bigint()) });
  const committed = await revised.append([{ id: 1, amount: 3n }]);
  await io.remove('schema/schema-1');
  await assert.rejects(openTable(io), corrupt);
  await assert.rejects(committed.overwrite([]), conflict);
  await io.create('schema/schema-1', json(revised.schema));
  assert.deepEqual(await (await openTable(io)).read(), [{ id: 1, amount: 3n }]);
});

test('restored snapshots check the base inventory and signed delta row counts', async () => {
  const io = new MemoryStorage();
  const first = await (await createTable(io, { id: s.int() })).append([{ id: 1 }]);
  const next = await first.append([{ id: 2 }]);
  await next.plan();
  const replace = patch => io.replace('snapshot/snapshot-2', json({ ...next.snapshot, ...patch }));
  await replace({
    baseManifestList: first.snapshot.baseManifestList,
    baseManifestListSize: first.snapshot.baseManifestListSize,
  });
  await assert.rejects(next.append([{ id: 3 }]), conflict);
  const missing = await openTable(io);
  await assert.rejects(missing.read(), corrupt);
  await assert.rejects(missing.count(), corrupt);
  await assert.rejects(missing.compact(), corrupt);
  await replace({ deltaRecordCount: 0 });
  const inconsistent = await openTable(io);
  await assert.rejects(inconsistent.plan(), corrupt);
  await assert.rejects(Array.fromAsync(inconsistent.changes(1)), corrupt);
  await replace({ totalRecordCount: 1.5 });
  await assert.rejects(openTable(io), corrupt);
  await replace({ commitKind: 'UNKNOWN' });
  await assert.rejects(openTable(io), { code: 'UNSUPPORTED' });
  await replace({});
  const cleared = await next.overwrite([]);
  assert.equal(cleared.snapshot.deltaRecordCount, -2);
  assert.deepEqual(await cleared.read(), []);
  assert.equal((await Array.fromAsync(cleared.changes(2))).length, 2);
});

test('manifest additions and deletions must each agree with the declared counts', async () => {
  const io = new MemoryStorage();
  const first = await (await createTable(io, { id: s.int() })).append([{ id: 1 }]);
  const path = 'manifest/' + first.snapshot.deltaManifestList;
  const [entry] = readAvro(await io.read(path)).records;
  const bytes = writeAvro(manifestList, [{ ...entry, _NUM_ADDED_FILES: 0n, _NUM_DELETED_FILES: 1n }]);
  await io.replace(path, bytes);
  await io.replace('snapshot/snapshot-1', json({ ...first.snapshot, deltaManifestListSize: bytes.length }));
  const table = await openTable(io);
  await assert.rejects(table.read(), corrupt);
  await assert.rejects(Array.fromAsync(table.changes()), corrupt);
});

test('failed compaction waits for both manifest lists and removes only newly staged files', async () => {
  const io = new MemoryStorage();
  const first = await (await createTable(io, { id: s.int() })).append([{ id: 1 }, { id: 2 }]);
  const before = await files(io);
  const create = io.create.bind(io);
  io.create = async (path, bytes) => {
    if (path.startsWith('manifest/manifest-list-')) {
      if (path.endsWith('-1')) throw new Error('list unavailable');
      await new Promise(resolve => setImmediate(resolve));
    }
    return create(path, bytes);
  };
  await assert.rejects(first.compact({ maxRowsPerFile: 1 }), /list unavailable/);
  assert.deepEqual(await files(io), before);
  assert.deepEqual(await (await first.refresh()).read(), [{ id: 1 }, { id: 2 }]);
});

test('a losing writer removes its own outputs and keeps the winning snapshot readable', async () => {
  const io = new MemoryStorage();
  const first = await (await createTable(io, { id: s.int() })).append([{ id: 1 }]);
  const create = io.create.bind(io);
  const staged = [];
  io.create = async (path, bytes) => {
    if (path === 'snapshot/snapshot-2') {
      io.create = create;
      await first.append([{ id: 2 }]);
    } else staged.push(path);
    return create(path, bytes);
  };
  await assert.rejects(first.overwrite([{ id: 3 }]), conflict);
  assert.equal(staged.length, 4);
  for (const path of staged) await assert.rejects(io.read(path), { code: 'NOT_FOUND' });
  assert.deepEqual(await (await first.refresh()).read(), [{ id: 1 }, { id: 2 }]);
});

test('cancellation between data files discards only the completed part of the batch', async () => {
  const io = new MemoryStorage();
  const first = await (await createTable(io, { id: s.int() })).append([{ id: 1 }]);
  const before = await files(io);
  const create = io.create.bind(io);
  const controller = new AbortController();
  const reason = new Error('stop');
  io.create = async (path, bytes) => {
    const written = await create(path, bytes);
    if (path.endsWith('.parquet')) controller.abort(reason);
    return written;
  };
  await assert.rejects(first.append([{ id: 2 }, { id: 3 }], { maxRowsPerFile: 1, signal: controller.signal }),
    error => error === reason);
  assert.deepEqual(await files(io), before);
  assert.equal((await first.refresh()).snapshotId, 1);
});

test('an unreadable publication receipt keeps the data for a later refresh', async () => {
  const io = new MemoryStorage();
  const table = await createTable(io, { id: s.int() });
  const create = io.create.bind(io);
  const read = io.read.bind(io);
  io.create = async (path, bytes) => {
    const ok = await create(path, bytes);
    if (path === 'snapshot/snapshot-1') {
      io.read = async () => { throw new Error('offline'); };
      throw new Error('lost response');
    }
    return ok;
  };
  await assert.rejects(table.append([{ id: 1 }]), /lost response/);
  io.read = read;
  assert.deepEqual(await (await table.refresh()).read(), [{ id: 1 }]);
});
