import assert from 'node:assert/strict';
import test from 'node:test';
import { createTable, MemoryStorage, s } from 'paimon-typescript';
import { json, snapshotAt } from '../dist/metadata.js';

for (const fileFormat of ['avro', 'parquet']) {
  test(fileFormat + ' exact readback recovers lost replies through creation, evolution, publication and tagging', async () => {
    const io = new MemoryStorage();
    const create = io.create.bind(io);
    io.create = async (path, bytes) => {
      if (!await create(path, bytes)) return false;
      throw new Error('reply lost at ' + path);
    };
    const empty = await createTable(io, { id: s.int() }, { fileFormat });
    const evolved = await empty.alter({ add: 'note', column: s.nullable(s.string()) });
    const rows = [{ id: 1, note: 'a' }, { id: 2, note: null }];
    const table = await evolved.append(rows, { maxRowsPerFile: 1 });
    await table.createTag('first');
    assert.deepEqual(await (await table.at('first')).read(), rows);
    await assert.rejects(table.createTag('first'), { code: 'ALREADY_EXISTS' });
    assert.equal((await table.history()).length, 1);
  });
}

test('retried conditional writes can recover generated files and a complete matching snapshot', async () => {
  const io = new MemoryStorage();
  const empty = await createTable(io, { id: s.int() });
  const create = io.create.bind(io);
  io.create = async (path, bytes) => {
    await create(path, bytes);
    return create(path, bytes);
  };
  const table = await empty.append([{ id: 1 }]);
  assert.deepEqual(await (await table.refresh()).read(), [{ id: 1 }]);
  await assert.rejects(table.alter({ comment: 'shared name' }), { code: 'CONFLICT' });
});

test('a same-size mismatch preserves the original error and leaves the unrelated object intact', async () => {
  const io = new MemoryStorage();
  const empty = await createTable(io, { id: s.int() });
  const create = io.create.bind(io);
  const reason = new Error('response unavailable');
  let other;
  io.create = async (path, bytes) => {
    if (!other && path.endsWith('.parquet')) {
      const changed = Uint8Array.from(bytes);
      changed[changed.length - 1] ^= 1;
      other = { path, changed };
      await create(path, changed);
      throw reason;
    }
    return create(path, bytes);
  };
  await assert.rejects(empty.append([{ id: 1 }, { id: 2 }], { maxRowsPerFile: 1 }), error => error === reason);
  assert.deepEqual(await io.read(other.path), other.changed);
  assert.equal((await io.list('bucket-0')).length, 1);
  assert.deepEqual(await io.list('snapshot'), []);
});

test('readback verifies content without claiming ownership during rollback', async () => {
  const io = new MemoryStorage();
  const empty = await createTable(io, { id: s.int() });
  const create = io.create.bind(io);
  let uncertain;
  io.create = async (path, bytes) => {
    if (path.startsWith('manifest/')) throw new Error('failed manifest');
    const success = await create(path, bytes);
    if (!uncertain) {
      uncertain = path;
      return false;
    }
    return success;
  };
  await assert.rejects(empty.append([{ id: 1 }, { id: 2 }], { maxRowsPerFile: 1 }), /failed manifest/);
  assert.deepEqual(await io.list('bucket-0'), [uncertain.split('/').at(-1)]);
  assert.deepEqual(await io.list('snapshot'), []);
});

test('a matching snapshot UUID alone cannot acknowledge a different checkpoint', async () => {
  const io = new MemoryStorage();
  const empty = await createTable(io, { id: s.int() });
  const create = io.create.bind(io);
  io.create = async (path, bytes) => {
    const created = await create(path, bytes);
    if (path === 'snapshot/snapshot-1') {
      await io.replace(path, json({ ...await snapshotAt(io, 1), properties: { offset: '10' } }));
      throw new Error('uncertain publication');
    }
    return created;
  };
  await assert.rejects(empty.append([{ id: 1 }], { properties: { offset: '11' } }), /uncertain publication/);
  const current = await empty.refresh();
  assert.deepEqual(current.snapshot.properties, { offset: '10' });
  assert.deepEqual(await current.read(), [{ id: 1 }]);
});

test('bounded uploads settle on failure and keep input order across batches', async () => {
  const io = new MemoryStorage();
  const empty = await createTable(io, { id: s.int() }, { fileFormat: 'avro' });
  const rows = Array.from({ length: 9 }, (_, id) => ({ id }));
  const create = io.create.bind(io);
  let count = 0, active = 0, peak = 0;
  io.create = async (path, bytes) => {
    if (!path.endsWith('.avro')) return create(path, bytes);
    const index = count++;
    peak = Math.max(peak, ++active);
    try {
      if (index === 0) throw new Error('failed upload');
      if (index % 2 === 0 || index < 4) await new Promise(resolve => setImmediate(resolve));
      return await create(path, bytes);
    } finally { active--; }
  };
  await assert.rejects(empty.append(rows, { maxRowsPerFile: 1 }), /failed upload/);
  assert.equal(active, 0);
  assert.equal(count, 4);
  assert.deepEqual(await io.list('bucket-0'), []);
  const table = await empty.append(rows, { maxRowsPerFile: 1 });
  assert.deepEqual(await table.read(), rows);
  assert.ok(peak > 1 && peak <= 4);
});

test('a stale handle checks the end of a restored history before delivering changes', async () => {
  const io = new MemoryStorage();
  const first = await (await createTable(io, { id: s.int() })).append([{ id: 1 }]);
  const second = await first.append([{ id: 2 }]);
  const restored = { ...first.snapshot, id: 2, uuid: 'restored' };
  await io.replace('snapshot/snapshot-2', json(restored));
  assert.deepEqual(await second.read(), [{ id: 1 }, { id: 2 }]);
  assert.deepEqual(await (await second.refresh()).read(), [{ id: 1 }]);
  await assert.rejects(second.changes().next(), { code: 'CONFLICT' });
  await assert.rejects(second.changes(1).next(), { code: 'CONFLICT' });
  await assert.rejects(second.watch({ signal: AbortSignal.timeout(500) }).next(), { code: 'CONFLICT' });
  await (await second.refresh()).append([{ id: 3 }]);
  await assert.rejects(second.watch().next(), { code: 'CONFLICT' });
});

for (const keyed of [false, true]) {
  test((keyed ? 'keyed watch' : 'append replay') + ' rejects a restored suffix while paused between changes', async () => {
    const io = new MemoryStorage();
    const empty = await createTable(io, { id: s.int() }, { fileFormat: 'avro', ...(keyed && { primaryKey: 'id' }) });
    const first = await empty.append([{ id: 1 }]);
    const original = await (await first.append([{ id: 2 }])).append([{ id: 3 }]);
    const feed = keyed ? empty.watch({ intervalMs: 1, signal: AbortSignal.timeout(2000) }) : original.changes();
    assert.equal((await feed.next()).value.after.id, 1);
    await io.remove('snapshot/snapshot-3');
    await io.remove('snapshot/snapshot-2');
    const restored = await (await first.append([{ id: 22 }])).append([{ id: 33 }]);
    await assert.rejects(feed.next(), { code: 'CONFLICT' });
    assert.deepEqual((await Array.fromAsync(restored.changes(1))).map(event => event.after.id), [22, 33]);
  });
}

test('replay verifies bounded metadata batches and reads data files on demand', async () => {
  const io = new MemoryStorage();
  let table = await createTable(io, { id: s.int() }, { fileFormat: 'avro' });
  for (let id = 1; id <= 40; id++) table = await table.append([{ id }]);
  const read = io.read.bind(io), list = io.list.bind(io);
  let snapshots = 0, files = 0, listings = 0;
  io.read = async path => {
    if (path.startsWith('snapshot/snapshot-')) snapshots++;
    if (path.endsWith('.avro')) files++;
    return read(path);
  };
  io.list = async path => {
    if (path === 'snapshot') listings++;
    return list(path);
  };
  const feed = table.changes();
  assert.equal((await feed.next()).value.after.id, 1);
  assert.equal(snapshots, 2);
  assert.equal(files, 1);
  assert.equal((await feed.next()).value.after.id, 2);
  assert.ok(snapshots < 40);
  assert.equal(files, 2);
  assert.deepEqual((await Array.fromAsync(feed)).map(event => event.after.id), Array.from({ length: 38 }, (_, i) => i + 3));
  assert.ok(snapshots <= 44);
  assert.equal(files, 40);
  assert.equal(listings, 0);
  await io.remove('snapshot/snapshot-20');
  await assert.rejects(Array.fromAsync(table.changes(19)), { code: 'NOT_FOUND' });
});

test('a watcher notices when its last delivered snapshot is replaced or rolled back', async () => {
  const io = new MemoryStorage();
  const empty = await createTable(io, { id: s.int() });
  const first = await empty.append([{ id: 1 }]);
  const watch = empty.watch({ intervalMs: 1, signal: AbortSignal.timeout(1000) });
  assert.equal((await watch.next()).value.after.id, 1);
  await io.replace('snapshot/snapshot-1', json({ ...first.snapshot, uuid: 'restored' }));
  await assert.rejects(watch.next(), { code: 'CONFLICT' });
  await io.remove('snapshot/snapshot-1');
  await assert.rejects(first.watch().next(), { code: 'CONFLICT' });
});

test('Java tag retention fields preserve checkpoint identity', async () => {
  const io = new MemoryStorage();
  const first = await (await createTable(io, { id: s.int() })).append([{ id: 1 }]);
  const tag = { ...first.snapshot, tagCreateTime: [2026, 1, 10, 2, 0], tagTimeRetained: 86400 };
  const expected = await Array.fromAsync(first.changes());
  await io.create('tag/tag-daily', json(tag));
  assert.deepEqual(await Array.fromAsync((await first.at('daily')).changes()), expected);
  delete tag.uuid;
  delete tag.writerVersion;
  delete tag.tagCreateTime;
  delete tag.tagTimeRetained;
  await io.create('tag/tag-legacy', json(tag));
  const legacy = await first.at('legacy');
  assert.deepEqual(await Array.fromAsync(legacy.changes()), expected);
  await io.replace('snapshot/snapshot-1', json({ ...first.snapshot, commitUser: 'other' }));
  await assert.rejects(legacy.changes().next(), { code: 'CONFLICT' });
});

test('a handle shares successful plans across lookups and keeps its cached file metadata private', async () => {
  const io = new MemoryStorage();
  const empty = await createTable(io, { region: s.string(), id: s.int(), label: s.string() },
    { primaryKey: ['region', 'id'], partitionBy: 'region', bucket: 2 });
  const key = { region: 'a', id: 1 };
  const first = await empty.append([{ ...key, label: 'row' }]);
  const table = await first.alter({ rename: 'label', to: 'note' });
  const read = io.read.bind(io);
  let schemas = 0;
  io.read = async path => {
    if (path === 'schema/schema-0' && ++schemas === 1) throw new Error('try again');
    return read(path);
  };
  await assert.rejects(table.plan(), /try again/);
  const [[file], [copy]] = await Promise.all([table.plan(), table.plan()]);
  file.partition.region = 'different';
  file.path = 'other';
  file.rowCount = 100;
  assert.deepEqual((await table.plan())[0], copy);
  assert.deepEqual(await table.get(key), { ...key, note: 'row' });
  assert.equal(await table.count(key), 1);
  assert.equal(schemas, 2);
  assert.deepEqual(await (await table.refresh()).get(key), { ...key, note: 'row' });
  assert.equal(schemas, 3);
});
