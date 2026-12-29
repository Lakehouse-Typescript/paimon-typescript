import assert from 'node:assert/strict';
import test from 'node:test';
import { createTable, MemoryStorage, openTable, s } from 'paimon-typescript';

const rows = [{ region: 'eu', id: 1, qty: 1 }, { region: 'eu', id: 2, qty: 2 }];
const writes = {
  append: (table, options) => table.append(rows, options),
  upsert: (table, options) => table.upsert(rows, options),
  overwrite: (table, options) => table.overwrite(rows, options),
  overwritePartitions: (table, options) => table.overwritePartitions(rows, options),
  update: (table, options) => table.update({}, { qty: 3 }, options),
  delete: (table, options) => table.delete({ region: 'eu' }, options),
  compact: (table, options) => table.compact(options),
};

for (const fileFormat of ['parquet', 'avro']) {
  async function setup(io) {
    const empty = await createTable(io, { region: s.string(), id: s.int(), qty: s.int() }, {
      primaryKey: ['region', 'id'], partitionBy: 'region', fileFormat,
    });
    return empty.upsert(rows);
  }

  test(fileFormat + ' writes bind the submitted checkpoint and file size to the same batch', async () => {
    for (const [name, write] of Object.entries(writes)) {
      const io = new MemoryStorage();
      const base = await setup(io);
      const options = { properties: { offset: '20' }, maxRowsPerFile: 1 };
      const pending = write(base, options);
      options.properties.offset = '40';
      options.properties = { offset: '60' };
      options.maxRowsPerFile = 2;
      await pending;
      const next = await openTable(io);
      assert.deepEqual(next.snapshot.properties, { offset: '20' }, name);
      const oldPaths = new Set((await base.plan()).map(f => f.path));
      const fresh = (await next.plan()).filter(f => !oldPaths.has(f.path));
      assert.deepEqual(fresh.map(f => f.rowCount), [1, 1], name);
    }
  });

  test(fileFormat + ' replacing a signal leaves the original write cancellable', async () => {
    const io = new MemoryStorage();
    const base = await setup(io);
    for (const [name, write] of Object.entries(writes)) {
      const controller = new AbortController();
      const options = { signal: controller.signal };
      const pending = write(base, options);
      options.signal = new AbortController().signal;
      const reason = new Error('stop ' + name);
      controller.abort(reason);
      await assert.rejects(pending, error => error === reason, name);
    }
    assert.equal((await openTable(io)).snapshotId, base.snapshotId);
    assert.deepEqual(await base.read(), rows);
  });
}

test('write options and commit properties are read once, before callbacks', async () => {
  const table = await (await createTable(new MemoryStorage(), { id: s.int() })).append([{ id: 1 }]);
  const reads = { properties: 0, source: 0, cap: 0, signal: 0 };
  const options = {
    get properties() { reads.properties++; return { get source() { return String(++reads.source); } }; },
    get maxRowsPerFile() { return ++reads.cap; },
    get signal() { reads.signal++; return undefined; },
  };
  const once = { properties: 1, source: 1, cap: 1, signal: 1 };
  const next = await table.update({}, row => {
    assert.deepEqual(reads, once);
    return { id: row.id + 1 };
  }, options);
  assert.deepEqual(reads, once);
  assert.deepEqual((await next.refresh()).snapshot.properties, { source: '1' });
});

test('invalid checkpoint metadata fails before scanning or publishing', async () => {
  const io = new MemoryStorage();
  const table = await (await createTable(io, { id: s.int() })).append([{ id: 1 }]);
  for (const properties of [new Map(), ['x'], 'x', { offset: 2 }, { [Symbol()]: 'hidden' }]) {
    await assert.rejects(table.update({}, () => assert.fail('unexpected callback'), { properties }),
      { code: 'INVALID_ARGUMENT' });
  }
  assert.equal((await openTable(io)).snapshotId, table.snapshotId);
});
