import assert from 'node:assert/strict';
import test from 'node:test';
import { createTable, MemoryStorage, openTable, s } from 'paimon-typescript';
import { diff } from '../dist/changes.js';

function countReads(io) {
  const read = io.read.bind(io);
  const paths = [];
  io.read = async path => {
    if (/\.(parquet|avro)$/.test(path)) paths.push(path);
    return read(path);
  };
  return paths;
}

for (const fileFormat of ['parquet', 'avro']) {
  test(fileFormat + ' keyed replay reads each file once across repeated updates', async () => {
    const io = new MemoryStorage();
    let table = await createTable(io, { id: s.int(), revision: s.int() }, { primaryKey: 'id', fileFormat });
    const expected = [];
    let previous = null;
    for (let revision = 0; revision < 20; revision++) {
      const row = { id: 1, revision };
      table = await table.upsert([row]);
      expected.push({ snapshotId: revision + 1, kind: previous ? 'update' : 'insert', before: previous, after: row });
      previous = row;
    }
    const paths = countReads(io);
    assert.deepEqual(await Array.fromAsync(table.changes()), expected);
    assert.equal(paths.length, 20);
    assert.equal(new Set(paths).size, 20);
    paths.length = 0;
    assert.deepEqual(await Array.fromAsync(table.changes(10)), expected.slice(10));
    assert.equal(paths.length, 20);
    assert.equal(new Set(paths).size, 20);
  });

  test(fileFormat + ' change order matches full snapshot diffs across rewrites and late records', async () => {
    const io = new MemoryStorage();
    let table = await createTable(io, {
      region: s.string(), id: s.int(), revision: s.int(), label: s.string(),
    }, { primaryKey: ['region', 'id'], partitionBy: 'region', sequenceField: 'revision', fileFormat });
    const row = (region, id, revision, label = 'v' + revision) => ({ region, id, revision, label });
    const expected = [];
    async function apply(next) {
      const before = await table.read();
      table = await next;
      expected.push(...diff(table.schema, before, await table.read(), table.snapshotId));
    }
    await apply(table.upsert([row('b', 3, 1), row('a', 2, 1)]));
    await apply(table.upsert([row('a', 1, 5), row('a', 2, 5), row('b', 3, 5), row('b', 1, 5)], { maxRowsPerFile: 1 }));
    await apply(table.upsert([row('a', 1, 3), row('b', 1, 5, 'tie'), row('a', 2, 6)]));
    await apply(table.delete({ id: 1 }));
    await apply(table.upsert([row('a', 1, 2), row('b', 1, 6)]));
    await apply(table.compact());
    await apply(table.upsert([row('a', 1, 4), row('b', 3, 6)]));
    await apply(table.overwritePartitions([row('a', 3, 1)]));
    await apply(table.upsert([row('a', 1, 1), row('b', 3, 7)]));
    await apply(table.overwrite([]));
    await apply(table.upsert([row('a', 2, 1)]));
    assert.deepEqual(await Array.fromAsync(table.changes()), expected);
    assert.deepEqual(await Array.fromAsync(table.changes(2)), expected.filter(e => e.snapshotId > 2));
  });

  test(fileFormat + ' replay projects evolved rows and isolates nested values from consumers', async () => {
    const io = new MemoryStorage();
    const initial = await createTable(io, {
      id: s.int(), attrs: s.map(s.string(), s.array(s.bytes())),
    }, { primaryKey: 'id', fileFormat });
    const attrs = n => new Map([['key', [Uint8Array.of(n)]]]);
    const first = await initial.upsert([{ id: 1, attrs: attrs(1) }]);
    const evolved = await first.alter({ rename: 'attrs', to: 'details' }, { add: 'note', column: s.nullable(s.string()) });
    const next = await evolved.upsert([{ id: 1, details: attrs(2), note: 'new' }]);
    const it = next.changes();
    const row = (await it.next()).value.after;
    const original = { id: 1, details: attrs(1), note: null };
    assert.deepEqual(row, original);
    const bytes = row.details.get('key')[0];
    assert.equal(bytes.buffer.byteLength, bytes.byteLength);
    bytes.fill(50);
    row.details.clear();
    row.id = 2;
    assert.deepEqual((await it.next()).value, {
      kind: 'update', snapshotId: 2, before: original, after: { id: 1, details: attrs(2), note: 'new' },
    });
    assert.equal((await it.next()).done, true);
  });
}

test('keyed replay can be cancelled between changes in one snapshot', async () => {
  const io = new MemoryStorage();
  const first = await createTable(io, { id: s.int() }, { primaryKey: 'id' });
  const table = await first.append([{ id: 1 }, { id: 2 }]);
  const controller = new AbortController();
  const it = table.changes(0, controller.signal);
  assert.equal((await it.next()).value.after.id, 1);
  controller.abort();
  await assert.rejects(it.next(), { name: 'AbortError' });
  await assert.rejects(table.changes(0, controller.signal).next(), { name: 'AbortError' });
});

test('Java-generated keyed changes agree with the committed snapshots', async () => {
  const table = await openTable('test/fixtures/keyed');
  const first = await (await table.at(1)).read();
  const expected = [...diff(table.schema, [], first, 1), ...diff(table.schema, first, await table.read(), 2)];
  assert.deepEqual(await Array.fromAsync(table.changes()), expected);
});

test('append and overwrite feeds stop between buffered changes with the supplied reason', async () => {
  for (const options of [{}, { primaryKey: 'id' }]) {
    const empty = await createTable(new MemoryStorage(), { id: s.int() }, options);
    const first = await empty.append([{ id: 1 }, { id: 2 }]);
    const cleared = await first.overwrite([]);
    for (const [table, after, kind] of [[first, 0, 'insert'], [cleared, first.snapshotId, 'delete']]) {
      const stop = new AbortController();
      const events = table.changes(after, stop.signal);
      assert.equal((await events.next()).value.kind, kind);
      const reason = new Error('reader closed');
      stop.abort(reason);
      await assert.rejects(events.next(), error => error === reason);
    }
  }
});
