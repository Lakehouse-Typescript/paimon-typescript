import assert from 'node:assert/strict';
import test from 'node:test';
import { createTable, MemoryStorage, openTable, s } from 'paimon-typescript';

const key = 'offset/東京';
const initial = (io, keyed = false, fileFormat = 'parquet') => createTable(io, { id: s.bigint() },
  { fileFormat, ...(keyed && { primaryKey: 'id' }) });

for (const format of ['parquet', 'avro']) {
  for (const keyed of [false, true]) {
    const write = keyed ? 'upsert' : 'append';
    test(format + ' ' + write + ' checkpoints an empty delivery and survives compaction and schema changes', async () => {
      const io = new MemoryStorage();
      const start = await initial(io, keyed, format);
      assert.equal(await start.latestProperty(key), undefined);
      assert.equal((await start[write]([], { properties: { [key]: '0' } })).snapshotId, 0);
      const options = { commitEmpty: true, properties: { [key]: '9007199254740993' } };
      const pending = start[write]([], options);
      options.commitEmpty = false;
      options.properties[key] = 'old';
      const empty = await pending;
      assert.equal(empty.snapshotId, 1);
      assert.equal(empty.snapshot.totalRecordCount, 0);
      assert.equal(empty.snapshot.deltaRecordCount, 0);
      assert.deepEqual(await empty.plan(), []);
      assert.deepEqual(await Array.fromAsync(empty.changes()), []);
      const first = await empty[write]([{ id: 9007199254740993n }], { properties: { [key]: '9007199254740994' } });
      const checkpoint = await first[write]([], { commitEmpty: true, properties: { [key]: '9007199254740995' } });
      assert.equal(checkpoint.snapshotId, 3);
      assert.equal(checkpoint.snapshot.totalRecordCount, 1);
      assert.equal(checkpoint.snapshot.deltaRecordCount, 0);
      assert.deepEqual(await checkpoint.plan(), await first.plan());
      assert.deepEqual(await Array.fromAsync(checkpoint.changes(first.snapshotId)), []);
      await checkpoint.createTag('at-close');
      const compacted = await checkpoint.compact({ properties: { job: 'merge' } });
      await compacted.alter({ add: 'note', column: s.nullable(s.string()) });
      const restarted = await openTable(io);
      assert.equal(restarted.snapshotId, compacted.snapshotId);
      assert.deepEqual(await restarted.read(), [{ id: 9007199254740993n, note: null }]);
      assert.deepEqual(await restarted.latestProperty(key), { snapshotId: 3, value: '9007199254740995' });
      assert.deepEqual(await restarted.latestProperty('job'), { snapshotId: 4, value: 'merge' });
      assert.deepEqual(await (await restarted.at(1)).latestProperty(key), { snapshotId: 1, value: '9007199254740993' });
      assert.equal(await (await restarted.at('at-close')).latestProperty('job'), undefined);
      assert.equal(await restarted.latestProperty('constructor'), undefined);
      await assert.rejects(first[write]([], { commitEmpty: true }), { code: 'CONFLICT' });
    });
  }
}

test('current properties need no reads and older lookups stop before unrelated history', async () => {
  const io = new MemoryStorage();
  const first = await (await initial(io)).append([{ id: 1n }]);
  const second = await first.append([{ id: 2n }], { properties: { [key]: '' } });
  const third = await second.append([{ id: 3n }], { properties: { other: 'ok' } });
  await io.remove('snapshot/snapshot-1');
  const read = io.read.bind(io);
  const reads = [];
  io.read = path => { reads.push(path); return read(path); };
  assert.deepEqual(await third.latestProperty('other'), { snapshotId: 3, value: 'ok' });
  assert.deepEqual(reads, []);
  assert.deepEqual(await third.latestProperty(key), { snapshotId: 2, value: '' });
  assert.deepEqual(reads, ['snapshot/snapshot-2', 'snapshot/snapshot-3']);
  await assert.rejects(third.latestProperty('missing'), { code: 'NOT_FOUND' });
  await assert.rejects(third.latestProperty(''), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(third.latestProperty('other', AbortSignal.abort(new Error('stop'))), /stop/);
  await assert.rejects(third.append([], { commitEmpty: 'true' }), { code: 'INVALID_ARGUMENT' });
});

test('an invalid property or a restored head fails a historical lookup', async () => {
  const io = new MemoryStorage();
  const first = await (await initial(io)).append([{ id: 1n }], { properties: { [key]: '40' } });
  const second = await first.append([{ id: 2n }]);
  const path = 'snapshot/snapshot-2';
  const head = Buffer.from(await io.read(path)).toString();
  await io.replace(path, Buffer.from(head.replace(second.snapshot.uuid, 'other-generation')));
  await assert.rejects(second.latestProperty(key), { code: 'CONFLICT' });
  await io.replace(path, Buffer.from(head.replace('{', '{"properties":{"offset/東京":3},')));
  const restored = await openTable(io);
  await assert.rejects(restored.latestProperty(key), { code: 'CORRUPT_DATA' });
});
