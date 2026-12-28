import assert from 'node:assert/strict';
import test from 'node:test';
import { createTable, MemoryStorage, s } from 'paimon-typescript';

const invalid = { code: 'INVALID_ARGUMENT' };
const item = s.row({ label: s.nullable(s.string()) });
const fields = {
  id: s.nullable(s.long()), detail: s.nullable(item),
  lines: s.nullable(s.array(item)), notes: s.nullable(s.map(s.string(), item)),
};

for (const fileFormat of ['parquet', 'avro']) {
  test(fileFormat + ' validates the complete batch before staging an append or overwrite', async () => {
    const io = new MemoryStorage();
    const table = await (await createTable(io, fields, { fileFormat })).append([{ id: 1n }]);
    const original = await table.read();
    const before = await io.list('bucket-0');
    for (const row of [new Map(), new Set(), new Date(), Promise.resolve({ id: 2n }), new Uint8Array(),
      Object.create({ id: 2n }), Object.defineProperty({}, 'id', { value: 2n }), { [Symbol('id')]: 2n }]) {
      await assert.rejects(table.append([row]), invalid);
      await assert.rejects(table.overwrite([{ id: 2n }, row], { maxRowsPerFile: 1 }), invalid);
    }
    for (const batch of [new Array(1), new Uint8Array(), new Set(), { map: () => [] }]) {
      await assert.rejects(table.overwrite(batch), invalid);
    }
    assert.deepEqual(await io.list('bucket-0'), before);
    assert.equal((await table.refresh()).snapshotId, table.snapshotId);
    assert.deepEqual(await (await table.refresh()).read(), original);
    const record = Object.assign(Object.create(null), { id: 3n, detail: Object.create(null) });
    const next = await table.overwrite([record, {}]);
    assert.deepEqual(await next.read(), [
      { id: 3n, detail: { label: null }, lines: null, notes: null },
      { id: null, detail: null, lines: null, notes: null },
    ]);
    assert.equal(await (await next.overwrite([])).count(), 0);
  });

  test(fileFormat + ' checks nested rows in updates, upserts and partition replacement', async () => {
    const table = await (await createTable(new MemoryStorage(), { region: s.string(), ...fields },
      { primaryKey: ['region', 'id'], partitionBy: 'region', fileFormat })).upsert([{ region: 'EU', id: 1n }]);
    for (const [patch, path] of [
      [{ detail: new Map() }, /detail/],
      [{ lines: [{}, Promise.resolve({ label: 'B' })] }, /lines\[\]/],
      [{ notes: new Map([['key', new Date()]]) }, /notes\.value/],
    ]) {
      const error = { ...invalid, message: path };
      const rows = [{ region: 'EU', id: 1n, ...patch }];
      await assert.rejects(table.upsert(rows), error);
      await assert.rejects(table.overwritePartitions(rows), error);
      await assert.rejects(table.update({}, patch), error);
      await assert.rejects(table.update({}, () => patch), error);
    }
    assert.equal((await table.refresh()).snapshotId, table.snapshotId);
  });
}

test('a failed batch observes rejected inputs in later rows and nested collections', async () => {
  const table = await createTable(new MemoryStorage(), fields);
  const failed = () => Promise.reject(new Error('missing row'));
  const cyclic = { id: failed() };
  cyclic.self = cyclic;
  const rows = [new Date(), failed(), { lines: [failed()] }, { notes: new Map([['key', failed()]]) }, cyclic];
  await assert.rejects(table.overwrite(rows), invalid);
  await assert.rejects(table.append([{ get detail() { return failed(); } }]), invalid);
  await assert.rejects(table.upsert([failed()]), invalid);
  await assert.rejects(table.overwritePartitions([{ id: failed() }]), invalid);
  await assert.rejects(table.update({ unknown: 2 }, { id: failed() }), invalid);
  const map = new Map([['key', failed()]]);
  map.forEach = () => { throw new Error('masked validation error'); };
  await assert.rejects(table.append([map]), invalid);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal((await table.refresh()).snapshotId, 0);
});
