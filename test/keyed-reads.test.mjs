import assert from 'node:assert/strict';
import test from 'node:test';
import { createTable, MemoryStorage, openTable, s } from 'paimon-typescript';

async function changeLayout(io, table, options) {
  const schema = structuredClone(table.schema);
  schema.id++;
  Object.assign(schema.options, options);
  await io.create('schema/schema-' + schema.id, Buffer.from(JSON.stringify(schema)));
  return openTable(io);
}

for (const fileFormat of ['parquet', 'avro']) {
  test(fileFormat + ' keyed writes require one fixed bucket layout per partition', async () => {
    const io = new MemoryStorage();
    const table = await createTable(io, {
      region: s.string(), id: s.int(), rev: s.int(), price: s.int(),
    }, { primaryKey: ['region', 'id'], partitionBy: 'region', bucket: 2, sequenceField: 'rev', fileFormat });
    const row = { region: 'east', id: 7, rev: 1, price: 50 };
    const updated = { ...row, rev: 2, price: 75 };
    const initial = await table.upsert([row]);
    const current = await changeLayout(io, initial, { bucket: '17' });
    const error = { code: 'UNSUPPORTED', message: /bucket.*overwrite/i };
    const writes = [];
    const create = io.create.bind(io);
    io.create = async (name, bytes) => { writes.push(name); return create(name, bytes); };
    await assert.rejects(current.upsert([updated]), error);
    await assert.rejects(current.append([{ ...updated, region: 'west' }, updated]), error);
    await assert.rejects(current.update({ id: 7 }, { price: 75 }), error);
    await assert.rejects(current.delete({ id: 7 }), error);
    assert.deepEqual(writes, []);
    assert.deepEqual(await current.read(), [row]);

    const west = { ...row, region: 'west' };
    const extra = await current.upsert([west]);
    const replaced = await extra.overwritePartitions([updated]);
    assert.deepEqual(await replaced.get({ region: 'east', id: 7 }), updated);
    assert.deepEqual(await replaced.get({ region: 'west', id: 7 }), west);
    assert.deepEqual(await Array.fromAsync(replaced.changes(extra.snapshotId)),
      [{ kind: 'update', before: row, after: updated, snapshotId: replaced.snapshotId }]);
    assert.deepEqual(await (await replaced.delete({ region: 'east' })).read(), [west]);
    assert.deepEqual(await initial.read(), [row]);
  });

  test(fileFormat + ' a bucket key change also needs a full rewrite at the same bucket count', async () => {
    const io = new MemoryStorage();
    const initial = await createTable(io, { tenant: s.int(), id: s.int(), value: s.int() },
      { primaryKey: ['tenant', 'id'], bucketKey: 'tenant', bucket: 8, fileFormat });
    const row = { tenant: 3, id: 7, value: 2 };
    const first = await initial.upsert([row]);
    const next = await changeLayout(io, first, { 'bucket-key': 'id' });
    await assert.rejects(next.upsert([{ ...row, value: 3 }]), { code: 'UNSUPPORTED' });
    const compacted = await next.compact();
    assert.deepEqual(await compacted.read(), [row]);
    const latest = await compacted.upsert([{ ...row, value: 4 }]);
    assert.deepEqual(await latest.read(), [{ ...row, value: 4 }]);
  });

  test(fileFormat + ' partial key filters merge all versions before testing non-key values', async () => {
    const table = await createTable(new MemoryStorage(), {
      tenant: s.string(), id: s.bigint(), rev: s.int(), state: s.string(),
    }, { primaryKey: ['tenant', 'id'], sequenceField: 'rev', fileFormat });
    const big = 9007199254740993n;
    const a = { tenant: 'A', id: big, rev: 1, state: 'open' };
    const b = { ...a, id: big - 1n };
    const c = { ...a, tenant: 'B' };
    const first = await table.upsert([a, b, c]);
    const second = await first.upsert([{ ...a, rev: 3, state: 'done' }]);
    const third = await second.upsert([{ ...a, rev: 2 }]);
    const where = { tenant: 'A', state: 'open' };
    assert.deepEqual(await third.read({ where, columns: ['id'] }), [{ id: b.id }]);
    const updated = await third.update(where, { state: 'paid' });
    const deleted = await updated.delete({ id: big, state: 'open' });
    assert.deepEqual(await deleted.get({ tenant: 'A', id: big }), { ...a, rev: 3, state: 'done' });
    assert.deepEqual(await deleted.read({ where: { id: b.id } }), [{ ...b, state: 'paid' }]);
    assert.equal(await deleted.get({ tenant: 'B', id: big }), undefined);
    assert.equal(await deleted.count({ tenant: 'A' }), 2);
  });

  test(fileFormat + ' single bigint keys stay exact across a field rename and version replay', async () => {
    const io = new MemoryStorage();
    const initial = await createTable(io, { original: s.bigint(), price: s.int() },
      { primaryKey: 'original', bucket: 4, fileFormat });
    const id = 9007199254740993n;
    const first = await initial.upsert([{ original: id - 1n, price: 10 }, { original: id, price: 20 }]);
    const schema = structuredClone(first.schema);
    schema.id++;
    schema.fields[0].name = 'id';
    schema.primaryKeys = ['id'];
    await io.create('schema/schema-' + schema.id, Buffer.from(JSON.stringify(schema)));
    const renamed = await openTable(io);
    assert.deepEqual(await renamed.get({ id }), { id, price: 20 });
    const updated = await renamed.update({ id }, { price: 30 });
    assert.deepEqual(await updated.get({ id: id - 1n }), { id: id - 1n, price: 10 });
    assert.deepEqual(await Array.fromAsync(updated.changes(first.snapshotId)), [
      { snapshotId: updated.snapshotId, kind: 'update', before: { id, price: 20 }, after: { id, price: 30 } },
    ]);
  });
}

test('wide equality filters follow historical IDs, null bits and variable-length bounds', async () => {
  const io = new MemoryStorage();
  const padding = Object.fromEntries(Array.from({ length: 64 }, (_, i) => ['p' + i, s.nullable(s.int())]));
  const table = await createTable(io, { id: s.int(), ...padding, code: s.string(), score: s.nullable(s.int()) },
    { fileFormat: 'avro' });
  const first = await table.append([
    { id: 1, code: 'a very long string', score: null },
    { code: 'étoile du soir', id: 2, score: 2 },
  ], { maxRowsPerFile: 1 });
  const evolved = await first.alter({ rename: 'code', to: 'label' }, { widen: 'score', to: s.bigint() },
    { move: 'label', after: null });
  const next = await evolved.append([{ id: 3, label: 'étoile du soir', score: 3n }]);
  const where = { label: 'étoile du soir', score: 2n };
  assert.equal((await next.plan({ where })).length, 1);
  assert.deepEqual(await next.read({ where, columns: ['id'] }), [{ id: 2 }]);
  assert.deepEqual(await next.read({ where: { score: null }, columns: ['label'] }), [{ label: 'a very long string' }]);
  assert.deepEqual(await next.read({ where: { label: 'étoile du soir' }, columns: ['id'] }), [{ id: 2 }, { id: 3 }]);
  await assert.rejects(next.append([{ id: 4, label: 'extra', p0: null, missing: 1 }]), { code: 'INVALID_ARGUMENT' });
});
