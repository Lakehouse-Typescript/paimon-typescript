import assert from 'node:assert/strict';
import test from 'node:test';
import { createTable, MemoryStorage, openTable, s } from 'paimon-typescript';

test('typed ordering and bucket fields keep exact column names', async () => {
  const io = new MemoryStorage();
  const fields = { a: s.int(), b: s.int(), 'a,b': s.int(), ' a': s.int(), 'b ': s.int() };
  for (const [option, settings] of [
    ['sequenceField', { primaryKey: 'a' }],
    ['bucketKey', { bucket: 4 }],
  ]) {
    for (const input of ['a,b', ['a,b'], ' a', ['a', 'b '], '', [''], [null]]) {
      await assert.rejects(createTable(io, fields, { ...settings, [option]: input }),
        { code: 'INVALID_ARGUMENT', message: new RegExp(option) });
      assert.deepEqual(await io.list('schema'), []);
    }
  }
  const table = await createTable(io, fields, { primaryKey: 'a,b', sequenceField: ['a', 'b'] });
  const row = { a: 1, b: 2, 'a,b': 7, ' a': 0, 'b ': 0 };
  const current = await table.upsert([row]);
  const next = await current.upsert([{ ...row, b: 1 }]);
  assert.deepEqual(await next.get({ 'a,b': 7 }), row);
});

test('raw Paimon options still read comma-separated column lists', async () => {
  const io = new MemoryStorage();
  const table = await createTable(io, {
    shop: s.int(), id: s.int(), rev: s.int(), step: s.int(),
  }, {
    primaryKey: ['shop', 'id'], bucket: 4,
    options: { 'sequence.field': 'rev, step', 'bucket-key': 'shop, id' },
  });
  const row = { shop: 1, id: 2, rev: 3, step: 4 };
  await table.upsert([row, { ...row, step: 2 }, { ...row, rev: 2, step: 5 }]);
  assert.deepEqual(await (await openTable(io)).get({ shop: 1, id: 2 }), row);
});

test('Avro checks collection timestamp precision before creating or altering a table', async () => {
  const io = new MemoryStorage();
  const fields = [
    s.array(s.timestamp(7)),
    s.map(s.timestampLtz(8), s.string()),
    s.map(s.string(), s.nullable(s.timestamp(9))),
    s.array(s.row({ events: s.map(s.string(), s.array(s.timestampLtz(9))) })),
  ];
  const error = { code: 'UNSUPPORTED', message: /microsecond/ };
  for (const column of fields) {
    await assert.rejects(createTable(io, { events: column }, { fileFormat: 'avro' }), error);
    assert.deepEqual(await io.list('schema'), []);
  }
  const table = await createTable(io, { id: s.int() }, { fileFormat: 'avro' });
  for (const column of fields) {
    await assert.rejects(table.alter({ add: 'events', column: s.nullable(column) }), error);
  }
  assert.deepEqual(await io.list('schema'), ['schema-0']);
});

for (const [fileFormat, precision] of [['avro', 6], ['parquet', 9]]) {
  test(fileFormat + ' round-trips nested timestamps at maximum precision', async () => {
    const table = await createTable(new MemoryStorage(), {
      events: s.map(s.timestampLtz(precision), s.array(s.nullable(s.timestamp(precision)))),
    }, { fileFormat });
    const row = { events: new Map([[-1n, [1n, null, -2n]]]) };
    const written = await table.append([row]);
    assert.deepEqual(await (await written.refresh()).read(), [row]);
  });
}
