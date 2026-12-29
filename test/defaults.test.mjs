import assert from 'node:assert/strict';
import test from 'node:test';
import { createTable, MemoryStorage, openTable, s } from 'paimon-typescript';
import { json } from '../dist/metadata.js';

// Java SchemaChange.updateColumnDefaultValue publishes a new schema version.
async function withDefaults(io, table, values) {
  const schema = structuredClone(table.schema);
  schema.id++;
  for (const field of schema.fields) {
    if (Object.hasOwn(values, field.name)) field.defaultValue = values[field.name];
  }
  await io.create('schema/schema-' + schema.id, json(schema));
  return openTable(io);
}

for (const fileFormat of ['parquet', 'avro']) {
  test(fileFormat + ' new values use Java defaults before bucketing and preserve historical nulls', async () => {
    const io = new MemoryStorage();
    const start = await createTable(io, { id: s.int(), lane: s.nullable(s.string()), qty: s.int() },
      { fileFormat, bucketKey: ['lane', 'id'], bucket: 11 });
    const old = await start.append([{ id: 1, lane: null, qty: 1 }]);
    const added = await old.alter({ add: 'score', column: s.nullable(s.bigint()) });
    const defaults = await withDefaults(io, added, { score: '9007199254740993', lane: "'east'" });
    const score = 9007199254740993n;
    const next = await defaults.append([
      { id: 2, qty: 2 }, { id: 3, lane: null, qty: 3, score: null }, { id: 4, lane: '', qty: 4, score: 0n },
    ], { maxRowsPerFile: 1 });
    const lookup = { lane: 'east', id: 3 };
    assert.deepEqual(await next.read({ columns: ['score'], where: lookup }), [{ score }]);
    assert.equal(await next.count({ score }), 2);
    assert.equal(await next.count({ score: null }), 1);
    const patched = await next.update({ id: 4 }, { score: null });
    const changed = await patched.update({ id: 1 }, { qty: 7 });
    const compacted = await changed.compact({ maxRowsPerFile: 1 });
    const rows = [
      { id: 1, lane: null, qty: 7, score: null },
      { id: 2, lane: 'east', qty: 2, score },
      { id: 3, lane: 'east', qty: 3, score },
      { id: 4, lane: '', qty: 4, score },
    ];
    assert.deepEqual((await compacted.read()).sort((a, b) => a.id - b.id), rows);
    assert.deepEqual(await compacted.read({ where: { lane: null } }), [rows[0]]);
    const replay = await Array.fromAsync(compacted.changes(old.snapshotId));
    assert.deepEqual(replay.find(c => c.after?.id === 3).after, rows[2]);
    assert.deepEqual(replay.find(c => c.after?.id === 1).after, rows[0]);
    assert.deepEqual(replay.find(c => c.snapshotId === patched.snapshotId && c.after).after, rows[3]);
    assert.deepEqual(await old.read(), [{ id: 1, lane: null, qty: 1 }]);
  });

  test(fileFormat + ' a default sequence decides the winner before deduplication, filtering and replay', async () => {
    const io = new MemoryStorage();
    const table = await createTable(io, {
      tenant: s.string(), id: s.int(), rev: s.nullable(s.int()), note: s.nullable(s.string()),
    }, { fileFormat, primaryKey: ['tenant', 'id'], sequenceField: 'rev', bucket: 3 });
    const key = { tenant: 'x', id: 7 };
    const first = await table.upsert([{ ...key, rev: 5, note: 'first' }]);
    const evolved = await withDefaults(io, first, { rev: '20', note: "'pending'" });
    const latest = await evolved.upsert([{ ...key, rev: null }, { ...key, rev: 8, note: 'late' }]);
    const renamed = await latest.alter({ rename: 'note', to: 'state' });
    const changed = await renamed.update(key, () => ({ state: null }));
    const expected = { ...key, rev: 20, state: 'pending' };
    assert.deepEqual(await changed.get(key), expected);
    assert.deepEqual(await changed.read({ where: { ...key, state: 'first' }, columns: ['rev'] }), []);
    assert.deepEqual(await Array.fromAsync(changed.changes(first.snapshotId)), [
      { snapshotId: 2, kind: 'update', before: { ...key, rev: 5, state: 'first' }, after: expected },
    ]);
  });
}

test('scalar defaults preserve exact integers, decimals, signed times, booleans and UTF-8', async () => {
  const io = new MemoryStorage();
  const empty = await createTable(io, {
    id: s.int(), units: s.nullable(s.smallint()), cost: s.nullable(s.decimal(30, 2)),
    active: s.nullable(s.boolean()), label: s.nullable(s.string()), blob: s.nullable(s.bytes()),
    ratio: s.nullable(s.double()), day: s.nullable(s.date()), ts: s.nullable(s.timestamp(6)),
    nanos: s.nullable(s.timestamp(9)), ms: s.nullable(s.timestamp(3)),
  });
  const table = await withDefaults(io, empty, {
    units: '-3.5', cost: '-12345678901234567890.125', active: 'Y', label: "'O''Brien'", blob: "'東京'",
    ratio: '1.5e-1', day: '1969-12-31', ts: '1969-12-31 23:59:59.123456789',
    nanos: '1969-12-31 23:59:59.123456789', ms: '-1234',
  });
  const rows = await (await table.append([{ id: 1 }, { id: 2, units: 0, cost: '0', active: false, label: '' }])).read();
  assert.deepEqual(rows[0], {
    id: 1, units: -3, cost: '-12345678901234567890.13', active: true, label: "O''Brien",
    blob: Uint8Array.from(Buffer.from('東京')), ratio: 0.15, day: -1, ts: -876544n, nanos: -876543211n, ms: -1234000n,
  });
  assert.deepEqual(rows[1], { ...rows[0], id: 2, units: 0, cost: '0.00', active: false, label: '' });
});

test('an unsupported default fails before staging and an explicit value still works', async () => {
  const io = new MemoryStorage();
  const empty = await createTable(io, { id: s.int(), local: s.nullable(s.timestampLtz(3)) });
  const table = await withDefaults(io, empty, { local: '2026-01-01 12:00:00' });
  await assert.rejects(table.append([{ id: 1, local: 0n }, { id: 2 }]), { code: 'UNSUPPORTED', message: /local/ });
  assert.deepEqual(await io.list('snapshot'), []);
  assert.deepEqual(await io.list('bucket-0'), []);
  assert.deepEqual(await (await table.append([{ id: 2, local: 0n }])).read(), [{ id: 2, local: 0n }]);
});

test('decimal defaults use Java precision after rounding and preserve explicit values', async () => {
  const io = new MemoryStorage();
  const decimal = s.nullable(s.decimal(5, 2));
  const table = await createTable(io, {
    id: s.int(), rev: decimal, rounded: decimal, boundary: decimal, small: decimal, zero: decimal,
  }, { primaryKey: ['id'], sequenceField: 'rev', bucket: 2 });
  const evolved = await withDefaults(io, table, {
    rev: '1234', rounded: '-999.995', boundary: '999.994', small: '5e-3', zero: '0e+120',
  });
  const changed = await evolved.upsert([{ id: 1 }, { id: 2, rev: '4.56', rounded: '0.01' }]);
  const expected = { id: 1, rev: null, rounded: null, boundary: '999.99', small: '0.01', zero: '0.00' };
  assert.deepEqual(await changed.get({ id: 1 }), expected);
  assert.deepEqual(await changed.get({ id: 2 }), { ...expected, id: 2, rev: '4.56', rounded: '0.01' });
  assert.deepEqual(await changed.read({ where: { rev: null } }), [expected]);
});

test('a required decimal with an overflowing default is rejected before staging', async () => {
  const io = new MemoryStorage();
  const table = await createTable(io, { id: s.int(), amount: s.decimal(5, 2) });
  const evolved = await withDefaults(io, table, { amount: '999.995' });
  await assert.rejects(evolved.append([{ id: 1 }]), { code: 'INVALID_ARGUMENT', message: /amount/ });
  assert.deepEqual(await io.list('snapshot'), []);
});
