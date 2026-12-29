import test from 'node:test';
import assert from 'node:assert/strict';
import { createTable, MemoryStorage, openTable, s } from 'paimon-typescript';
import { bucketFor, decodeRow, encodeRow } from '../dist/binary.js';
import { fieldsOf } from '../dist/schema.js';
import { compare } from '../dist/values.js';

test('Java 2.1.1 reference fixtures cover partitions, updates and tombstones', async () => {
  const keyed = await openTable('test/fixtures/keyed');
  const append = await openTable('test/fixtures/append');
  assert.equal(keyed.snapshot.commitIdentifier, 9223372036854775807n);
  assert.equal((await keyed.plan()).length, 5);
  assert.deepEqual(await keyed.get({ region: 'eu', id: 1 }), { id: 1, region: 'eu', label: 'revised', amount: 16n });
  assert.equal(await keyed.get({ region: 'eu', id: 2 }), undefined);
  assert.equal((await (await keyed.at(1)).get({ region: 'eu', id: 2 })).label, 'other');
  assert.deepEqual(await append.read({ where: { region: null } }), [{ id: 4, region: null, label: 'more', amount: null }]);
  assert.deepEqual(await append.read({ where: { region: '東京/abc' } }), [{ id: 3, region: '東京/abc', label: null, amount: 35n }]);
});

test('BinaryRow matches reference arity, null bitmap, variable offsets and bucket hashes', () => {
  const f = fieldsOf({ region: s.string() });
  assert.equal(encodeRow(f, { region: 'eu' }).toString('hex'), '0000000100000000000000006575000000000082');
  assert.equal(encodeRow(f, { region: '東京/abc' }).toString('hex'),
    '0000000100000000000000000a00000010000000e69db1e4baac2f616263000000000000');
  const key = fieldsOf({ id: s.int() });
  assert.deepEqual([1, 2, 3].map(id => bucketFor(key, { id }, 3)), [1, 2, 1]);
  const many = fieldsOf(Object.fromEntries(Array.from({ length: 73 }, (_, i) => ['k' + i, s.int()])));
  const row = Object.fromEntries(many.map((f, i) => [f.name, i % 2 ? -i : null]));
  assert.deepEqual(decodeRow(many, encodeRow(many, row)), row);
  const bytes = encodeRow(f, { region: '12345678' });
  bytes.writeUInt32LE(1000, 16);
  assert.throws(() => decodeRow(f, bytes), { code: 'CORRUPT_DATA' });
});

test('primitive keys and statistics round-trip signed values without precision loss', () => {
  const fields = fieldsOf({ a: s.tinyint(), b: s.smallint(), c: s.boolean(), d: s.date(), e: s.bigint(),
    f: s.float(), g: s.double(), h: s.bytes(), i: s.timestamp(3), j: s.timestamp(6), k: s.timestampLtz(9),
    l: s.decimal(18, 3), m: s.decimal(38, 8) });
  const row = { a: -100, b: -32768, c: true, d: -12345, e: -9223372036854775808n, f: 0.5, g: -1.25,
    h: Uint8Array.of(0,255,4,5,6,7,8,9), i: -1000n, j: -2n, k: -1n,
    l: '-0.125', m: '-123456789012345678901.99999999' };
  assert.deepEqual(decodeRow(fields, encodeRow(fields, row)), row);
});

for (const fileFormat of ['parquet', 'avro']) test(fileFormat + ' nested rows, maps, lists, dates, binary, timestamps, and decimal values survive Parquet', async () => {
  const t = await createTable(new MemoryStorage(), {
    a: s.array(s.nullable(s.int())), m: s.map(s.string(), s.long()), r: s.row({ x: s.string() }),
    d: s.decimal(30, 2), ts: s.timestamp(3), b: s.bytes(), day: s.date(), p: s.boolean(),
  }, { fileFormat });
  const row = { a: [1, null], m: new Map([['a', 5n]]), r: { x: 'x' }, d: '123456789123456.78',
    ts: -123000n, b: new Uint8Array([1, 2]), day: -10, p: true };
  const table = await t.append([row]);
  assert.deepEqual(await table.read(), [row]);
  assert.deepEqual(await table.read({ where: { d: row.d }, columns: ['a', 'm'] }), [{ a: row.a, m: row.m }]);
  assert.deepEqual((await table.refresh()).schema, table.schema);
});

test('Avro keeps distinct records when nested paths flatten to the same name', async () => {
  const shape = {
    a_b: s.row({ y: s.string() }),
    a: s.row({ b: s.row({ x: s.int() }) }),
    a_b_key: s.array(s.row({ x: s.int() })),
    a_b_value: s.map(s.string(), s.row({ x: s.string() })),
    a_b_c: s.map(s.int(), s.row({ label: s.string() })),
    a_b_c_value: s.row({ active: s.boolean() }),
  };
  const row = {
    a_b: { y: 'outer' }, a: { b: { x: 7 } },
    a_b_key: [{ x: 8 }], a_b_value: new Map([['k', { x: 'v' }]]),
    a_b_c: new Map([[3, { label: 'inner' }]]), a_b_c_value: { active: true },
  };
  for (const fields of [shape, Object.fromEntries(Object.entries(shape).reverse())]) {
    const table = await createTable(new MemoryStorage(), fields, { fileFormat: 'avro' });
    const written = await table.append([row]);
    assert.deepEqual(await (await written.refresh()).read(), [row]);
    assert.deepEqual(await (await written.compact()).read(), [row]);
  }
});

test('floating-point comparisons preserve Java ordering for values read from external files', () => {
  const values = [null, -Infinity, -1, -0, 0, 1, Infinity, NaN];
  for (const type of ['FLOAT', 'DOUBLE']) {
    for (const [i, a] of values.entries()) {
      for (const [j, b] of values.entries()) {
        assert.equal(Math.sign(compare(type, a, b)), Math.sign(i - j));
      }
    }
  }
});

test('floating-point keys distinguish signed zeros in filters, file statistics and deletes', async () => {
  for (const [fileFormat, id] of [['parquet', s.double()], ['avro', s.float()]]) {
    const table = await createTable(new MemoryStorage(), { id }, { primaryKey: 'id', fileFormat });
    const first = await table.upsert([{ id: 0 }, { id: -0 }], { maxRowsPerFile: 1 });
    assert.deepEqual(await first.get({ id: -0 }), { id: -0 });
    assert.equal((await first.plan({ where: { id: 0 } })).length, 1);
    const next = await first.delete({ id: -0 });
    assert.deepEqual(await next.read(), [{ id: 0 }]);
    assert.deepEqual(await Array.fromAsync(next.changes(1)), [
      { kind: 'delete', snapshotId: 2, before: { id: -0 }, after: null },
    ]);
  }
});

test('append changes preserve signed zero when matching duplicate rows', async () => {
  const table = await createTable(new MemoryStorage(), { value: s.double() });
  const rows = [{ value: -0 }, { value: 0 }];
  const first = await table.append(rows);
  const next = await first.overwrite(rows);
  assert.deepEqual(await Array.fromAsync(next.changes(1)), []);
});

test('invalid schemas and rows are rejected before publication', async () => {
  const io = new MemoryStorage();
  const shape = { id: s.int(), label: s.string() };
  for (const options of [
    { primaryKey: 'missing' }, { primaryKey: 'id', partitionBy: 'label' }, { bucket: 0 },
    { primaryKey: 'id', bucket: -1 }, { options: { 'merge-engine': 'partial-update' } },
    { options: { 'deletion-vectors.enabled': 'true' } },
  ]) await assert.rejects(createTable(io, shape, options));
  const t = await createTable(io, shape);
  for (const row of [{ id: 1 }, { id: 1, label: 'x', extra: 'bad' }, { id: 2147483648, label: '' }, { id: 0.3, label: '' }]) {
    await assert.rejects(t.append([row]), { code: 'INVALID_ARGUMENT' });
  }
  await assert.rejects(t.read({ where: { missing: 1 } }), /Unknown/);
  await assert.rejects(t.read({ columns: ['id', 'id'] }), /Duplicate/);
  await assert.rejects(t.read({ limit: -1 }), /limit/);
  await assert.rejects(t.upsert([]), /primary key/);
  await assert.rejects(t.delete({}), /overwrite/);
  assert.deepEqual(await io.list('snapshot'), []);
});

test('thin rows, binary keys, descending order and integer-keyed Avro maps', async () => {
  const table = await createTable(new MemoryStorage(), {
    k: s.bytes(), score: s.int(), attrs: s.map(s.int(), s.nullable(s.string())),
  }, {
    fileFormat: 'avro', primaryKey: 'k', sequenceField: 'score',
    options: { 'data-file.thin-mode': 'true', 'sequence.field.sort-order': 'descending' },
  });
  const a = { k: Uint8Array.of(1, 2, 3), score: 7, attrs: new Map([[1, 'x'], [2, null]]) };
  const b = { k: Uint8Array.of(3), score: 10, attrs: new Map() };
  const first = await table.append([a, b]);
  const t = await first.upsert([{ ...a, score: 8 }]);
  assert.deepEqual(await t.get({ k: Uint8Array.of(1, 2, 3) }), a);
  assert.equal(await t.count(), 2);
});

test('bucket planning follows each file schema through renaming, rescaling and widening', async () => {
  const io = new MemoryStorage();
  const base = await createTable(io, { id: s.int() }, { bucket: 8, bucketKey: 'id' });
  const rows = Array.from({ length: 512 }, (_, i) => ({ id: i - 256 }));
  const first = await base.append(rows);
  // Model metadata published by an external writer. The field ID is stable across versions.
  const schema = structuredClone(first.schema);
  schema.id++;
  schema.fields[0].name = 'customer';
  schema.options['bucket-key'] = 'customer';
  schema.options.bucket = '17';
  await io.create('schema/schema-1', Buffer.from(JSON.stringify(schema)));
  const second = await (await openTable(io)).append(rows.map(({ id }) => ({ customer: id })));
  const where = { customer: -1 };
  assert.deepEqual((await second.plan({ where })).map(f => f.totalBuckets), [8, 17]);
  assert.deepEqual(await second.read({ where }), [where, where]);

  schema.id++;
  schema.fields[0].type = 'BIGINT NOT NULL';
  await io.create('schema/schema-2', Buffer.from(JSON.stringify(schema)));
  const latest = await (await openTable(io)).append([{ customer: -1n }]);
  const widened = { customer: -1n };
  assert.equal((await latest.plan({ where: widened })).length, 8 + 17 + 1);
  assert.deepEqual(await latest.read({ where: widened }), [widened, widened, widened]);
});

test('float widening and nullable added-only projection read old rows by field ID', async () => {
  const t = await createTable(new MemoryStorage(), {
    f: s.describe(s.float(), 'Measured value'), x: s.smallint(), y: s.tinyint(),
  });
  const first = await t.append([{ f: 0.25, x: -212, y: 10 }]);
  const next = await first.alter({ widen: 'f', to: s.double() }, { add: 'new', column: s.nullable(s.int()) },
    { comment: 'Measurements' });
  assert.deepEqual(await next.read({ columns: ['new'] }), [{ new: null }]);
  assert.equal((await next.read())[0].f, 0.25);
  assert.equal(next.schema.fields[0].description, 'Measured value');
  await assert.rejects(next.append([{ f: 1, x: 1, y: 128 }]), /TINYINT/);
});
