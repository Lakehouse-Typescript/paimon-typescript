import assert from 'node:assert/strict';
import test from 'node:test';
import { writeParquet } from 'parquet-typescript';
import { parquetFooter } from 'parquet-typescript/internal';
import { createTable, MemoryStorage, openTable, s } from 'paimon-typescript';
import { inventory } from '../dist/manifest.js';
import { json } from '../dist/metadata.js';
import { merged, planFiles } from '../dist/read.js';

for (const time of [s.timestamp, s.timestampLtz]) {
  test(time.name + ' widens values and statistics by ID across renames and compaction', async () => {
    const io = new MemoryStorage();
    const table = await createTable(io, { id: s.int(), t: s.nullable(time(6)) });
    const first = await table.append([{ id: 1, t: -1234567n }, { id: 2, t: null }]);
    const second = await first.append([{ id: 3, t: 1234567n }]);
    const next = await second.alter({ rename: 't', to: 'event' }, { widen: 'event', to: time(7) },
      { add: 't', column: s.nullable(s.string()) });
    const expected = [{ id: 1, event: -1234567000n, t: null }, { id: 2, event: null, t: null },
      { id: 3, event: 1234567000n, t: null }];
    assert.deepEqual(await next.read(), expected);
    assert.deepEqual(await next.read({ columns: ['t'] }), [{ t: null }, { t: null }, { t: null }]);
    assert.deepEqual(await next.read({ columns: [] }), [{}, {}, {}]);
    for (const { id, event } of expected) {
      assert.equal((await next.plan({ where: { event } })).length, 1);
      assert.deepEqual(await next.read({ columns: ['id'], where: { event } }), [{ id }]);
    }
    assert.deepEqual((await Array.fromAsync(next.changes())).map(c => c.after), expected);
    assert.deepEqual(await (await next.at(1)).read(), await first.read());
    const widened = await next.alter({ widen: 'event', to: time(9) });
    const extra = { id: 4, event: -987654321n, t: 'new' };
    const compact = await (await widened.append([extra])).compact();
    assert.deepEqual(await compact.read(), [...expected, extra]);
    await assert.rejects(compact.alter({ widen: 'event', to: time(6) }), { code: 'INVALID_ARGUMENT' });
  });
}

test('timestamp widening preserves the time zone and the supported file precision', async () => {
  const table = await createTable(new MemoryStorage(), { t: s.timestamp(3) }, { fileFormat: 'avro' });
  const first = await table.append([{ t: -1234000n }]);
  await assert.rejects(first.alter({ widen: 't', to: s.timestampLtz(6) }), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(first.alter({ widen: 't', to: s.timestamp(7) }), { code: 'UNSUPPORTED' });
  const next = await first.alter({ widen: 't', to: s.timestamp(6) });
  assert.deepEqual(await next.read({ where: { t: -1234000n } }), [{ t: -1234000n }]);
});

test('overflow leaves the schema intact and a foreign widening still allows other projections', async () => {
  for (const t of [9223372036854776n, -9223372036854776n]) {
    const io = new MemoryStorage();
    const table = await createTable(io, { id: s.int(), t: s.timestamp(6) });
    const first = await table.append([{ id: 1, t }]);
    const read = io.read.bind(io);
    io.read = async path => {
      assert.ok(!path.endsWith('.parquet'), 'complete statistics suffice for range checks');
      return read(path);
    };
    await assert.rejects(first.alter({ widen: 't', to: s.timestamp(9) }), /signed 64-bit range/);
    assert.deepEqual(await io.list('schema'), ['schema-0']);
    io.read = read;
    const schema = structuredClone(first.schema);
    schema.fields[1].type = s.timestamp(9).type;
    schema.id++;
    await io.create('schema/schema-1', json(schema));
    const foreign = await openTable(io);
    await assert.rejects(foreign.read(), { code: 'UNSUPPORTED' });
    assert.deepEqual(await foreign.read({ columns: ['id'] }), [{ id: 1 }]);
    assert.deepEqual(await first.read(), [{ id: 1, t }]);
  }
});

test('historical timestamps in arrays, rows and maps use the evolved units and nested field IDs', async () => {
  const io = new MemoryStorage();
  const table = await createTable(io, {
    items: s.array(s.nullable(s.row({ a: s.timestamp(6), b: s.string() }))),
    byTime: s.map(s.timestamp(6), s.nullable(s.timestampLtz(6))),
  });
  await table.append([{ items: [{ a: -1n, b: 'old' }, null], byTime: new Map([[1n, -2n], [-3n, null]]) }]);
  const schema = structuredClone(table.schema);
  schema.id++;
  const [a, b] = schema.fields[0].type.element.fields;
  a.name = 'renamed';
  a.type = s.timestamp(9).type;
  b.id = ++schema.highestFieldId;
  b.type = s.nullable(s.string()).type;
  schema.fields[1].type = s.map(s.timestamp(8), s.nullable(s.timestampLtz(9))).type;
  await io.create('schema/schema-1', json(schema));
  const expected = [{ items: [{ renamed: -1000n, b: null }, null], byTime: new Map([[1000n, -2000n], [-3000n, null]]) }];
  const next = await openTable(io);
  assert.deepEqual(await next.read(), expected);
  assert.deepEqual(await (await next.compact()).read(), expected);
});

test('native timestamps keep the signed nanosecond range, decimals and epoch boundaries', async () => {
  const io = new MemoryStorage();
  const table = await createTable(io, {
    id: s.int(), event: s.timestamp(9), amount: s.decimal(27, 2),
    instant: s.timestampLtz(9), coarse: s.timestamp(6), optional: s.nullable(s.timestamp(8)),
  });
  const times = [-9223372036854775808n, -86400000000001n, -86400000000000n, -1n, 0n, 1n,
    86399999999999n, 86400000000000n, 9223372036854775807n];
  const rows = times.map((event, id) => ({ id, event, amount: '-12345678901234567890.56',
    instant: event, coarse: event / 1000n, optional: id % 2 ? event / 10n * 10n : null }));
  const next = await table.append(rows);
  assert.deepEqual(await next.read(), rows);
  assert.deepEqual(await next.read({ where: { instant: -1n }, columns: ['event'] }), [{ event: -1n }]);
  const [file] = await next.plan();
  const bytes = Buffer.from(await io.read(file.path));
  const length = parquetFooter.parquetFooterLength(bytes, bytes.length);
  const { metadata } = parquetFooter.parseParquetFooter(bytes.subarray(-length - 8, -8));
  assert.deepEqual(metadata.schema.slice(1).map(f => f.type),
    ['INT32', 'INT96', 'FIXED_LEN_BYTE_ARRAY', 'INT96', 'INT64', 'INT96']);
});

test('legacy INT64 Parquet nanos use their original units alongside native INT96 files', async () => {
  const io = new MemoryStorage();
  const table = await createTable(io, { id: s.int(), event: s.timestamp(9), instant: s.timestampLtz(9) });
  const rows = [{ id: 1, event: -123456789n, instant: 987654321n }, { id: 2, event: 1n, instant: -1n }];
  const next = await table.append(rows, { maxRowsPerFile: 1 });
  const plans = await planFiles(io, next.schema, (await inventory(io, next.snapshot)).files);
  const data = writeParquet([{ name: 'id', type: 'int' }, { name: 'event', type: 'timestamp_ns' },
    { name: 'instant', type: 'timestamptz_ns' }], [rows[0]]);
  await io.replace(plans[0].file.path, data);
  plans[0].file.size = data.length;
  const records = await Array.fromAsync(merged(io, next.schema, plans, next.schema.fields));
  assert.deepEqual(records.map(record => record.row), rows);
});

test('thin projections preserve sequence order and omit unselected Parquet pages', async () => {
  const io = new MemoryStorage();
  const table = await createTable(io, {
    region: s.string(), id: s.int(), revision: s.int(), details: s.row({ payload: s.bytes() }), label: s.string(),
  }, { partitionBy: 'region', primaryKey: ['region', 'id'], sequenceField: 'revision',
    options: { 'data-file.thin-mode': 'true' } });
  const payload = new Uint8Array(128 * 1024);
  let seed = 17;
  for (let i = 0; i < payload.length; i++) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    payload[i] = seed >>> 24;
  }
  const row = { region: 'eu', id: 7, revision: 3, label: 'winner', details: { payload } };
  const first = await table.upsert([row]);
  const next = await first.alter({ rename: 'label', to: 'result' });
  const last = await next.upsert([{ region: 'eu', id: 7, revision: 2, result: 'late', details: { payload } }]);
  let bytes = 0;
  io.readRange = async (path, start, length) => {
    bytes += length;
    return (await io.read(path)).subarray(start, start + length);
  };
  assert.deepEqual(await last.read({ where: { region: 'eu', id: 7 }, columns: ['result'] }), [{ result: 'winner' }]);
  assert.ok(bytes < payload.length, 'projected scan read ' + bytes + ' bytes');
  assert.equal(await last.count(), 1);
});

test('thin legacy layouts can store the key separately and the partition in the manifest', async () => {
  const io = new MemoryStorage();
  const table = await createTable(io, { region: s.string(), id: s.int(), label: s.string() },
    { partitionBy: 'region', primaryKey: ['region', 'id'], options: { 'data-file.thin-mode': 'true' } });
  const next = await table.upsert([{ region: 'eu', id: 7, label: 'value' }]);
  const [plan] = await planFiles(io, next.schema, (await inventory(io, next.snapshot)).files);
  const data = writeParquet([{ name: '_KEY_id', type: 'int' }, { name: '_SEQUENCE_NUMBER', type: 'long' },
    { name: '_VALUE_KIND', type: 'int' }, { name: 'label', type: 'string' }],
  [{ _KEY_id: 7, _SEQUENCE_NUMBER: 0n, _VALUE_KIND: 0, label: 'value' }]);
  await io.replace(plan.file.path, data);
  plan.file.size = data.length;
  const records = await Array.fromAsync(merged(io, next.schema, [plan], next.schema.fields.slice(0, 2)));
  assert.deepEqual(records.map(record => record.row), [{ region: 'eu', id: 7 }]);
});
