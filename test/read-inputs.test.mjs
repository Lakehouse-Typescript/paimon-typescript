import assert from 'node:assert/strict';
import test from 'node:test';
import { createTable, MemoryStorage, openTable, s } from 'paimon-typescript';

const schema = { tenant: s.string(), id: s.int(), amount: s.int(), tag: s.bytes() };
const rows = [
  { tenant: 'A', id: 1, amount: 10, tag: Uint8Array.of(1) },
  { tenant: 'B', id: 1, amount: 99, tag: Uint8Array.of(2) },
  { tenant: 'B', id: 2, amount: 22, tag: Uint8Array.of(2) },
];

for (const fileFormat of ['avro', 'parquet']) {
  const create = async () => (await createTable(new MemoryStorage(), schema, {
    primaryKey: ['tenant', 'id'], partitionBy: 'tenant', bucket: 2, fileFormat,
  })).upsert(rows);

  test(fileFormat + ' lookups, counts, plans and projections keep their submitted tenant', async () => {
    const table = await create();
    const key = { tenant: 'A', id: 1 };
    const where = { tenant: 'A' };
    const options = { where, columns: ['amount'], limit: 1 };
    const first = table.get(key);
    const count = table.count(where);
    const plan = table.plan(options);
    const result = table.read(options);
    key.tenant = where.tenant = 'B';
    options.columns[0] = 'id';
    options.limit = 0;
    assert.deepEqual(await first, rows[0]);
    assert.deepEqual(await table.get(key), rows[1]);
    assert.equal(await count, 1);
    assert.deepEqual((await plan).map(f => f.partition), [{ tenant: 'A' }]);
    assert.deepEqual(await result, [{ amount: 10 }]);
    assert.deepEqual(await table.read(options), []);
  });

  test(fileFormat + ' scans capture binary filters and columns at the first pull', async () => {
    const table = await create();
    const tag = Buffer.from([0, 1, 0]).subarray(1, 2);
    const options = { where: { tag }, columns: ['tenant'], limit: 3 };
    const scan = table.scan(options);
    tag[0] = 2;
    options.columns[0] = 'amount';
    const first = scan.next();
    tag[0] = 1;
    const result = [(await first).value];
    options.columns[0] = 'id';
    result.push(...await Array.fromAsync(scan));
    assert.deepEqual(result.map(r => r.amount).sort(), [22, 99]);
  });
}

test('filters read each value once and keep the original live cancellation signal', async () => {
  const table = await (await createTable(new MemoryStorage(), schema)).append(rows);
  let reads = 0;
  const where = { get tenant() { return ++reads === 1 ? 'A' : 'B'; } };
  assert.deepEqual(await table.read({ where }), [rows[0]]);
  assert.equal(reads, 1);
  const controller = new AbortController();
  const options = { signal: controller.signal };
  const pending = table.read(options);
  options.signal = new AbortController().signal;
  controller.abort(new Error('stop scan'));
  await assert.rejects(pending, /stop scan/);
});

test('a historical open keeps the original timestamp and schema selector', async () => {
  const io = new MemoryStorage();
  const table = await (await createTable(io, schema)).append(rows);
  await table.alter({ add: 'note', column: s.nullable(s.string()) });
  const options = { asOf: new Date(table.snapshot.timeMillis) };
  const first = openTable(io, options);
  options.asOf.setTime(0);
  delete options.asOf;
  assert.deepEqual((await first).schema, table.schema);
  const hidden = Object.defineProperty({}, 'snapshotId', { value: table.snapshot.id });
  assert.deepEqual((await openTable(io, hidden)).schema, table.schema);
  assert.equal((await openTable(io)).schema.id, table.schema.id + 1);
});
