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

  for (const primaryKey of [undefined, 'id']) {
    const mode = primaryKey ? 'keyed' : 'append';
    test(fileFormat + ' ' + mode + ' rows own binary results across scans, projections and changes', async () => {
      const bytes = n => Uint8Array.of(n, 2, 3);
      const input = Array.from({ length: 128 }, (_, id) => ({
        id, tag: bytes(1), items: [bytes(4), bytes(4), null],
        attrs: new Map([[bytes(6), { value: bytes(8) }]]),
      }));
      const table = await (await createTable(new MemoryStorage(), {
        id: s.int(), tag: s.bytes(), items: s.array(s.nullable(s.bytes())),
        attrs: s.map(s.bytes(), s.row({ value: s.bytes() })),
      }, { fileFormat, primaryKey })).append(input);

      // Editing a dictionary value must leave the remaining filter matches intact.
      const scan = table.scan({ where: { tag: bytes(1) }, columns: ['id', 'tag'] });
      const first = (await scan.next()).value;
      assert.equal(first.tag.buffer.byteLength, first.tag.length);
      first.tag.fill(0);
      assert.deepEqual(await Array.fromAsync(scan), input.slice(1).map(({ id, tag }) => ({ id, tag })));

      const result = await table.read();
      result[0].tag.fill(0);
      result[0].items[0].fill(0);
      const [[key, entry]] = result[0].attrs;
      key.fill(0);
      entry.value.fill(0);
      assert.deepEqual(result[0].items.slice(1), [bytes(4), null]);
      assert.deepEqual(result[1], input[1]);
      if (primaryKey) {
        const row = await table.get({ id: 1 });
        row.items[0].fill(0);
        assert.deepEqual(row.items[1], bytes(4));
      }

      for (const changes of [table.changes(), table.watch({ after: 0 })]) {
        (await changes.next()).value.after.tag.fill(0);
        assert.deepEqual((await changes.next()).value.after, input[1]);
        await changes.return();
      }
      assert.deepEqual(await table.read(), input);
    });
  }

  test(fileFormat + ' selective append reads use source IDs and rewrites retain every unmatched row', async () => {
    const initial = await createTable(new MemoryStorage(), {
      id: s.int(), old: s.nullable(s.bytes()), amount: s.int(), event: s.timestamp(3), price: s.decimal(6, 2),
    }, { fileFormat });
    const inputs = [null, 1, 2, 1].map((v, id) => ({
      id, old: v === null ? null : Uint8Array.of(v), amount: id, event: -123000n, price: '1.23',
    }));
    const first = await initial.append(inputs);
    const next = await first.alter({ rename: 'old', to: 'tag' }, { widen: 'amount', to: s.bigint() });
    const rows = inputs.map(({ old, amount, ...rest }) => ({ ...rest, tag: old, amount: BigInt(amount) }));
    const where = { tag: Uint8Array.of(1), amount: 3n, price: '1.23', event: -123000n };
    assert.deepEqual(await next.read({ where }), [rows[3]]);
    assert.equal(await next.count(where), 1);
    assert.deepEqual(await next.read({ where: { tag: null }, columns: ['id'] }), [{ id: 0 }]);
    const updated = await next.update(where, { price: '2.50' });
    assert.deepEqual(await updated.read(), [...rows.slice(0, 3), { ...rows[3], price: '2.50' }]);
    assert.deepEqual(await (await next.refresh()).read({ where }), []);
    assert.deepEqual(await (await updated.delete({ tag: Uint8Array.of(1) })).read(), [rows[0], rows[2]]);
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
