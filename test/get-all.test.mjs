import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, MemoryStorage, openTable, s } from 'paimon-typescript';

class ReadLog extends MemoryStorage {
  files = [];
  async read(name) {
    if (name.endsWith('.parquet') || name.endsWith('.avro')) this.files.push(name);
    return super.read(name);
  }
}

const city = ['Zürich', '東京', 'São Paulo'];
const fields = { city: s.string(), id: s.bigint(), revision: s.int(), cost: s.int() };
const keys = { partitionBy: 'city', primaryKey: ['city', 'id'], sequenceField: 'revision', bucket: 5 };
const low = -(1n << 63n), high = (1n << 63n) - 1n;
const key = ({ city, id }) => ({ city, id });
const raw = Array.from({ length: 150 }, (_, i) => ({
  city: city[i % 3], id: [low, high][Math.floor(i / 3)] ?? 9007199254740990n + BigInt(Math.floor(i / 3)),
  revision: 1, cost: i,
}));

for (const fileFormat of ['parquet', 'avro']) {
  test(fileFormat + ' getAll resolves revisions before projection and preserves first-request order', async () => {
    const io = new ReadLog();
    const table = await createTable(io, fields, { ...keys, fileFormat });
    const original = await table.upsert(raw, { maxRowsPerFile: 5 });
    const correction = { ...raw[5], revision: 3, cost: 102 };
    const updated = await original.upsert([correction]);
    const removed = await updated.delete(key(raw[0]));
    await removed.upsert([{ ...correction, revision: 2, cost: 91 }]);
    const latest = await openTable(io);
    const absent = { city: 'other', id: high };
    const requests = [key(raw[5]), key(raw[0]), key(raw[2]), absent, key(raw[5]), key(raw[9])];
    const expected = [correction, raw[2], raw[9]];
    const eligible = new Set();
    for (const where of requests) for (const file of await latest.plan({ where })) eligible.add(file.path);
    io.files.length = 0;
    assert.deepEqual(await latest.getAll(requests), expected);
    assert.deepEqual(io.files.toSorted(), [...eligible].sort());
    assert.deepEqual(await latest.getAll(requests, { columns: ['cost'] }), expected.map(({ cost }) => ({ cost })));
    assert.deepEqual(await latest.getAll(requests, { columns: [] }), [{}, {}, {}]);
    assert.deepEqual(await (await latest.at(1)).getAll(requests), [raw[5], raw[0], raw[2], raw[9]]);
    assert.deepEqual(await (await latest.compact()).getAll(requests), expected);
  });

  test(fileFormat + ' large batches prune other partitions and share each file across requests', async () => {
    const io = new ReadLog();
    const start = await createTable(io, fields, { ...keys, fileFormat, bucket: 2 });
    const table = await start.upsert(raw);
    const candidates = raw.filter(row => row.city === city[1]);
    const plans = await table.plan({ where: key(candidates[0]) });
    assert.equal(plans.length, 1);
    const selected = [];
    for (const row of candidates) {
      const [file] = await table.plan({ where: key(row) });
      if (file.path === plans[0].path) selected.push(row);
    }
    assert.ok(selected.length > 8);
    const reversed = selected.toReversed();
    io.files.length = 0;
    assert.deepEqual(await table.getAll([...reversed, ...selected].map(key)), reversed);
    assert.deepEqual(io.files, [plans[0].path]);
  });

  test(fileFormat + ' sparse batches skip gaps between requested keys, including across revisions', async () => {
    const io = new ReadLog();
    const start = await createTable(io, fields, { ...keys, fileFormat, bucket: 1 });
    const rows = Array.from({ length: 50 }, (_, cost) => ({
      city: city[0], id: 9007199254740992n + BigInt(cost * 20), revision: 1, cost,
    }));
    rows[0].id = low;
    rows[49].id = high;
    const first = await start.upsert(rows, { maxRowsPerFile: 5 });
    const pick = indices => indices.map(i => key(rows[i]));
    const requested = pick([49, 0, 1, 5, 6, 7, 8, 9, 45, 49]);
    assert.deepEqual(await first.getAll(requested), [49, 0, 1, 5, 6, 7, 8, 9, 45].map(i => rows[i]));
    assert.equal(io.files.length, 3);

    const deleted = await first.delete(key(rows[6]));
    const latest = await deleted.upsert([{ ...rows[6], revision: 0 }, { ...rows[45], revision: 3, cost: 999 }]);
    io.files.length = 0;
    const expected = [49, 0, 1, 5, 7, 8, 9].map(i => ({ cost: rows[i].cost }));
    assert.deepEqual(await latest.getAll(requested, { columns: ['cost'] }), [...expected, { cost: 999 }]);
    assert.equal(io.files.length, 5);
    io.files.length = 0;
    // Absent keys lie between files, inside the table's overall range.
    const missing = Array.from({ length: 10 }, (_, i) => ({ city: city[0], id: rows[9].id + BigInt(i + 1) }));
    assert.deepEqual(await first.getAll(missing), []);
    assert.deepEqual(io.files, []);
    // The later upsert spans the gap, so its file still needs a read.
    assert.deepEqual(await latest.getAll(missing), []);
    assert.equal(io.files.length, 1);
  });

  test(fileFormat + ' large composite batches prune within each bucket using historical field IDs', async () => {
    const io = new ReadLog();
    const start = await createTable(io, { tenant: s.int(), original: s.int(), value: s.string() },
      { primaryKey: ['tenant', 'original'], bucketKey: 'tenant', bucket: 3, fileFormat });
    // Tenants 1 and 3 share a bucket. They request disjoint ID ranges.
    const rows = [1, 2, 3].flatMap(tenant => Array.from({ length: 60 }, (_, original) =>
      ({ tenant, original, value: tenant + '-' + original })));
    const first = await start.upsert(rows, { maxRowsPerFile: 10 });
    const schema = structuredClone(first.schema);
    schema.id++;
    schema.fields[1].name = 'id';
    schema.primaryKeys[1] = 'id';
    await io.create('schema/schema-1', Buffer.from(JSON.stringify(schema)));
    const current = await openTable(io);
    const requests = [1, 2, 3].flatMap(tenant => Array.from({ length: 10 }, (_, i) =>
      ({ tenant, id: (tenant - 1) * 20 + i }))).reverse();
    assert.deepEqual(await current.getAll(requests, { columns: ['value'] }),
      requests.map(({ tenant, id }) => ({ value: tenant + '-' + id })));
    assert.equal(io.files.length, 3);
  });

  test(fileFormat + ' getAll captures each binary key before the iterator reuses it', async () => {
    const io = new ReadLog();
    const table = await createTable(io, { id: s.bytes(), value: s.string() }, { fileFormat, primaryKey: 'id' });
    const rows = [1, 2].map(n => ({ id: Uint8Array.of(n), value: String(n) }));
    const first = await table.upsert(rows);
    const bytes = Buffer.from([0, 1, 0]).subarray(1, 2);
    function* take() {
      const row = { id: bytes };
      yield row;
      bytes[0] = 2;
      yield row;
      bytes[0] = 3;
    }
    const columns = ['value'];
    const pending = first.getAll(take(), { columns });
    columns[0] = 'id';
    assert.deepEqual(await pending, [{ value: '1' }, { value: '2' }]);
    const result = await first.getAll(take());
    assert.deepEqual(result, [rows[1]]);
    result[0].id.fill(0);
    assert.deepEqual(await first.getAll([{ id: rows[1].id }]), [rows[1]]);
  });
}

test('getAll checks keys, columns and cancellation before touching data', async () => {
  const io = new ReadLog();
  const table = await (await createTable(io, fields, keys)).upsert(raw);
  io.files.length = 0;
  for (const batch of [null, {}, 'x', [null], [{}], [{ id: low }], [{ city: 'a', id: 9007199254740992 }], [raw[0]]]) {
    await assert.rejects(table.getAll(batch), { code: 'INVALID_ARGUMENT' });
  }
  const append = await createTable(new MemoryStorage(), fields);
  await assert.rejects(append.getAll([]), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(table.getAll([], { columns: ['other'] }), { code: 'INVALID_ARGUMENT' });
  assert.deepEqual(await table.getAll([]), []);
  const controller = new AbortController();
  function* abort() {
    yield key(raw[0]);
    controller.abort();
  }
  await assert.rejects(table.getAll(abort(), { signal: controller.signal }), { name: 'AbortError' });
  assert.deepEqual(io.files, []);
});

test('getAll uses historical field IDs and reads keys through a thin Parquet projection', async () => {
  const initial = await createTable(new MemoryStorage(), fields, { ...keys, options: { 'data-file.thin-mode': 'true' } });
  const first = await initial.upsert(raw);
  const second = await first.alter({ rename: 'cost', to: 'fare' }, { widen: 'fare', to: s.bigint() });
  const rows = raw.filter((_, i) => i % 2 === 0).toReversed();
  assert.deepEqual(await second.getAll(rows.map(key), { columns: ['fare'] }), rows.map(r => ({ fare: BigInt(r.cost) })));
});
