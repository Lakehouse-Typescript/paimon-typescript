import assert from 'node:assert/strict';
import test from 'node:test';
import { createTable, MemoryStorage, openTable, s } from 'paimon-typescript';

function dataReads(io) {
  const read = io.read.bind(io);
  const paths = [];
  io.read = async path => {
    if (/\.(parquet|avro)$/.test(path)) paths.push(path);
    return read(path);
  };
  return paths;
}

for (const fileFormat of ['parquet', 'avro']) {
  test(fileFormat + ' composite primary-key lookups open just the matching bucket', async () => {
    const io = new MemoryStorage();
    const table = await createTable(io, {
      region: s.string(), seq: s.long(), id: s.int(), note: s.string(),
    }, { partitionBy: 'region', primaryKey: ['region', 'id', 'seq'], bucket: 16, fileFormat });
    const rows = Array.from({ length: 1024 }, (_, i) => ({
      region: 'eu', seq: BigInt(i % 17), id: Math.floor(i / 17), note: 'n' + i,
    }));
    const first = await table.append(rows);
    const paths = dataReads(io);
    // Filter order differs from key order. Normalize the numeric input to BIGINT before hashing.
    const where = { seq: 2, region: 'eu', id: 30 };
    assert.equal((await first.plan({ where: { region: 'eu', seq: 2 } })).length, 16);
    const plan = await first.plan({ where });
    assert.equal(plan.length, 1);
    assert.equal(paths.length, 0);
    assert.deepEqual(await first.get(where), rows[512]);
    assert.deepEqual(paths, [plan[0].path]);

    const evolved = await first.alter({ add: 'extra', column: s.nullable(s.int()) });
    const second = await evolved.upsert([{ ...rows[512], note: 'new' }]);
    paths.length = 0;
    assert.deepEqual(await second.read({ where, columns: ['note'] }), [{ note: 'new' }]);
    assert.equal(paths.length, 2);
    assert.deepEqual(await second.read({ where: { ...where, note: 'n512' } }), []);
    const deleted = await second.delete(where);
    assert.equal(await deleted.get(where), undefined);
    assert.deepEqual(await (await deleted.at(1)).get(where), rows[512]);
  });

  test(fileFormat + ' append scans use an explicit nullable bucket key in its declared order', async () => {
    const io = new MemoryStorage();
    const table = await createTable(io, { id: s.int(), lane: s.nullable(s.int()), note: s.string() },
      { bucket: 8, bucketKey: ['lane', 'id'], fileFormat });
    const rows = Array.from({ length: 512 }, (_, id) => ({ id, lane: id % 3 === 1 ? null : id % 3, note: 'n' + id }));
    const first = await table.append([...rows, rows[256]]);
    const paths = dataReads(io);
    const where = { id: 256, lane: null };
    assert.equal((await first.plan({ where: { lane: null } })).length, 8);
    assert.deepEqual(await first.read({ where }), [rows[256], rows[256]]);
    assert.equal(paths.length, 1);
    assert.equal(await first.count(where), 2);
    assert.equal(await (await first.delete(where)).count(), 511);
  });
}

test('an explicit subset of a primary key selects one bucket in each matching partition', async () => {
  const table = await createTable(new MemoryStorage(), { region: s.string(), device: s.string(), id: s.int() },
    { primaryKey: ['region', 'device', 'id'], partitionBy: 'region', bucketKey: 'device', bucket: 8 });
  const rows = Array.from({ length: 512 }, (_, id) => ({
    region: id % 64 < 32 ? 'us' : 'eu', device: 'k' + (id % 32), id,
  }));
  const first = await table.upsert(rows);
  const where = { device: 'k15' };
  const plan = await first.plan({ where });
  assert.deepEqual(plan.map(f => f.partition.region).sort(), ['eu', 'us']);
  assert.equal(plan[0].bucket, plan[1].bucket);
  assert.equal((await first.plan({ where: { ...where, region: 'eu' } })).length, 1);
  assert.deepEqual(await first.read({ where }), await first.read({ where: row => row.device === 'k15' }));
});

test('plans retain overlapping files when the hash function or bucket count is uncertain', async () => {
  const io = new MemoryStorage();
  const table = await createTable(io, { id: s.int() }, { bucket: 8, primaryKey: 'id' });
  const first = await table.append(Array.from({ length: 512 }, (_, id) => ({ id })));
  const where = { id: 256 };
  assert.equal((await first.plan({ where })).length, 1);
  for (const options of [{ 'bucket-function.type': 'mod' }, { bucket: '16' }, { bucket: '-1' }]) {
    const schema = { ...table.schema, options: { ...table.schema.options, ...options } };
    await io.replace('schema/schema-0', Buffer.from(JSON.stringify(schema)));
    const external = await openTable(io);
    assert.equal((await external.plan({ where })).length, 8);
    assert.deepEqual(await external.get(where), where);
  }
});
