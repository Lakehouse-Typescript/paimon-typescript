import assert from 'node:assert/strict';
import test from 'node:test';
import { readAvro, writeAvro } from 'avro-type';
import { createTable, MemoryStorage, openTable, s } from 'paimon-typescript';

// Model a restored manifest whose statistics disagree with its data file.
// Keep both container lengths and the snapshot counts consistent.
async function restored(io, table, edit) {
  const snapshot = { ...table.snapshot };
  const path = 'manifest/' + snapshot.deltaManifestList;
  const list = readAvro(await io.read(path));
  const manifests = [...list.records];
  assert.equal(manifests.length, 1);
  const manifest = manifests[0];
  const name = 'manifest/' + manifest._FILE_NAME;
  const data = readAvro(await io.read(name));
  const entries = [...data.records];
  for (const entry of entries) edit(entry._FILE, entry);
  const file = writeAvro(data.schema, entries, { codec: data.codec });
  manifest._FILE_SIZE = BigInt(file.length);
  await io.replace(name, file);
  const bytes = writeAvro(list.schema, manifests, { codec: list.codec });
  snapshot.deltaManifestListSize = bytes.length;
  await io.replace(path, bytes);
  await io.replace('snapshot/snapshot-' + snapshot.id, Buffer.from(JSON.stringify(snapshot,
    (_, v) => typeof v === 'bigint' ? JSON.rawJSON(String(v)) : v)));
  return openTable(io);
}

function track(io) {
  const read = io.read.bind(io);
  const paths = [];
  io.read = async path => {
    if (/\.(parquet|avro)$/.test(path)) paths.push(path);
    return read(path);
  };
  return paths;
}

for (const fileFormat of ['avro', 'parquet']) {
  test(fileFormat + ' contradictory key statistics keep tombstones visible to reads and mutations', async () => {
    for (const defect of ['inverted', 'nulls', 'narrow', 'narrow-max', 'truncated']) {
      const io = new MemoryStorage();
      const table = await createTable(io, { id: s.int(), label: s.string() }, { primaryKey: 'id', fileFormat });
      const rows = [1, 2, 3].map(id => ({ id, label: 'row' + id }));
      const current = await (await table.upsert(rows)).delete(row => row.id < 3);
      const recovered = await restored(io, current, ({ _KEY_STATS: stats }) => {
        if (defect === 'inverted') [stats._MIN_VALUES, stats._MAX_VALUES] = [stats._MAX_VALUES, stats._MIN_VALUES];
        if (defect === 'nulls') stats._NULL_COUNTS[0] = 2n;
        if (defect === 'narrow') stats._MIN_VALUES = stats._MAX_VALUES;
        if (defect === 'narrow-max') { stats._MAX_VALUES = stats._MIN_VALUES; }
        if (defect === 'truncated') stats._MAX_VALUES = new Uint8Array(1);
      });
      assert.deepEqual(await recovered.read(), [rows[2]]);
      assert.equal(await recovered.get({ id: 1 }), undefined);
      const batch = Array.from({ length: 9 }, (_, i) => ({ id: i + 2 }));
      assert.deepEqual(await recovered.getAll(batch), [rows[2]]);
      assert.equal(await recovered.count({ id: 1 }), 0);
      assert.equal((await recovered.update({ id: 1 }, { label: 'revived' })).snapshotId, current.snapshotId);
      assert.equal((await recovered.delete({ id: 1 })).snapshotId, current.snapshotId);
      assert.deepEqual(await (await recovered.compact()).read(), [rows[2]]);
    }
  });

  test(fileFormat + ' batch lookups use a reliable key prefix when later statistics disagree', async () => {
    const io = new MemoryStorage();
    const start = await createTable(io, { tenant: s.int(), id: s.int() }, { primaryKey: ['tenant', 'id'], fileFormat });
    const rows = [1, 2, 3].flatMap(tenant => [1, 2, 3, 4].map(id => ({ tenant, id })));
    const first = await start.upsert(rows, { maxRowsPerFile: 2 });
    const table = await restored(io, first, file => { file._KEY_STATS._NULL_COUNTS[1] = 1n; });
    const paths = track(io);
    const requests = Array.from({ length: 10 }, (_, i) => ({ tenant: 2, id: i + 4 }));
    assert.deepEqual(await table.getAll(requests), [{ tenant: 2, id: 4 }]);
    assert.equal(paths.length, 2);
  });

  test(fileFormat + ' each composite key component can prune independently', async () => {
    const io = new MemoryStorage();
    const table = await createTable(io, { id: s.int(), lane: s.int(), label: s.string() },
      { primaryKey: ['id', 'lane'], fileFormat });
    const rows = [{ id: 1, lane: 30, label: 'first' }, { id: 2, lane: 10, label: 'last' }];
    const updated = await (await table.upsert(rows)).upsert(rows.map(r => ({ ...r, label: 'new' })));
    const next = await restored(io, updated, file => { file._KEY_STATS._NULL_COUNTS[0] = 1n; });
    // The lane value on the first key is greater than the one on the last key.
    assert.equal((await next.plan({ where: { id: 1, lane: 99 } })).length, 0);
    assert.equal((await next.get({ id: 1, lane: 30 })).label, 'new');
    assert.equal((await next.get({ id: 2, lane: 10 })).label, 'new');
  });

  test(fileFormat + ' append predicates keep valid sibling hints and distinguish nulls from bad counts', async () => {
    for (const defect of ['inverted', 'all-null', 'negative', 'too-large']) {
      const io = new MemoryStorage();
      const table = await createTable(io, { score: s.nullable(s.int()), lane: s.int() }, { fileFormat });
      const rows = [5, null, 7].map(score => ({ score, lane: 17 }));
      const next = await restored(io, await table.append(rows), ({ _VALUE_STATS: stats }) => {
        if (defect === 'inverted') {
          [stats._MIN_VALUES, stats._MAX_VALUES] = [stats._MAX_VALUES, stats._MIN_VALUES];
          stats._NULL_COUNTS[0] = 0n;
        } else stats._NULL_COUNTS[0] = defect === 'all-null' ? 3n : defect === 'negative' ? -1n : 4n;
      });
      const paths = track(io);
      assert.equal(await next.count({ score: 5, lane: 11 }), 0);
      assert.equal(paths.length, 0);
      assert.equal(await next.count({ score: null }), 1);
      assert.deepEqual(await next.read({ where: { score: 5 } }), [rows[0]]);
      assert.deepEqual(await next.read({ where: { score: 7 } }), [rows[2]]);
    }
    const table = await createTable(new MemoryStorage(), { score: s.nullable(s.int()) }, { fileFormat });
    const allNull = await table.append([{ score: null }, { score: null }]);
    assert.equal((await allNull.plan({ where: { score: 7 } })).length, 0);
    assert.equal(await allNull.count({ score: null }), 2);
  });

  test(fileFormat + ' append partition counts use manifests and capture only the submitted filter', async () => {
    const io = new MemoryStorage();
    const table = await createTable(io, { tenant: s.nullable(s.string()), day: s.int(), id: s.int() },
      { partitionBy: ['tenant', 'day'], fileFormat });
    const rows = [null, '東京/abc', 'eu'].flatMap(tenant =>
      [1, 2, 3, 4, 5].map(id => ({ tenant, day: id % 2, id })));
    const next = await (await table.append(rows, { maxRowsPerFile: 2 })).alter({ rename: 'id', to: 'value' });
    const paths = track(io);
    let reads = 0;
    const where = { get tenant() { return ++reads === 1 ? null : 'other'; }, day: 1 };
    const count = next.count(where);
    where.day = 0;
    assert.equal(await count, 3);
    assert.equal(reads, 1);
    assert.equal(await next.count({ tenant: '東京/abc' }), 5);
    assert.equal(await next.count({ day: 0 }), 6);
    assert.equal(await next.count({ tenant: 'other' }), 0);
    assert.equal(await next.count({}), 15);
    assert.equal(paths.length, 0);
    assert.equal(await next.count({ tenant: 'eu', value: 5 }), 1);
    assert.ok(paths.length);
    let calls = 0;
    assert.equal(await next.count(row => { calls++; return row.tenant === 'eu'; }), 5);
    assert.equal(calls, 15);
    await assert.rejects(next.count({ tenant: undefined }), { code: 'INVALID_ARGUMENT' });
    await assert.rejects(next.count({ id: 1 }), { code: 'INVALID_ARGUMENT' });
  });

  test(fileFormat + ' partition counts on keyed tables still merge updates and deletes', async () => {
    const io = new MemoryStorage();
    const table = await createTable(io, { tenant: s.string(), id: s.int(), revision: s.int() },
      { primaryKey: ['tenant', 'id'], partitionBy: 'tenant', sequenceField: 'revision', fileFormat });
    const first = await table.upsert([{ tenant: 'eu', id: 1, revision: 3 }, { tenant: 'eu', id: 2, revision: 1 }]);
    const deleted = await first.delete({ tenant: 'eu', id: 1 });
    const last = await deleted.upsert([{ tenant: 'eu', id: 1, revision: 2 }]);
    assert.equal(await last.count({ tenant: 'eu' }), 1);
    assert.equal(await (await last.compact()).count({ tenant: 'eu' }), 1);
  });
}

test('invalid required partition metadata still fails reads and counts', async () => {
  const io = new MemoryStorage();
  const first = await (await createTable(io, { id: s.int(), lane: s.int() }, { partitionBy: 'lane' }))
    .append([{ id: 1, lane: 2 }]);
  const next = await restored(io, first, (_, entry) => { entry._PARTITION = new Uint8Array(1); });
  await assert.rejects(next.count({ lane: 2 }), { code: 'CORRUPT_DATA' });
  await assert.rejects(next.read({ where: { id: 1 } }), { code: 'CORRUPT_DATA' });
});

test('a contradictory null count cannot hide overflow before timestamp widening', async () => {
  const io = new MemoryStorage();
  const first = await (await createTable(io, { t: s.nullable(s.timestamp(6)) })).append([{ t: 9223372036854776n }]);
  const next = await restored(io, first, meta => { meta._VALUE_STATS._NULL_COUNTS[0] = 1n; });
  await assert.rejects(next.alter({ widen: 't', to: s.timestamp(9) }), /signed 64-bit range/);
  assert.deepEqual(await io.list('schema'), ['schema-0']);
});
