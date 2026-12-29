import test from 'node:test';
import assert from 'node:assert/strict';
import { createTable, MemoryStorage, openTable, s } from 'paimon-typescript';

const schema = { id: s.int(), region: s.string(), note: s.nullable(s.string()), seq: s.long() };
const a = { id: 1, region: 'eu', note: 'old', seq: 1n };
const b = { id: 2, region: 'eu', note: 'same', seq: 2n };
const c = { id: 1, region: 'a/b=' , note: 'other', seq: 3n };
const updated = { ...a, note: 'new', seq: 4n };
const key = { primaryKey: ['region', 'id'], partitionBy: 'region', bucket: 3 };
const create = (options = {}, store = new MemoryStorage()) => createTable(store, schema, options);

test('append keeps duplicates, snapshots pin state and tags survive overwrite', async () => {
  const io = new MemoryStorage();
  const empty = await create({}, io);
  assert.equal(empty.snapshotId, 0);
  assert.deepEqual(await empty.read(), []);
  assert.equal((await empty.append([])).snapshotId, 0);
  const first = await empty.append([a, a, b], { properties: { source: 'batch' } });
  await first.createTag('before');
  const second = await first.overwrite([c]);
  assert.equal(await empty.count(), 0);
  assert.deepEqual(await first.read(), [a, a, b]);
  assert.deepEqual(await (await second.at(1)).read(), [a, a, b]);
  assert.deepEqual(await (await second.at(new Date(first.snapshot.timeMillis))).read(), [a, a, b]);
  assert.deepEqual(await (await second.at('before')).read(), [a, a, b]);
  assert.deepEqual(await (await openTable(io)).read(), [c]);
  assert.equal((await second.history())[0].properties.source, 'batch');
  assert.deepEqual(await first.tags(), ['before']);
  await assert.rejects(first.createTag('before'), { code: 'ALREADY_EXISTS' });
  await second.dropTag('before');
  await assert.rejects(first.at('before'), { code: 'NOT_FOUND' });
  await assert.rejects(first.at(513), { code: 'NOT_FOUND' });
  await assert.rejects(openTable(io, { tag: 'x', snapshotId: 1 }), { code: 'INVALID_ARGUMENT' });
  assert.equal((await first.refresh()).snapshotId, 2);
  const changes = await Array.fromAsync(second.changes(1));
  assert.equal(changes.filter(x => x.kind === 'delete').length, 3);
  assert.deepEqual(changes.find(x => x.kind === 'insert').after, c);
  const cleared = await second.overwrite([]);
  assert.deepEqual(await cleared.read(), []);
  assert.equal(cleared.snapshot.totalRecordCount, 0);
});

test('primary keys merge before filtering, compact and preserve old snapshots', async () => {
  const first = await (await create(key)).upsert([a, b, c]);
  const second = await first.upsert([a, updated]);
  assert.equal(await second.count(), 3);
  assert.deepEqual(await second.get({ region: 'eu', id: 1 }), updated);
  assert.deepEqual(await second.read({ where: { note: 'old' } }), []);
  assert.deepEqual(await second.read({ columns: ['note'], where: { id: 1, region: 'eu' } }), [{ note: 'new' }]);
  assert.deepEqual(await second.read({ columns: [], limit: 1 }), [{}]);
  assert.deepEqual(await second.read({ limit: 0 }), []);
  const third = await second.delete(row => row.id === 1 && row.region === 'eu');
  assert.equal(await third.get({ region: 'eu', id: 1 }), undefined);
  assert.equal(await third.count({ note: 'new' }), 0);
  const fourth = await third.compact();
  assert.equal((await fourth.plan()).length, 2);
  assert.equal(fourth.snapshot.totalRecordCount, 2);
  assert.deepEqual(await (await fourth.at(1)).get({ region: 'eu', id: 1 }), a);
  assert.deepEqual(await Array.fromAsync(fourth.changes(1)), [
    { kind: 'update', snapshotId: 2, before: a, after: updated },
    { kind: 'delete', snapshotId: 3, before: updated, after: null },
  ]);
});

test('sequence fields handle late arrivals, tie breaks and compacted tombstones', async () => {
  let t = await (await create({ ...key, sequenceField: 'seq' })).append([updated, a]);
  t = await t.upsert([a]);
  assert.deepEqual(await t.read(), [updated]);
  const sameSeq = { ...updated, note: 'tie' };
  t = await t.upsert([sameSeq]);
  assert.deepEqual(await t.read(), [sameSeq]);
  t = await (await t.delete({ id: 1 })).compact();
  assert.deepEqual(await (await t.upsert([a])).read(), []);
  t = await t.refresh();
  assert.equal(await (await t.upsert([{ ...updated, seq: 8n }])).count(), 1);
});

for (const fileFormat of ['parquet', 'avro']) {
  test(fileFormat + ' descending sequence fields prefer present values before comparing later fields', async () => {
    const table = await createTable(new MemoryStorage(), {
      id: s.int(), rev: s.nullable(s.int()), step: s.nullable(s.int()), note: s.string(),
    }, { fileFormat, primaryKey: 'id', sequenceField: ['rev', 'step'],
      options: { 'sequence.field.sort-order': 'descending' } });
    const first = [
      { id: 1, rev: 3, step: 1, note: 'present' },
      { id: 2, rev: null, step: null, note: 'initial' },
      { id: 3, rev: 1, step: 3, note: 'larger' },
      { id: 4, rev: null, step: null, note: 'earlier' },
    ];
    const second = [
      { id: 1, rev: null, step: 0, note: 'missing' },
      { id: 2, rev: null, step: 2, note: 'present' },
      { id: 3, rev: 1, step: 2, note: 'smaller' },
      { id: 4, rev: null, step: null, note: 'later' },
    ];
    const expected = [first[0], ...second.slice(1)];
    const original = await table.upsert(first);
    const latest = await original.upsert(second);
    assert.deepEqual(await latest.read(), expected);
    assert.deepEqual(await latest.read({ where: { note: 'present' }, columns: ['id'] }), [{ id: 1 }, { id: 2 }]);
    assert.deepEqual(await Array.fromAsync(latest.changes(1)), second.slice(1).map((after, i) =>
      ({ snapshotId: 2, kind: 'update', before: first[i + 1], after })));
    assert.deepEqual(await (await latest.overwrite([...first, ...second])).read(), expected);
    assert.deepEqual(await original.read(), first);
  });

  test(fileFormat + ' null sequence cannot revive a compacted delete in either sort order', async () => {
    for (const order of ['ascending', 'descending']) {
      const table = await createTable(new MemoryStorage(), { id: s.int(), rev: s.nullable(s.bigint()) },
        { fileFormat, primaryKey: 'id', sequenceField: 'rev', options: { 'sequence.field.sort-order': order } });
      const first = await table.upsert([{ id: 1, rev: 9n }]);
      const deleted = await first.delete({ id: 1 });
      const compacted = await deleted.compact();
      const late = await compacted.upsert([{ id: 1, rev: null }]);
      assert.equal(await late.get({ id: 1 }), undefined);
      assert.deepEqual(await Array.fromAsync(late.changes(deleted.snapshotId)), []);
      const current = await late.upsert([{ id: 1, rev: 9n }]);
      assert.deepEqual(await current.read(), [{ id: 1, rev: 9n }]);
    }
  });
}

test('append delete rewrites only matching files and partition overwrite preserves the rest', async () => {
  const first = await (await create({ partitionBy: 'region' })).append([a, b, c]);
  const [file] = await first.plan({ where: { region: c.region } });
  assert.match(file.path, /^region=a%2Fb%3D\/bucket-0\//);
  const second = await first.delete({ note: 'old' });
  assert.deepEqual(await second.read({ where: { region: 'eu' } }), [b]);
  assert.deepEqual(await second.plan({ where: { region: c.region } }), [file]);
  const third = await second.overwritePartitions([updated]);
  assert.deepEqual(await third.read({ where: { region: 'eu' } }), [updated]);
  assert.deepEqual(await third.plan({ where: { region: c.region } }), [file]);
  assert.equal((await third.delete({ id: 99 })).snapshotId, third.snapshotId);
  assert.deepEqual(await third.plan({ where: { seq: 55n } }), []);
});

test('partition overwrite uses the same batch for removals and replacements', async () => {
  const first = await (await create(key)).upsert([a, b, c]);
  const batch = [{ ...updated }];
  const pending = first.overwritePartitions(batch);
  batch[0].region = c.region;
  batch.length = 0;
  const next = await (await pending).refresh();
  assert.deepEqual(await next.read({ where: { region: a.region } }), [updated]);
  assert.deepEqual(await next.read({ where: { region: c.region } }), [c]);
  assert.equal(await first.count(), 3);
  assert.equal((await next.overwritePartitions([])).snapshotId, next.snapshotId);
});

test('batch writes capture nested values before the caller reuses them', async () => {
  let table = await createTable(new MemoryStorage(), {
    id: s.int(), data: s.row({ tags: s.array(s.string()), bytes: s.bytes() }),
  }, { primaryKey: 'id', fileFormat: 'avro' });
  for (const method of ['append', 'upsert', 'overwrite']) {
    const row = { id: 1, data: { tags: [method], bytes: Uint8Array.of(42) } };
    const expected = structuredClone(row);
    const pending = table[method]([row]);
    row.id = 2;
    row.data.tags.length = 0;
    row.data.bytes.fill(0);
    table = await pending;
    assert.deepEqual(await table.read(), [expected]);
  }
});

test('projected scans prune files by range and partition while keeping nulls', async () => {
  const io = new MemoryStorage();
  const initial = await createTable(io, { id: s.int(), part: s.nullable(s.string()) }, { partitionBy: 'part' });
  const t = await initial.append([{ id: 1 }, { id: 2, part: 'x' }, { id: 4, part: 'x' }], { maxRowsPerFile: 1 });
  const paths = [];
  const read = io.read.bind(io);
  io.read = async path => { if (path.endsWith('.parquet')) paths.push(path); return read(path); };
  assert.deepEqual(await t.read({ columns: ['part'], where: { id: 2 } }), [{ part: 'x' }]);
  assert.equal(paths.length, 1);
  assert.deepEqual(await t.read({ where: { part: null } }), [{ id: 1, part: null }]);
  assert.match(paths.at(-1), /__DEFAULT_PARTITION__/);
  assert.deepEqual(await t.read({ columns: ['id'], where: r => r.part === 'x', limit: 1 }), [{ id: 2 }]);
});

test('schema evolution uses IDs across rename, move, widen and reusing a dropped name', async () => {
  const t = await (await create(key)).append([a]);
  const evolved = await t.alter({ rename: 'note', to: 'memo' }, { add: 'note', column: s.nullable(s.int()) },
    { move: 'memo', after: null }, { widen: 'note', to: s.long() });
  assert.deepEqual(await evolved.read({ columns: ['memo', 'note'] }), [{ memo: 'old', note: null }]);
  const next = await evolved.append([{ id: 2, region: 'eu', seq: 2n, note: 6n }]);
  assert.deepEqual(await next.read({ where: { note: 6n }, columns: ['id'] }), [{ id: 2 }]);
  const drop = await next.alter({ drop: 'memo' }, { add: 'memo', column: s.nullable(s.string()) });
  assert.deepEqual(await drop.read({ where: { id: 1 }, columns: ['memo'] }), [{ memo: null }]);
  assert.equal(drop.schema.highestFieldId, 5);
  assert.equal((await drop.schemas()).length, 3);
  assert.deepEqual(await (await drop.at(1)).read(), [a]);
  await assert.rejects(drop.alter({ drop: 'id' }), /key column/);
  await assert.rejects(drop.alter({ add: 'bad', column: s.int() }), /nullable/);
  await assert.rejects(t.append([a]), { code: 'CONFLICT' });
});

test('scans and polling can be cancelled, and watch resumes after a snapshot', async () => {
  const t = await (await create(key)).append([a]);
  const controller = new AbortController();
  const it = t.watch({ intervalMs: 5, signal: controller.signal });
  const next = it.next();
  await t.upsert([updated]);
  assert.equal((await next).value.kind, 'update');
  controller.abort();
  await assert.rejects(it.next(), { name: 'AbortError' });
  await assert.rejects(t.read({ signal: controller.signal }), { name: 'AbortError' });
});

test('manifest consolidation retains live file inventory and historical changes', async () => {
  let t = await create();
  for (let i = 0; i < 35; i++) t = await t.append([{ ...a, id: i }]);
  assert.equal(await t.count(), 35);
  assert.equal((await t.plan()).length, 35);
  assert.equal((await (await t.at(32)).read()).length, 32);
  assert.equal(await (await t.compact()).count(), 35);
});

for (const options of [key, { partitionBy: 'region' }]) {
  test('update matching rows atomically for ' + (options.primaryKey ? 'primary keys' : 'append tables'), async () => {
    const t = await (await create(options)).append([a, b, c]);
    const next = await t.update({ id: 1, region: 'eu' }, row => ({ note: row.note.toUpperCase() }));
    assert.deepEqual(await next.read({ where: { region: 'eu', id: 1 } }), [{ ...a, note: 'OLD' }]);
    assert.deepEqual(await t.read({ where: { note: 'old' } }), [a]);
    assert.equal(await next.count(), 3);
    if (options.primaryKey) await assert.rejects(next.update({ id: 1 }, { id: 5 }), /primary key/);
    else {
      const moved = await next.update({ id: 2 }, { region: 'moved' });
      assert.deepEqual(await moved.read({ where: { region: 'moved' } }), [{ ...b, region: 'moved' }]);
    }
  });
}

test('append change feed reads only the new files and skips compaction', async () => {
  const io = new MemoryStorage();
  const original = await (await create({}, io)).append([a, b]);
  const second = await original.append([c]);
  const t = await second.compact();
  const reads = [];
  const read = io.read.bind(io);
  io.read = async path => { if (path.endsWith('.parquet')) reads.push(path); return read(path); };
  assert.deepEqual(await Array.fromAsync(t.changes(1)), [{ kind: 'insert', before: null, after: c, snapshotId: 2 }]);
  assert.equal(reads.length, 1);
});

test('keyed changes and reads agree with a seeded reference model through mixed commits', async () => {
  let seed = 7347;
  const pick = n => ((seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0) % n);
  const model = new Map();
  let t = await create({ ...key, fileFormat: 'avro' });
  const id = r => r.region + ':' + r.id;
  const sorted = rows => [...rows].sort((a, b) => id(a).localeCompare(id(b)));
  for (let i = 0; i < 25; i++) {
    if (i % 7 === 5) t = await t.compact();
    else if (i % 5 === 3) {
      const remove = pick(8);
      t = await t.delete({ id: remove });
      for (const [k, row] of model) if (row.id === remove) model.delete(k);
    } else {
      const rows = Array.from({ length: 5 }, () => ({
        id: pick(8), region: ['eu', '東京', 'a/b'][pick(3)], note: 'n' + pick(9), seq: BigInt(i),
      }));
      for (const row of rows) model.set(id(row), row);
      t = await t.upsert(rows, { maxRowsPerFile: 2 });
    }
    assert.deepEqual(sorted(await t.read()), sorted(model.values()));
  }
  const replay = new Map();
  for await (const { before, after } of t.changes()) {
    if (before) assert.deepEqual(replay.get(id(before)), before);
    if (after) replay.set(id(after), after);
    else replay.delete(id(before));
  }
  assert.deepEqual(sorted(replay.values()), sorted(model.values()));
});
