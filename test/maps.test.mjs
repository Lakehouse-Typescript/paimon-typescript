import assert from 'node:assert/strict';
import test from 'node:test';
import { writeAvro } from 'avro-type';
import { createTable, MemoryStorage, openTable, s } from 'paimon-typescript';
import { avroRows } from '../dist/avro.js';
import { fieldsOf } from '../dist/schema.js';

for (const fileFormat of ['parquet', 'avro']) {
  test(fileFormat + ' checks normalized map keys before staging any file', async () => {
    for (const [key, a, b] of [
      [s.decimal(6, 2), '1.0', '1.00'],
      [s.bigint(), 5, 5n],
      [s.timestamp(3), 1000, 1000n],
      [s.timestampLtz(), 1, 1n],
      [s.float(), 1, 1 + Number.EPSILON],
      [s.float(), 0, -Number.MIN_VALUE],
      [s.bytes(), Uint8Array.of(1, 2, 3).subarray(1), Buffer.of(2, 3)],
      [s.array(s.long()), [1n], [1]],
      [s.row({ a: s.int(), b: s.bytes() }), { a: 1, b: Buffer.of(1) }, { b: Uint8Array.of(1), a: 1 }],
      [s.map(s.string(), s.int()), new Map([['x', 1], ['y', 2]]), new Map([['y', 2], ['x', 1]])],
    ]) {
      const io = new MemoryStorage();
      const table = await createTable(io, {
        id: s.int(), items: s.array(s.row({ tags: s.map(key, s.nullable(s.string())) })),
      }, { fileFormat });
      const tags = new Map([[a, null], [b, 'second']]);
      await assert.rejects(table.append([{ id: 1, items: [] }, { id: 2, items: [{ tags }] }], { maxRowsPerFile: 1 }),
        { code: 'INVALID_ARGUMENT', message: /Duplicate map key.*items\[\]\.tags/ });
      assert.deepEqual(await io.list('snapshot'), []);
      assert.deepEqual(await io.list('bucket-0'), []);
      assert.equal(tags.size, 2);
    }
  });

  test(fileFormat + ' preserves distinct binary and decimal keys through updates and compaction', async () => {
    const table = await createTable(new MemoryStorage(), {
      id: s.int(), tags: s.map(s.bytes(), s.map(s.decimal(6, 2), s.nullable(s.string()))),
    }, { fileFormat, primaryKey: 'id' });
    const tags = new Map([
      [Uint8Array.of(1), new Map([['1.00', 'one'], ['1.01', null]])],
      [Uint8Array.of(1, 0), new Map([['1.00', 'two']])],
    ]);
    const first = await table.upsert([{ id: 1, tags }]);
    const bad = new Map([[Uint8Array.of(1), new Map([['1', 'first'], ['1.0', 'second']])]]);
    const error = { code: 'INVALID_ARGUMENT', message: /Duplicate map key.*tags\.value/ };
    await assert.rejects(first.update({ id: 1 }, { tags: bad }), error);
    await assert.rejects(first.upsert([{ id: 1, tags: bad }]), error);
    await assert.rejects(first.overwrite([{ id: 1, tags: bad }]), error);
    assert.equal((await first.refresh()).snapshotId, first.snapshotId);
    assert.deepEqual(await (await first.compact()).read(), [{ id: 1, tags }]);
  });

  test(fileFormat + ' checks map key collisions when reading an externally evolved schema', async () => {
    const io = new MemoryStorage();
    const table = await createTable(io, {
      amounts: s.map(s.long(), s.int()), counts: s.map(s.int(), s.int()),
    }, { fileFormat });
    const original = {
      amounts: new Map([[9007199254740992n, 1], [9007199254740993n, 2]]),
      counts: new Map([[16777216, 1], [16777217, 2]]),
    };
    const first = await table.append([original]);
    const schema = structuredClone(first.schema);
    schema.id++;
    schema.fields[0].type.key = s.double().type;
    schema.fields[1].type.key = s.float().type;
    await io.create('schema/schema-1', Buffer.from(JSON.stringify(schema)));
    const latest = await openTable(io);
    for (const field of ['amounts', 'counts']) {
      await assert.rejects(latest.read({ columns: [field] }),
        { code: 'CORRUPT_DATA', message: new RegExp('Duplicate map key.*' + field) });
    }
    assert.deepEqual(await first.read(), [original]);
  });
}

test('Avro checks physical map entries before materializing a JavaScript Map', async () => {
  const bytes = writeAvro({
    type: 'record', name: 'row', fields: [{ name: 'tags', type: {
      type: 'array', logicalType: 'map', items: { type: 'record', name: 'pair',
        fields: [{ name: 'key', type: 'int' }, { name: 'value', type: 'string' }] },
    } }],
  }, [{ tags: [{ key: 4, value: 'first' }, { key: 4, value: 'second' }] }]);
  const file = { size: bytes.length, async read(start, length) { return bytes.subarray(start, start + length); } };
  const fields = fieldsOf({ tags: s.map(s.int(), s.string()) });
  await assert.rejects(Array.fromAsync(avroRows(file, fields)), { code: 'CORRUPT_DATA', message: /Duplicate map key.*tags/ });
});
