import assert from 'node:assert/strict';
import test from 'node:test';
import { createTable, MemoryStorage, s } from 'paimon-typescript';

const schema = { id: s.int(), values: s.array(s.bytes()), name: s.string() };
const row = id => ({ id, values: [Uint8Array.of(id)], name: 'order' });

for (const primaryKey of [undefined, 'id']) {
  const mode = primaryKey ? 'keyed' : 'append';
  const create = async () => (await createTable(new MemoryStorage(), schema, { primaryKey })).append([row(1), row(2)]);

  test(mode + ' read filters can edit their copy while results keep the original values', async () => {
    const table = await create();
    function where(record) {
      const selected = record.id === 1;
      record.id = 7;
      record.values[0].fill(9);
      record.values.push(Uint8Array.of(8));
      return selected;
    }
    assert.deepEqual(await table.read({ where }), [row(1)]);
    assert.deepEqual(await Array.fromAsync(table.scan({ columns: ['values'], where })), [{ values: row(1).values }]);
    const controller = new AbortController();
    await assert.rejects(table.read({ where() { controller.abort(); return true; }, limit: 1, signal: controller.signal }),
      { name: 'AbortError' });
  });

  test(mode + ' rejects asynchronous predicates and patches without publishing changes', async () => {
    const table = await create();
    const invalid = { code: 'INVALID_ARGUMENT' };
    const failed = async () => { throw new Error('callback failed'); };
    for (const where of [async () => false, failed, () => 1]) {
      await assert.rejects(table.read({ where }), invalid);
      await assert.rejects(table.count(where), invalid);
      await assert.rejects(table.update(where, { name: 'paid' }), invalid);
      await assert.rejects(table.delete(where), invalid);
    }
    await assert.rejects(table.update({}, async () => ({ name: 'paid' })), invalid);
    await assert.rejects(table.update({}, failed()), invalid);
    await assert.rejects(table.update({}, record => record.id === 1 ? { name: 'paid' } : failed()), invalid);
    const latest = await table.refresh();
    assert.equal(latest.snapshotId, table.snapshotId);
    assert.deepEqual(await latest.read(), [row(1), row(2)]);
    assert.deepEqual(await Array.fromAsync(latest.changes(table.snapshotId)), []);
  });
}
