import assert from 'node:assert/strict';
import test from 'node:test';
import { createTable, MemoryStorage, s } from 'paimon-typescript';

const schema = {
  id: s.int(), state: s.string(),
  data: s.row({ values: s.array(s.int()), tags: s.map(s.bytes(), s.bytes()) }),
};
const data = n => ({ values: [n], tags: new Map([[Uint8Array.of(n), Uint8Array.of(n + 1)]]) });
const row = id => ({ id, state: 'placed', data: data(id) });
const sorted = async table => (await table.read()).sort((a, b) => a.id - b.id);
function fill(record, n) {
  record.values[0] = n;
  const [[key, value]] = record.tags;
  key.fill(n);
  value.fill(n + 1);
}

for (const fileFormat of ['parquet', 'avro']) for (const keyed of [false, true]) {
  const label = fileFormat + (keyed ? ' keyed' : ' append');
  const create = async () => (await createTable(new MemoryStorage(), schema, {
    fileFormat, ...(keyed && { primaryKey: 'id' }),
  })).append([row(1), row(2)]);

  test(label + ' captures a patch at invocation and callback results once per row', async () => {
    const table = await create();
    const patch = { state: 'paid', data: data(10) };
    const pending = table.update({ id: 1 }, patch);
    patch.state = 'refunded';
    fill(patch.data, 99);
    const paid = await pending;
    assert.deepEqual(await sorted(paid), [{ id: 1, state: 'paid', data: data(10) }, row(2)]);

    const scratch = data(0);
    const next = await paid.update({}, record => {
      fill(scratch, 20 + record.id);
      return { data: scratch };
    });
    assert.deepEqual(await sorted(next), [
      { id: 1, state: 'paid', data: data(21) }, { ...row(2), data: data(22) },
    ]);
    assert.deepEqual(await sorted(table), [row(1), row(2)]);
  });

  test(label + ' isolates predicate and patch callbacks from stored rows and each other', async () => {
    const table = await create();
    function matches(record) {
      const match = record.id === 1;
      record.id = 2;
      fill(record.data, 99);
      return match;
    }
    const paid = await table.update(matches, record => {
      assert.deepEqual(record, row(1));
      record.id = 3;
      fill(record.data, 88);
      return { state: 'paid' };
    });
    assert.deepEqual(await sorted(paid), [{ ...row(1), state: 'paid' }, row(2)]);
    const remaining = await paid.delete(matches);
    assert.deepEqual(await remaining.read(), [row(2)]);
    assert.deepEqual(await sorted(table), [row(1), row(2)]);
  });

  test(label + ' rejects ambiguous filters and invalid patches before publishing', async () => {
    const table = await create();
    const bad = { code: 'INVALID_ARGUMENT' };
    for (const where of [new Map([['id', 1]]), new Date(), new Set([1]), Object.create({ id: 1 }),
      Object.defineProperty({}, 'id', { value: 1 }), { [Symbol('id')]: 1 }]) {
      await assert.rejects(table.update(where, { state: 'paid' }), bad);
      await assert.rejects(table.delete(where), bad);
      await assert.rejects(table.read({ where }), bad);
    }
    for (const patch of [{}, new Map(), { unknown: 'x' }, { state: 1 }, { data: {} }]) {
      await assert.rejects(table.update({ id: 99 }, patch), bad);
    }
    await assert.rejects(table.update({}, r => r.id === 1 ? { state: 'paid' } : {}), bad);
    await assert.rejects(table.delete({}), bad);
    assert.equal((await table.refresh()).snapshotId, table.snapshotId);
    const where = Object.assign(Object.create(null), { id: 1 });
    const next = await table.update(where, { state: 'paid' });
    assert.deepEqual(await sorted(next), [{ ...row(1), state: 'paid' }, row(2)]);
  });

  test(label + ' stops between mutation callbacks when cancelled', async () => {
    const table = await create();
    for (const step of ['predicate', 'patch']) {
      const controller = new AbortController();
      const reason = new Error('cancel ' + step);
      const calls = [];
      await assert.rejects(table.update(() => {
        calls.push('predicate');
        if (step === 'predicate') controller.abort(reason);
        return true;
      }, () => {
        calls.push('patch');
        controller.abort(reason);
        return { state: 'paid' };
      }, { signal: controller.signal }), error => error === reason);
      assert.deepEqual(calls, step === 'predicate' ? ['predicate'] : ['predicate', 'patch']);
      assert.equal((await table.refresh()).snapshotId, table.snapshotId);
    }
  });
}
