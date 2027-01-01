import { createTable, MemoryStorage, s } from 'paimon-typescript';

const orders = await createTable(new MemoryStorage(), {
  id: s.int(),
  region: s.string(),
  status: s.string(),
  revision: s.bigint(),
}, {
  primaryKey: ['region', 'id'],
  partitionBy: 'region',
  bucket: 4,
  sequenceField: 'revision',
});

const placed = await orders.upsert([
  { id: 7, region: 'eu', status: 'placed', revision: 1n },
]);
const shipped = await placed.update({ region: 'eu', id: 7 }, {
  status: 'shipped', revision: 2n,
});

console.log(await placed.get({ region: 'eu', id: 7 }));
// { id: 7, region: 'eu', status: 'placed', revision: 1n }

const latest = await shipped.get({ region: 'eu', id: 7 });
console.log(latest?.revision); // 2n

console.log(await shipped.read({ where: { region: 'eu' }, columns: ['id', 'status'] }));
// [{ id: 7, status: 'shipped' }]
