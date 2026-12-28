# Paimon TypeScript — Read and write Apache Paimon tables

Store events in append tables or keep the latest version of each record with primary keys. Read snapshots, update rows and follow changes in Parquet and Avro tables from Node.js.

Node.js 22.15+ · [`paimon-typescript` on npm](https://www.npmjs.com/package/paimon-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/paimon-typescript/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

```sh
npm install paimon-typescript
```

Save this as `example.mjs` and run `node example.mjs`. The first handle still sees the placed order after the second handle updates it to shipped.

```js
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
```

## Workflows

Each write returns a new snapshot. Use `get` with the full primary key for one order or `scan` for a stream of rows. Pass a directory to `createTable` to keep data on disk. The [table guide](docs/guide.md) covers local and S3 storage.

## Command line

With an existing table, run `npx paimon inspect ./my-table` or `npx paimon read ./my-table --limit 10`.

[CLI examples](docs/cli.md) · [Format compatibility](docs/compatibility.md)
