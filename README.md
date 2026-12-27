# Paimon TypeScript — Apache Paimon tables in Node.js

Read and write Apache Paimon tables in TypeScript and JavaScript with Parquet and Avro data files. On Node.js 22.15 or later, the library works directly with [Apache Paimon](https://paimon.apache.org/) schemas, snapshots, and Avro manifests.

[Quick start](#quick-start) · [Workflows](#workflows) · [Features](https://github.com/Lakehouse-Typescript/paimon-typescript/blob/main/FEATURES.md) · [Guide](docs/guide.md) · [CLI](#command-line) · [Compatibility](docs/compatibility.md)

Use append tables for event histories and primary-key tables for the latest version of each record. Keep tables on disk or in S3, and use the in-memory store for tests.

## Quick start

Build the package in this checkout with `npm ci` and `npm run build`. Save the following example as `example.mjs` in the repository root and run `node example.mjs`.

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

The first read uses the `placed` handle and sees revision 1 even after the
update. Use `get` with both primary key fields to look up one order on
`shipped`. For all orders in a region, `read` can filter on the partition
key and return just `id` and `status`. Pass the handle returned by each write to the next
step when you want the latest snapshot.

To persist these orders, replace `new MemoryStorage()` with a directory such as `'./warehouse/sales.db/orders'`. Use `await openTable(path)` to reopen it.

For a local installation in another project, run `npm pack` here. In the other project, run `npm install /path/to/paimon-typescript-0.1.0.tgz` using the path of the generated package.

## Workflows

- **Read** with projections, equality filters, callbacks, and limits. Inspect candidate files with `plan()` and iterate rows with `scan()`.
- **Write** batches with `append`, `upsert`, `update`, `delete`, `overwrite`, and `overwritePartitions`.
- **Track changes** with snapshot IDs, timestamps, tags, bounded change feeds, and polling.
- **Maintain** tables with schema evolution, data compaction, and automatic manifest consolidation.
- **Organize** local warehouses with `FileSystemCatalog`, or add `@aws-sdk/client-s3` and pass a configured client to [the S3 adapter](docs/guide.md). Local and in-memory tables work with the core package alone.

See the [usage guide](docs/guide.md) for examples, value types, storage contracts, and concurrency. The [compatibility guide](docs/compatibility.md) describes the supported Paimon layouts and reference tests.

## Command line

Use `paimon` after installation. The aliases `paimon-ts` and `paimon-typescript` run the same commands.

```sh
paimon inspect ./my-table
paimon read ./my-table --limit 10
```

From this checkout, run the compiled CLI against the sample table.

```sh
node dist/cli.js inspect test/fixtures/keyed
node dist/cli.js history test/fixtures/keyed
node dist/cli.js read test/fixtures/keyed --columns id,label --snapshot 1
node dist/cli.js changes test/fixtures/keyed --after 1
```

## Handle errors

Import `PaimonError` and `isPaimonError` from `paimon-typescript` or
`paimon-typescript/errors`. Use `isPaimonError(error, 'CONFLICT')` to narrow a
caught value and its `code` in TypeScript. The guard checks the error class
and the exact code.

## Development

```sh
npm ci
npm test
npm run lint
npm run test:java
```

The local suite includes reference fixtures, type inference, crash and conflict handling, snapshot replay, and S3 protocol tests. The Java suite runs separately with a JDK and caches its reference libraries locally.

### Check snapshot publication

Race two local writers against the same snapshot. The fixtures verify that
one complete snapshot becomes visible and that readers keep the previous
version if publication fails.

```sh
npm run build
node --test test/storage.test.mjs
```

## License

[Apache-2.0](LICENSE)
