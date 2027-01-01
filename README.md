# Paimon TypeScript

Store an event history or keep the latest version of each record in an Apache Paimon table. From Node.js, you can append rows, update records by primary key and follow changes across snapshots. Tables can use Parquet or Avro.

Node.js 22.15+ · [`paimon-typescript` on npm](https://www.npmjs.com/package/paimon-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/paimon-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/paimon-typescript/blob/main/docs/guide.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

Track one order from placement to shipment in an in-memory table.

```sh
npm install paimon-typescript
```

Save this as `example.mjs` and run `node example.mjs`. The two table handles, `placed` and `shipped`, let you read both versions of order `7`.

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

`placed` still shows the original order at revision `1n`. In the new snapshot, the revision is `2n` and the status is `shipped`.

## Workflows

Each write returns a handle to a new snapshot. To look up one order with `get`, pass both parts of its primary key, `region` and `id`. Use `scan` to stream rows.

Pass a directory to `createTable` to keep data on disk. The [table guide](docs/guide.md) covers local and S3 storage.

## Command line

Run `npx paimon --help` for table commands or `npx paimon --version` to check the installed version.

Use a directory on disk for the CLI examples. The two handles in the quick start share an in-memory table and live in the example process.

With an existing table, run `npx paimon inspect ./my-table` or `npx paimon read ./my-table --limit 10`.

[CLI examples](docs/cli.md) · [Format compatibility](docs/compatibility.md)

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/quickstart.mjs). Follow order 7 from `placed` to `shipped`.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `paimon`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `paimon` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/paimon" --version
```
