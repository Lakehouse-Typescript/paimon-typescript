# Working with Paimon tables

## Table handles

Use a directory, a file URL, or a storage object for the table location. Each handle represents one schema and snapshot. A new table starts with schema ID 0. Its first data commit creates snapshot 1.

```ts
import { createTable, openTable, s, type Infer } from 'paimon-typescript';

const schema = {
  device: s.string(),
  day: s.date(),
  temperature: s.double(),
  note: s.nullable(s.string()),
};
type Reading = Infer<typeof schema>;

const table = await createTable('./readings', schema, {
  partitionBy: 'day',
  fileFormat: 'parquet',
});
const first = await table.append([
  { device: 'a1', day: 20000, temperature: 19.4 },
  { device: 'b2', day: 20001, temperature: 22.1, note: 'outside' },
]);
const current = await openTable<Reading>('./readings');
```

The type argument on `openTable` describes the rows you expect. The persisted schema controls file decoding. Use `table.schema`, `table.snapshot`, and `table.snapshotId` to inspect the handle. Call `await table.refresh()` for the latest view.

## Values

Column builders create required columns. Wrap a column with `s.nullable(column)` to allow nulls and omitted inputs. Use `s.describe(column, text)` for a column description.

| Builder | JavaScript value |
| --- | --- |
| `s.tinyint()`, `s.smallint()`, `s.int()` | Signed 8-, 16-, or 32-bit integer as a number |
| `s.bigint()`, `s.long()` | Signed 64-bit bigint |
| `s.float()`, `s.double()` | Number |
| `s.boolean()`, `s.string()` | Boolean or string |
| `s.bytes()` | Uint8Array |
| `s.decimal(precision, scale)` | Exact decimal string, such as `'123.45'`, up to 38 digits |
| `s.date()` | Integer days since 1970-01-01 |
| `s.timestamp(p)`, `s.timestampLtz(p)` | Bigint microseconds for precision 0–6, nanoseconds for 7–9. The default precision is 6. |
| `s.row({ ... })` | Object with the declared fields |
| `s.array(element)` | Array of element values |
| `s.map(key, value)` | Map with defined keys |

Use distinct map keys after conversion to the declared type. For example,
`'1.0'` and `'1.00'` both represent `'1.00'` in `s.decimal(6, 2)`. Binary and
nested keys compare by content. If keys collide, the write reports
`INVALID_ARGUMENT` with the field path before staging files.

Use `timestamp` for wall-clock values on a timezone-free epoch timeline and `timestampLtz` for instants. Avro supports timestamps through microsecond precision. Use Parquet for nanosecond values.

## Plan and scan

```ts
const files = await current.plan({ where: { day: 20001 } });
const warmer = await current.read({
  columns: ['device', 'temperature'],
  where: row => row.temperature > 20,
  limit: 10,
});
for await (const row of current.scan({ where: { day: 20000 } })) {
  console.log(row.device);
}
```

An equality object combines its fields with AND. It uses partition values and available file statistics for pruning. On fixed buckets with the default hash, supply every `bucketKey` field to select one bucket per matching partition. The default bucket key consists of the primary key fields outside the partition key. For example, on a table partitioned by `region` with primary key `['region', 'id']`, `where: { id: 7 }` selects one bucket in each region. Add `region: 'eu'` to search a single region.

You can reuse a key or filter across concurrent reads. `get`, `count`, `plan` and `read` capture the selection when called. A lazy `scan` captures it on the first pull. The original abort signal stays active throughout the scan.

Use synchronous callbacks for filters and updates. A filter receives a copy of the full logical row and returns `true` or `false`. An update callback returns an object with the columns to change. Each matching result keeps its original values until you explicitly update them.

Primary-key scans merge versions before testing value predicates. `plan()` lists the candidate files and their paths, bucket numbers, sizes, and physical row counts. `count()` returns a logical count. Scan order follows file planning and bucket traversal.

## Change data

Choose `primaryKey` for deduplication. Include all partition columns and at least one additional key column. The default is a single fixed bucket. Set `bucket` to distribute keys, and `bucketKey` to choose a subset of the non-partition primary key. With `sequenceField`, the greatest field value wins by default. A later internal sequence breaks ties.

```ts
const corrected = await first.update({ device: 'a1' }, row => ({
  temperature: row.temperature + 0.5,
}));
const remaining = await corrected.delete({ device: 'b2' });
const compacted = await remaining.compact({ maxRowsPerFile: 50000 });
```

Append tables keep duplicate rows. Updates and deletes rewrite the affected files. On primary-key tables, use `upsert` for whole-row replacements and `update` for patches to non-key fields. A delete writes a tombstone for each matching key. For a key change, delete the previous key and upsert the new row.

Use plain objects with enumerable string keys for rows, nested rows, equality filters and update patches. Resolve asynchronous inputs first, for example with `await table.append(await Promise.all(pendingRows))`. The writer validates the entire batch before staging files. Pass `{}` explicitly to update every row. For a full reset, use `overwrite([])`.

`append`, `upsert`, `overwrite`, and `overwritePartitions` capture the batch and its nested values when called. `update` captures an object patch at the same point. You can reuse the input array, rows, maps and byte buffers while the write is pending.

An `update` or `delete` predicate receives its own copy of the row. An update callback receives a fresh copy of the original row and returns the columns to change. Each result is captured before the next callback, so a callback can reuse nested values across rows.

`overwrite(rows)` replaces the full table, and `overwrite([])` clears it. `overwritePartitions(rows)` replaces only partitions represented in the input batch. `compact()` rewrites live data, preserving historical snapshots and sequence-field deletion ordering.

Each write, including compaction, captures `maxRowsPerFile` and `properties` when called. Use a plain object with enumerable string keys and string values for commit metadata, such as `{ properties: { offset: '20' } }`. You can reuse the options for the next batch while this write is pending. The original `signal` stays active through the final check before snapshot publication.

## History, tags and changes

```ts
await first.createTag('opening');
const earlier = await compacted.at('opening');
const original = await compacted.at(1);
const asOf = await openTable('./readings', { asOf: new Date(first.snapshot!.timeMillis) });

for await (const change of compacted.changes(first.snapshotId)) {
  console.log(change.snapshotId, change.kind, change.before, change.after);
}
```

Use `history()`, `schemas()`, and `tags()` to list metadata. Tags store the snapshot and its manifest references. Remove a tag with `dropTag(name)`.

`changes(after)` starts just after the supplied ID and runs through the handle's snapshot. Use 0 to replay from the beginning. Keep the snapshots and files in the requested range available. Each change describes the net logical result of a commit. Append tables preserve duplicate counts when comparing added and retired files. Maps compare by key and value regardless of insertion order. Arrays compare in element order.

On primary-key tables, replay merges new files into the latest rows for each affected bucket. It keeps up to 16,384 keys across recent buckets, or one larger bucket. When replay resumes partway through history, it loads each bucket's starting state on first use. Compaction preserves the logical rows and refreshes the file inventory for subsequent changes.

`watch({ after, intervalMs, signal })` polls for new snapshots and yields the same change records. It starts at the handle's current snapshot by default. Persist progress after consuming every change for a snapshot. An AbortController stops a poll or scan.

## Evolve the schema

```ts
const revised = await compacted.alter(
  { rename: 'note', to: 'description' },
  { add: 'quality', column: s.nullable(s.int()) },
  { move: 'quality', after: 'device' },
  { comment: 'Daily sensor observations' },
);
```

Schema changes publish a new schema version. Read the latest schema with `openTable`, or the schema of a specific data commit with `at`. Renames preserve field IDs. Newly added nullable columns read as null in earlier files. Use `{ drop: 'quality' }` to remove a column or `{ widen: 'quality', to: s.bigint() }` to widen signed integers. Float columns widen to double. Keep partition, primary-key, bucket, and ordering columns stable. The returned handle uses the general row type after a dynamic schema change.

## Local warehouses and S3

```ts
import { FileSystemCatalog } from 'paimon-typescript';

const catalog = new FileSystemCatalog('./warehouse');
await catalog.createDatabase('sensors');
const readings = await catalog.createTable('sensors', 'readings', schema);
console.log(await catalog.listTables('sensors'));
```

The table lives under `warehouse/sensors.db/readings`. Use `catalog.openTable(database, table)` to reopen it.

For S3, install `@aws-sdk/client-s3` alongside this package. Supply a configured client and an object prefix.

```ts
import { S3Client } from '@aws-sdk/client-s3';
import { S3Storage } from 'paimon-typescript/s3';

const client = new S3Client({ region: 'eu-west-1' });
const store = new S3Storage({ client, bucket: 'example', prefix: 'sensors.db/readings' });
const remote = await openTable<Reading>(store);
console.log(await remote.count());
client.destroy();
```

Use an endpoint with consistent listings, byte-range reads and [conditional object creation](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html). The SDK sends `If-None-Match: *` for immutable objects. A custom `Storage` implements `list(directory)` for direct child names, `read(path)`, atomic `create(path, bytes)` returning false on conflict, `replace(path, bytes)` for hints, and `remove(path)` for tags. Optional `readRange(path, offset, length)` supplies exact byte ranges.

## Concurrency and resource use

Writers publish a snapshot after its data, manifests, and manifest lists are ready. Local publication uses a same-directory hard link. Snapshot discovery reads committed filenames, with `LATEST` and `EARLIEST` maintained as hints for other engines. Concurrent writers compete for a single snapshot ID. On a `PaimonError` with code `CONFLICT`, refresh the handle and recompute the intended change. Coordinate schema changes and table maintenance with other writers.

Use `scan` for incremental consumption. The append reader streams data files. The primary-key reader retains the winning records for one partition and bucket at a time. Writes group the input batch in memory, and compaction collects the merged result. Size batches and buckets for the available memory. Keep expired snapshots and unreferenced file cleanup under the warehouse's retention policy.
