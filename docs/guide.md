# Working with Paimon tables

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Table handles](#table-handles) · [Values](#values) · [Plan and scan](#plan-and-scan) · [Look up a batch of primary keys](#look-up-a-batch-of-primary-keys) · [Change data](#change-data) · [History, tags and changes](#history-tags-and-changes) · [Evolve the schema](#evolve-the-schema) · [Local warehouses and S3](#local-warehouses-and-s3) · [Concurrency and resource use](#concurrency-and-resource-use)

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

Use `timestamp` for wall-clock values on a timezone-free epoch timeline and `timestampLtz` for instants. Avro supports timestamps through microsecond precision. Use Parquet for nanosecond values. These precision limits also apply to array elements, map keys and map values. Paimon checks them before publishing a new schema.

For precisions 7 through 9, new Parquet files use Paimon's native INT96 layout for compatibility with Java 1.4 and 2.1. Existing INT64 nanosecond files can share a snapshot with INT96 files. Compaction writes the current layout. When reading the Parquet files directly, select nanosecond precision for INT96 in readers that default to microseconds.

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

Each result owns its binary values, including bytes in nested rows, arrays, map keys and map values. You can edit a returned byte array while a scan or change stream continues. The remaining rows keep their original values.

Append scans check equality filters on matching source types before building the full result row. Historical names follow their field IDs, and widened columns are compared in the current schema.

Use synchronous callbacks for filters and updates. A filter receives a copy of the full logical row and returns `true` or `false`. An update callback returns an object with the columns to change. Each matching result keeps its original values until you explicitly update them.

Primary-key scans use equality conditions on key columns to narrow the rows held in memory. They merge every version of each matching key before testing its other values. For example, `where: { id: 7, status: 'open' }` checks the status of the latest version of order 7. The same rule applies to updates and deletes.

On thin Parquet tables, `columns` also narrows the data pages read from storage. The scan includes the primary key, sequence and filter columns it needs to identify the winning row.

`plan()` lists the candidate files and their paths, bucket numbers, sizes, and physical row counts. `count()` returns a logical count. Scan order follows file planning and bucket traversal.

For append tables, `count({ region: 'eu' })` sums the recorded row counts of matching files when `region` is a partition column. You can filter on any subset of the partition columns, including a null partition value. Keyed counts merge updates and deletes before counting the visible rows.

File planning checks each column's bounds and null count together. When those hints disagree, the scan checks that column against the data and continues using consistent hints from other columns. On keyed tables the planner also checks the bounds against the first and last keys before skipping a file.

Reuse a table handle for repeated lookups. It resolves the file paths and historical schemas once and shares that work across concurrent reads. Each `plan()` result has its own file and partition objects. Use `refresh()` to start with a fresh inventory.

For wide tables, equality filters resolve column IDs once per historical schema and read just the matching statistics. A filter can use a different set of columns from your projection.

## Look up a batch of primary keys

Pass complete keys to `getAll()`. Each visible key appears once in first-request order.
The reader shares data files across requests and resolves revisions and deletes
before projecting the requested columns.

For large batches, `getAll` checks the requested keys against file statistics
within each partition and bucket. It can skip files between
requested keys. The reader uses as many leading key columns as the statistics
reliably cover and reads the file when it needs more information.

```ts
const trips = await createTable('./trips', {
  city: s.string(), id: s.bigint(), fare: s.int(), revision: s.int(),
}, { partitionBy: 'city', primaryKey: ['city', 'id'], sequenceField: 'revision' });
const oslo = { city: 'Oslo', id: 9007199254740993n };
const berlin = { city: 'Berlin', id: 9007199254740993n };
const latest = await trips.upsert([
  { ...oslo, fare: 105, revision: 2 }, { ...berlin, fare: 90, revision: 1 },
]);
const fares = await latest.getAll([berlin, oslo, berlin], { columns: ['fare'] });
// [{ fare: 90 }, { fare: 105 }]
```

Use `get(key)` for a single row. Both calls use the snapshot of the table handle.
An iterable can supply keys in batches, and `getAll` accepts an `AbortSignal` through
its `signal` option.

## Change data

Choose `primaryKey` for deduplication. Include all partition columns and at least one additional key column. The default is a single fixed bucket. Set `bucket` to distribute keys, and `bucketKey` to choose a subset of the non-partition primary key.

With `sequenceField`, the greatest field value wins by default. Set `options: { 'sequence.field.sort-order': 'descending' }` to prefer the smallest value. In either order, a present value wins over null. Equal values, including two nulls, move the comparison to the next field. A later internal sequence breaks ties.

Pass a single column name or an ordered array to `sequenceField` and `bucketKey`. For example, `sequenceField: ['revision', 'step']` compares the revision first and uses the step to break ties. Trim leading and trailing spaces from each name. Reserve commas for separating names in raw Paimon options, such as `options: { 'sequence.field': 'revision,step' }`.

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

`overwrite(rows)` replaces the full table, and `overwrite([])` clears it. `overwritePartitions(rows)` replaces only partitions represented in the input batch. `compact()` rewrites live data, preserving historical snapshots and sequence-field deletion ordering. Compaction and updates preserve untouched floating-point values from Java files, including NaN.

Keep one fixed bucket layout per primary-key partition. After changing the bucket count or bucket key in another engine, use `compact()` to redistribute existing rows or supply the complete replacement data with `overwritePartitions(rows)` or `overwrite(rows)`. New partitions can use the new layout immediately. The writer checks each affected partition before staging data files.

Each write, including compaction, captures `maxRowsPerFile` and `properties` when called. Use a plain object with enumerable string keys and string values for commit metadata, such as `{ properties: { offset: '20' } }`. You can reuse the options for the next batch while this write is pending. The original `signal` stays active through the final check before snapshot publication.

### Resume a stream after filtering or compaction

Save the next source offset with the rows it covers. Use a decimal string for
64-bit offsets. Set `commitEmpty` on `append` or `upsert` to advance the cursor
when a filter removes every row in a batch. The default keeps empty appends
and upserts on the current snapshot.

```ts
const written = await table.append(selected, {
  commitEmpty: true,
  properties: { 'orders.next': String(nextOffset) },
});
const current = await written.refresh();
const saved = await current.latestProperty('orders.next');
if (saved) console.log(saved.snapshotId, BigInt(saved.value));
```

`latestProperty` checks the pinned snapshot first, then follows older snapshots
until it reaches the latest matching write. A compacted table, a tag and an
older snapshot each use their own end of history. The result is `undefined`
when the search reaches the end of the full history without a match. Keep the history through the
last checkpoint. A missing intermediate snapshot raises `NOT_FOUND` so the
caller can restore the saved position before resuming.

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

On append tables, commits that only add files stream insert events as you request them. Break the loop after a sample to leave the remaining data files unopened. One replay shares each historical schema across buckets and commits.

On primary-key tables, replay merges new files into the latest rows for each affected bucket. It keeps up to 16,384 keys across recent buckets, or one larger bucket. When replay resumes partway through history, it loads each bucket's starting state on first use. Compaction preserves the logical rows and refreshes the file inventory for subsequent changes.

`watch({ after, intervalMs, signal })` polls for new snapshots and yields the same change records. It starts at the handle's current snapshot by default. Persist progress after consuming every change for a snapshot. An AbortController stops a poll or scan.

Replay checks the handle's end snapshot before yielding the first change. A watcher also verifies the last snapshot it consumed. If a restore replaces that checkpoint or moves the head behind it, the watcher reports `CONFLICT`. Refresh the handle and choose a starting snapshot from the restored history.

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

Use `{ widen: 'event', to: s.timestamp(9) }` to increase the precision of a wall-clock timestamp, or `s.timestampLtz(9)` for an instant. Moving from precision 6 to 9 preserves the time and changes the bigint unit. For example, `1234567n` microseconds becomes `1234567000n` nanoseconds. The table checks the signed 64-bit range before publishing the change, using file statistics where available.

Tables evolved in Java can carry a `defaultValue` literal on a top-level field. Appends, upserts and overwrites apply it to omitted and null inputs before bucketing and sequence comparison. An update applies defaults to the fields you explicitly set to null. Earlier rows and untouched columns keep their values through replay and compaction.

Defaults support strings, binary values, booleans, integers, floating-point values, decimals, dates and timestamps. For local-time-zone timestamps, supply the instant explicitly in the units shown above.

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

Writers verify the stored schema and snapshot against the handle before staging and again before publication. Readers check the declared file counts and record totals against the manifests. A cancelled write or confirmed conflict triggers cleanup of the files created by that attempt. If a storage response leaves publication uncertain, the writer keeps the staged files available. Refresh the table and check the snapshot and commit properties before retrying.

After a lost creation response, the writer compares the stored schema, tag, data file or manifest with the intended bytes. An exact match lets the operation continue. For snapshots, the writer verifies the complete commit metadata. Cleanup removes only objects whose exclusive creation the writer confirmed.

Small data files upload in groups of up to four, keeping the original order in the manifest. Each group covers up to 100,000 rows or one larger file when you set a higher `maxRowsPerFile`.

Use `scan` for incremental consumption. The append reader streams data files. The primary-key reader retains the winning records for one partition and bucket at a time. Writes group the input batch in memory, and compaction collects the merged result. Size batches and buckets for the available memory. Keep expired snapshots and unreferenced file cleanup under the warehouse's retention policy.
