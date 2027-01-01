# Format compatibility

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](guide.md)

The implementation follows the [Apache Paimon storage specification](https://paimon.apache.org/docs/2.1/concepts/spec/) and checks the resulting files with Apache Paimon's Java reader and writer.

| Area | Implemented layouts and behavior |
| --- | --- |
| Table state | Filesystem schemas and snapshot JSON, numeric snapshot discovery, base and delta manifest lists, snapshot tags |
| Metadata | Version 2 Avro manifest records, ADD and DELETE entries, BinaryRow partitions, key bounds, column statistics and sequence ranges |
| Data | Parquet or Avro, Zstandard output, full rows and thin primary-key rows |
| Append | Bucketless layout and fixed buckets with explicit bucket keys |
| Primary keys | Fixed buckets, default hash, deduplication, sequence fields, updates and tombstones |
| Evolution | Stable field IDs, nullable additions, top-level rename, move, drop, numeric widening and higher timestamp precision |
| Storage | Local files, in-memory objects and S3-compatible stores with conditional creation |

The native writer targets main-branch, snapshot-managed tables with full-row data, default bucketing and `changelog-producer=none`. Use the Java engine for dynamic-bucket writes, other merge engines, index maintenance, deletion vectors, row tracking, data evolution, external files, and ORC. These workflows have additional physical metadata and commit requirements.

## Reference checks

Run `npm test` for the local suite. The fixtures in `test/fixtures` come from Apache Paimon Java 2.1.1. They contain two real commits each, including a null partition in the append table and an update and deletion in the primary-key table. The manifest schemas in `src` come from those Avro container headers.

Run `npm run test:java` from the repository root with JDK 17. Set `JAVA_HOME` to select a JDK. The script uses Maven Central artifacts, verifies their SHA-256 checksums and caches them under `~/.cache/paimon-typescript/parity`. It runs separately from the local suite.

The reference program creates a fresh warehouse for each run. For both Java 1.4.2 and 2.1.1 it checks these paths in Parquet and Avro.

1. Java creates a partitioned table, commits two batches and reads its own result.
2. TypeScript reads both snapshots, writes another commit and checks it through Java.
3. TypeScript creates a second table, writes the corresponding history, checks the rows through Java and compacts the table.
4. Java appends to that table and TypeScript reopens it and checks the rows.
5. Additional tables exchange decimals, timestamps, dates, bytes, nested records and arrays with nullable elements.
6. TypeScript looks up composite bucket keys in Java-written files. The checks cover key order, nullable strings, signed zeros and the distinction between finite values and `NaN`.
7. Java increases the precision of top-level and nested Parquet timestamps and renames a nested field. Both readers verify the values across compaction, including times before the epoch and the boundaries of signed nanoseconds.
8. Both readers select the same rows for descending nullable sequence fields before and after compaction.

Floating-point sequence fields follow Java 2.1.1 ordering, where `-0` sorts below `+0`. Java 1.4.2 treats those two values as a tie. For consistent results across releases, use a single sign for zero in sequence fields.

The 2.1.1 suite also exercises thin primary-key Parquet files. The S3 suite runs the AWS SDK against an in-process HTTP server that implements the operations used by the adapter.

## Format references

- [Snapshots and publication](https://paimon.apache.org/docs/2.1/concepts/spec/snapshot/)
- [Manifest entries and file statistics](https://paimon.apache.org/docs/2.1/concepts/spec/manifest/)
- [Data file layouts](https://paimon.apache.org/docs/2.1/concepts/spec/datafile/)
- [Apache Paimon Java sources](https://github.com/apache/paimon)
