export { createTable, openTable, Table, type WatchOptions, type ColumnName } from './table.js';
export { s, type Infer, type Input, type Column, type Shape, type Row, type CreateOptions,
  type TableSchema, type DataType, type DataField } from './schema.js';
export { LocalStorage, MemoryStorage, type Storage, type Location } from './storage.js';
export { PaimonError, type ErrorCode } from './errors.js';
export type { DataFile } from './manifest.js';
export type { OpenOptions, Snapshot } from './metadata.js';
export type { ReadOptions, Predicate } from './read.js';
export type { AppendOptions, WriteOptions } from './write.js';
export type { Change } from './changes.js';
export type { SchemaChange } from './evolution.js';
export { FileSystemCatalog } from './catalog.js';
export { isPaimonError } from './error-catalog.js';
