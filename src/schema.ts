import { check, integer, supported, valid } from './errors.js';
import type { ParquetField, ParquetType } from 'parquet-typescript';

export type Row = Record<string, unknown>;
export type DataType = string | {
  type: string;
  fields?: DataField[];
  element?: DataType;
  key?: DataType;
  value?: DataType;
};
export interface DataField { id: number; name: string; type: DataType; description?: string; defaultValue?: string }
export interface TableSchema {
  version: number;
  id: number;
  fields: DataField[];
  highestFieldId: number;
  primaryKeys: string[];
  partitionKeys: string[];
  options: Record<string, string>;
  comment?: string;
  timeMillis: number;
}

declare const columnValue: unique symbol;
export interface Column<T = unknown> {
  readonly type: DataType;
  readonly description?: string;
  readonly [columnValue]?: T;
}
export type Shape = Record<string, Column>;
export type Infer<S extends Shape> = { -readonly [K in keyof S]: S[K] extends Column<infer T> ? T : never };
export type Input<R extends Row> = {
  [K in keyof R as null extends R[K] ? never : K]: R[K]
} & { [K in keyof R as null extends R[K] ? K : never]?: R[K] };

export interface CreateOptions<K extends string = string> {
  primaryKey?: K | readonly K[];
  partitionBy?: K | readonly K[];
  fileFormat?: 'parquet' | 'avro';
  bucket?: number;
  bucketKey?: K | readonly K[];
  sequenceField?: K | readonly K[];
  comment?: string;
  options?: Readonly<Record<string, string>>;
}

export function sql(type: DataType): string {
  return (typeof type === 'string' ? type : type.type).toUpperCase();
}
export function base(type: DataType): string { return sql(type).replace(/ NOT NULL$/, ''); }
export function required(type: DataType): boolean { return sql(type).endsWith(' NOT NULL'); }
function nullability(type: DataType, nullable: boolean): DataType {
  const name = base(type) + (nullable ? '' : ' NOT NULL');
  return typeof type === 'string' ? name : { ...type, type: name };
}
function column<T>(type: DataType): Column<T> { return { type: nullability(type, false) }; }
function timeType(precision: number, zone: boolean): Column<bigint> {
  check(Number.isInteger(precision) && precision >= 0 && precision <= 9, 'Expected timestamp precision 0–9');
  return column('TIMESTAMP(' + precision + ')' + (zone ? ' WITH LOCAL TIME ZONE' : ''));
}

export const s = {
  boolean: () => column<boolean>('BOOLEAN'),
  tinyint: () => column<number>('TINYINT'),
  smallint: () => column<number>('SMALLINT'),
  int: () => column<number>('INT'),
  bigint: () => column<bigint>('BIGINT'),
  long: () => column<bigint>('BIGINT'),
  float: () => column<number>('FLOAT'),
  double: () => column<number>('DOUBLE'),
  string: () => column<string>('STRING'),
  bytes: () => column<Uint8Array>('BYTES'),
  date: () => column<number>('DATE'),
  timestamp: (precision = 6) => timeType(precision, false),
  timestampLtz: (precision = 6) => timeType(precision, true),
  decimal(precision: number, scale: number): Column<string> {
    check(Number.isInteger(precision) && precision >= 1 && precision <= 38 &&
      Number.isInteger(scale) && scale >= 0 && scale <= precision, 'Invalid decimal precision or scale');
    return column('DECIMAL(' + precision + ', ' + scale + ')');
  },
  nullable<T>(col: Column<T>): Column<T | null> {
    return { ...col, type: nullability(col.type, true) };
  },
  describe<T>(col: Column<T>, description: string): Column<T> { return { ...col, description }; },
  array<T>(col: Column<T>): Column<T[]> { return column({ type: 'ARRAY', element: col.type }); },
  map<K, V>(key: Column<K>, value: Column<V>): Column<Map<K, V>> {
    return column({ type: 'MAP', key: key.type, value: value.type });
  },
  row<S extends Shape>(shape: S): Column<Infer<S>> {
    return column({ type: 'ROW', fields: fieldsOf(shape) });
  },
  struct<S extends Shape>(shape: S): S { return shape; },
};

export function fieldsOf(shape: Shape, start = 0): DataField[] {
  let next = start;
  function assign(t: DataType): DataType {
    if (typeof t === 'string') return t;
    if (t.fields) return { ...t, fields: t.fields.map(f => ({ ...f, id: next++, type: assign(f.type) })) };
    if (t.element) return { ...t, element: assign(t.element) };
    return { ...t, key: assign(t.key!), value: assign(t.value!) };
  }
  return Object.entries(shape).map(([name, col]) => {
    check(col && col.type, 'Expected a column definition for ' + name);
    return { id: next++, name, type: assign(col.type),
      ...(col.description === undefined ? {} : { description: col.description }) };
  });
}

export function allFields(fields: DataField[], visitScalar?: (type: string) => void): DataField[] {
  const result: DataField[] = [];
  function visit(t: DataType) {
    if (typeof t === 'string') return visitScalar?.(t);
    if (t.fields) visitFields(t.fields);
    if (t.element) visit(t.element);
    if (t.key) visit(t.key);
    if (t.value) visit(t.value);
  }
  function visitFields(children: DataField[]) {
    for (const f of children) { result.push(f); visit(f.type); }
  }
  visitFields(fields);
  return result;
}

export function select(fields: DataField[], names: readonly string[]): DataField[] {
  check(new Set(names).size === names.length, 'Duplicate column in selection');
  return names.map(name => {
    const field = fields.find(f => f.name === name);
    check(field, 'Unknown column ' + name);
    return field;
  });
}

export function keys(schema: TableSchema): DataField[] {
  return select(schema.fields, schema.primaryKeys.filter(k => !schema.partitionKeys.includes(k)));
}

export function optionFields(schema: TableSchema, option: string): DataField[] {
  const value = schema.options[option];
  return value ? select(schema.fields, value.split(',').map(s => s.trim())) : [];
}

export function bucketFields(schema: TableSchema, primary = keys(schema)): DataField[] {
  const explicit = optionFields(schema, 'bucket-key');
  return explicit.length ? explicit : primary;
}

function names(input?: string | readonly string[]): string[] {
  return typeof input === 'string' ? [input] : [...(input ?? [])];
}

// Paimon stores these lists as trimmed, comma-separated names with no escaping.
function encodeNames(option: string, input: string | readonly string[]) {
  check(typeof input === 'string' || Array.isArray(input), 'Expected a column name or array for ' + option);
  const columns = names(input);
  for (const name of columns) {
    check(typeof name === 'string' && name.length && name === name.trim() && !name.includes(','),
      'Invalid column name for ' + option + '. Use an array for multiple columns and trim each name.');
  }
  return columns.join(',');
}

export function newSchema(shape: Shape, create: CreateOptions): TableSchema {
  const primaryKeys = names(create.primaryKey);
  const partitionKeys = names(create.partitionBy);
  const fields = fieldsOf(shape);
  for (const field of select(fields, primaryKeys)) field.type = nullability(field.type, false);
  const options = { 'file.format': 'parquet', ...create.options } as Record<string, string>;
  if (create.fileFormat) options['file.format'] = create.fileFormat;
  if (create.bucket !== undefined) options.bucket = String(create.bucket);
  const { bucketKey, sequenceField } = create;
  if (bucketKey !== undefined) options['bucket-key'] = encodeNames('bucketKey', bucketKey);
  if (sequenceField !== undefined) options['sequence.field'] = encodeNames('sequenceField', sequenceField);
  if (primaryKeys.length) options.bucket ??= '1';
  const schema = {
    version: 3, id: 0, fields, highestFieldId: allFields(fields).length - 1, partitionKeys,
    primaryKeys, options, timeMillis: Date.now(),
    ...(create.comment === undefined ? {} : { comment: create.comment }),
  };
  validateSchema(schema, true);
  return schema;
}

function validateFields(fields: DataField[]) {
  check(Array.isArray(fields) && fields.length > 0, 'Expected at least one column');
  const seen = new Set<string>();
  for (const f of fields) {
    check(typeof f.name === 'string' && f.name.trim() && !seen.has(f.name) &&
      !/^(_KEY_|_VALUE_KIND$|_SEQUENCE_NUMBER$|_ROW_ID$|__proto__$)/i.test(f.name),
    'Duplicate, empty or reserved column name ' + f.name);
    seen.add(f.name);
    integer(f.id, 'field id');
    valid(f.defaultValue == null || typeof f.defaultValue === 'string', 'Invalid default value for ' + f.name);
    check(f.type && (typeof f.type === 'string' || typeof f.type.type === 'string'), 'Invalid field type');
    if (typeof f.type !== 'string' && f.type.fields) validateFields(f.type.fields);
    parquetType(f.type);
  }
}

function validateAvroScalar(type: string) {
  supported(!base(type).startsWith('TIMESTAMP') || parameters(type)[0]! <= 6,
    'Avro timestamps support up to microsecond precision');
}

export function validateSchema(schema: TableSchema, writing = false) {
  valid(schema && Array.isArray(schema.primaryKeys) && Array.isArray(schema.partitionKeys)
    && schema.options && Object.values(schema.options).every(v => typeof v === 'string'), 'Invalid schema');
  supported([1, 2, 3].includes(schema.version), 'Unsupported schema version ' + schema.version);
  integer(schema.id, 'schema id');
  validateFields(schema.fields);
  const ids = allFields(schema.fields).map(f => f.id);
  valid(new Set(ids).size === ids.length && ids.every(id => id <= schema.highestFieldId), 'Invalid field IDs');
  const pk = select(schema.fields, schema.primaryKeys);
  const part = select(schema.fields, schema.partitionKeys);
  const bucketKeys = optionFields(schema, 'bucket-key');
  const order = optionFields(schema, 'sequence.field');
  const opts = schema.options;
  for (const name of ['data-file.prefix', 'data-file.path-directory']) {
    const value = opts[name];
    if (value !== undefined) {
      check(value.split('/').every(p => p && !p.includes('\\') && p !== '.' && p !== '..' && !p.includes('\0')),
        'Invalid ' + name);
      if (name === 'data-file.prefix') check(!value.includes('/'), 'Expected a file name prefix');
    }
  }
  const bucket = Number(opts.bucket ?? -1);
  check(bucket === -1 || (Number.isInteger(bucket) && bucket > 0 && bucket <= 2147483647), 'Invalid bucket count');
  check([...pk, ...part, ...bucketKeys, ...order].every(f => typeof f.type === 'string'), 'Expected scalar key columns');
  supported(part.every(f => /^(STRING|VARCHAR|CHAR|TINYINT|SMALLINT|INT|BIGINT|BOOLEAN|DATE|DECIMAL)/.test(base(f.type))),
    'Unsupported partition column type');
  check(bucketKeys.every(f => !part.includes(f)), 'Partition fields cannot be bucket keys');
  check(['ascending', 'descending'].includes(opts['sequence.field.sort-order'] ?? 'ascending'), 'Invalid sequence sort order');
  if (pk.length) {
    supported(part.every(f => pk.includes(f)) && keys(schema).length, 'Primary key must include the partitions and a data column');
    check(pk.every(f => required(f.type)), 'Primary keys must be required');
    check(bucketKeys.every(f => keys(schema).includes(f)), 'Bucket keys must be non-partition primary keys');
  }
  supported(!opts['merge-engine'] || opts['merge-engine'] === 'deduplicate', 'Unsupported merge engine ' + opts['merge-engine']);
  for (const k of ['data-evolution.enabled', 'deletion-vectors.enabled', 'row-tracking.enabled',
    'sequence.snapshot-ordering', 'ignore-delete', 'deduplicate.ignore-delete']) {
    supported(opts[k]?.toLowerCase() !== 'true', 'Unsupported option ' + k);
  }
  if (writing) {
    supported(!pk.length || bucket > 0, 'Primary-key writes require fixed buckets');
    check(pk.length || bucket === -1 || bucketKeys.length, 'Fixed append buckets require bucketKey');
    check(!bucketKeys.length || bucket > 0, 'Bucket keys require a positive bucket count');
    check(!order.length || pk.length, 'Sequence fields require a primary key');
    const format = (opts['file.format'] ?? 'parquet').toLowerCase();
    supported(['parquet', 'avro'].includes(format), 'Writes require Parquet or Avro');
    if (format === 'avro') {
      // Array elements and map keys and values have types but no field IDs.
      for (const field of allFields(schema.fields, validateAvroScalar)) {
        supported(/^[A-Za-z_][A-Za-z0-9_]*$/.test(field.name), 'Invalid Avro column name ' + field.name);
      }
    }
    supported((opts['bucket-function.type'] ?? 'default') === 'default', 'Writes require default bucketing');
    supported((opts['changelog-producer'] ?? 'none') === 'none', 'Writes require changelog-producer=none');
    supported(!opts['rowkind.field'], 'Writes with a rowkind.field require a changelog writer');
  }
}

export function parameters(type: DataType): number[] {
  return (base(type).match(/\d+/g) ?? []).map(Number);
}
export function parquetField(field: DataField): ParquetField {
  return { name: field.name, type: parquetType(field.type), required: required(field.type) };
}
export function parquetType(type: DataType): ParquetType {
  const name = base(type);
  if (typeof type !== 'string') {
    if (name === 'ROW' && type.fields) return { type: 'struct', fields: type.fields.map(parquetField) };
    if (name === 'ARRAY' && type.element) return { type: 'list', element: parquetType(type.element), elementRequired: required(type.element) };
    if (name === 'MAP' && type.key && type.value) return { type: 'map', key: parquetType(type.key),
      value: parquetType(type.value), valueRequired: required(type.value) };
  }
  switch (name) {
    case 'BOOLEAN': return 'boolean';
    case 'TINYINT': case 'SMALLINT': case 'INT': return 'int';
    case 'BIGINT': return 'long';
    case 'FLOAT': return 'float';
    case 'DOUBLE': return 'double';
    case 'DATE': return 'date';
    case 'STRING': return 'string';
    case 'BYTES': return 'binary';
  }
  if (/^(VAR)?CHAR\(\d+\)$/.test(name)) return 'string';
  if (/^(VAR)?BINARY\(\d+\)$/.test(name)) return 'binary';
  if (/^DECIMAL\(\d+, ?\d+\)$/.test(name)) {
    const [p, scale] = parameters(type);
    check(p && p <= 38 && scale! <= p, 'Invalid decimal type');
    return `decimal(${p},${scale!})`;
  }
  if (/^TIMESTAMP\([0-9]\)( WITH LOCAL TIME ZONE)?$/.test(name)) {
    const ns = parameters(type)[0]! > 6;
    // The Paimon Parquet writer emits these twelve bytes as native INT96.
    if (ns) return 'fixed[12]';
    return name.includes('ZONE') ? 'timestamptz' : 'timestamp';
  }
  supported(false, 'Unsupported Paimon type ' + name);
}
