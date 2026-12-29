import { streamParquet, writeParquet, type RangeFile } from 'parquet-typescript';
import { parquetFooter, parquetFormat, parquetSchema, parquetThrift } from 'parquet-typescript/internal';
import { valid } from './errors.js';
import { base, parameters, parquetField, type DataField, type DataType, type Row, type TableSchema } from './schema.js';

const day = 86400000000000n;
const epoch = 2440588n;

function int96Value(value: unknown) {
  const nanos = value as bigint;
  const time = (nanos % day + day) % day;
  const bytes = Buffer.alloc(12);
  bytes.writeBigInt64LE(time);
  bytes.writeInt32LE(Number((nanos - time) / day + epoch), 8);
  return bytes;
}

type Encode = (value: unknown) => unknown;

function encodeRow(fields: DataField[]) {
  const conversions = fields.flatMap(({ name, type }) => {
    const encode = encoder(type);
    return encode ? [{ name, encode }] : [];
  });
  if (!conversions.length) return;
  return (row: Row) => {
    const result = { ...row };
    for (const { name, encode } of conversions) result[name] = encode(row[name]);
    return result;
  };
}

function encoder(type: DataType): Encode | undefined {
  if (typeof type === 'string') {
    if (base(type).startsWith('TIMESTAMP(') && parameters(type)[0]! > 6) {
      return value => value == null ? null : int96Value(value);
    }
  } else if (type.fields) {
    const row = encodeRow(type.fields);
    if (row) return value => value == null ? null : row(value as Row);
  } else if (type.element) {
    const element = encoder(type.element);
    if (element) return value => value == null ? null : (value as unknown[]).map(element);
  } else {
    const key = encoder(type.key!);
    const item = encoder(type.value!);
    if (key || item) return value => value == null ? null : new Map(Array.from(
      value as Map<unknown, unknown>, ([k, v]) => [key ? key(k) : k, item ? item(v) : v]));
  }
}

export function parquetData(fields: DataField[], rows: Row[]) {
  const encode = encodeRow(fields);
  const data = writeParquet(fields.map(parquetField), encode ? rows.map(encode) : rows,
    { compression: 'zstd', pageVersion: 'v1' });
  if (!encode) return data;
  const bytes = Buffer.from(data.buffer, data.byteOffset, data.byteLength);
  const start = bytes.length - 8 - parquetFooter.parquetFooterLength(bytes, bytes.length);
  const { wire } = parquetFooter.parseParquetFooter(bytes.subarray(start, -8));
  return Buffer.concat([bytes.subarray(0, start), timestampFooter(wire, true)]);
}

// Both Java releases use INT96 for nanos. Older Java readers interpret
// INT64 nanos as milliseconds, while generic INT96 readers infer micros.
// Plain and dictionary entries share the fixed[12] layout. Adapt just the
// footer, preserving all original page offsets and range reads.
function timestampFooter(wire: parquetThrift.WireStruct, writing: boolean): Buffer {
  const int96 = parquetFormat.parquetTypes.indexOf('INT96');
  const fixed = parquetFormat.parquetTypes.indexOf('FIXED_LEN_BYTE_ARRAY');
  const { field_2: schema, field_4: groups } = wire;
  const columns = new Set<number>();
  let index = 0;
  for (const field of parquetThrift.wireStructures(schema, 'schema')) {
    if (field.field_1 === undefined) continue;
    if (writing) {
      // Decimals can also occupy twelve bytes. Only timestamps use an
      // unannotated fixed-width column in the Paimon writer.
      if (field.field_1 === fixed && field.field_2 === 12 && !field.field_6 && !field.field_10) {
        columns.add(index);
        field.field_1 = int96;
        delete field.field_2;
      }
    } else if (field.field_1 === int96) {
      columns.add(index);
      field.field_1 = fixed;
      field.field_2 = 12;
    }
    index++;
  }
  valid(columns.size, 'Expected a nanosecond timestamp column');
  for (const group of parquetThrift.wireStructures(groups, 'row groups')) {
    for (const [i, column] of parquetThrift.wireStructures(group.field_1, 'columns').entries()) {
      if (!columns.has(i)) continue;
      const meta = parquetThrift.wireStruct(column.field_3);
      valid(meta && meta.field_1 === (writing ? fixed : int96), 'Unexpected timestamp column layout');
      meta.field_1 = writing ? int96 : fixed;
      if (writing) {
        // Keep Java's column order metadata for the other columns.
        // Bytewise order gives unsafe timestamp bounds and page indexes.
        delete meta.field_12;
        delete column.field_6;
        delete column.field_7;
      }
    }
  }
  const footer = parquetThrift.compactStruct(wire);
  const trailer = Buffer.alloc(8);
  trailer.writeUInt32LE(footer.length);
  trailer.write('PAR1', 4);
  return Buffer.concat([footer, trailer]);
}

function withFooter(input: RangeFile, start: number, suffix: Uint8Array): RangeFile {
  return {
    size: start + suffix.length,
    async read(offset, length) {
      if (offset >= start) return suffix.subarray(offset - start, offset - start + length);
      if (offset + length <= start) return input.read(offset, length);
      const prefix = await input.read(offset, start - offset);
      return Buffer.concat([prefix, suffix.subarray(0, offset + length - start)]);
    },
  };
}

export async function parquetRows(input: RangeFile, source: TableSchema, selected: DataField[],
  columns: string[], thin: boolean, signal?: AbortSignal) {
  const nanos = selected.some(f => encoder(f.type));
  if (thin && !nanos && selected.length === source.fields.length) {
    return streamParquet(input, signal ? { signal } : {});
  }
  if (thin || nanos) {
    // Cache this suffix for the decoder. Thin files can omit partition
    // columns or store a primary key under its physical _KEY_ name.
    valid(input.size >= 12, 'Invalid Parquet file size');
    const window = Math.min(4096, input.size);
    let suffix = Buffer.from(await input.read(input.size - window, window));
    signal?.throwIfAborted();
    const length = parquetFooter.parquetFooterLength(suffix, input.size);
    const start = input.size - length - 8;
    if (length + 8 > window) {
      suffix = Buffer.concat([await input.read(start, length + 8 - window), suffix]);
      signal?.throwIfAborted();
    }
    const { metadata, wire } = parquetFooter.parseParquetFooter(suffix.subarray(-length - 8, -8));
    if (thin) {
      const names = new Set(parquetSchema.parquetSchema(metadata).children.map(c => c.element.name));
      columns = columns.flatMap(name => {
        if (names.has(name)) return [name];
        if (source.partitionKeys.includes(name)) return [];
        return [source.primaryKeys.includes(name) ? '_KEY_' + name : name];
      });
    }
    const offset = input.size - suffix.length;
    if (nanos && metadata.schema.some(f => f.type === 'INT96')) {
      suffix = Buffer.concat([suffix.subarray(0, start - offset), timestampFooter(wire, false)]);
    }
    input = withFooter(input, offset, suffix);
  }
  return streamParquet(input, { columns, ...(signal && { signal }) });
}
