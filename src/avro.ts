import { decodeAvroDecimal, encodeAvroDecimal, streamAvro, writeAvro,
  type AvroNode, type AvroSchema } from 'avro-type';
import type { RangeFile } from 'parquet-typescript';
import { supported } from './errors.js';
import { base, parameters, required, type DataField, type DataType, type Row } from './schema.js';
import { decimalOptions, uniqueMap } from './values.js';

const stringKey = (type: DataType) => /^(STRING|VARCHAR|CHAR)/.test(base(type));

function record(name: string, fields: DataField[], names = new Set<string>()): AvroNode {
  // Paimon joins field names with underscores, so a.b and a_b can share a name.
  // Reserve record<N> for collisions. All ordinary child names contain an underscore.
  if (names.has(name)) name = 'record' + names.size;
  names.add(name);
  return {
    type: 'record', name,
    fields: fields.map(f => ({
      name: f.name, type: avroType(f.type, name + '_' + f.name, names),
      ...(!required(f.type) && { default: null }),
    })),
  };
}

function avroType(type: DataType, name: string, names: Set<string>): AvroSchema {
  const result = avroValue(type, name, names);
  return required(type) ? result : ['null', result];
}
function avroValue(type: DataType, name: string, names: Set<string>): AvroNode | string {
  if (typeof type !== 'string') {
    if (type.fields) return record(name, type.fields, names);
    if (type.element) return { type: 'array', items: avroType(type.element, name, names) };
    if (stringKey(type.key!)) return { type: 'map', values: avroType(type.value!, name, names) };
    return { type: 'array', logicalType: 'map', items: record(name, [
      { id: 0, name: 'key', type: type.key! }, { id: 1, name: 'value', type: type.value! },
    ], names) };
  }
  const t = base(type);
  if (t === 'BOOLEAN' || t === 'FLOAT' || t === 'DOUBLE') return t.toLowerCase();
  if (t === 'BIGINT') return 'long';
  if (t === 'DATE') return { type: 'int', logicalType: 'date' };
  if (t.includes('BINARY') || t === 'BYTES') return 'bytes';
  if (stringKey(type)) return 'string';
  if (t.startsWith('DECIMAL')) return { type: 'bytes', logicalType: 'decimal', ...decimalOptions(type) };
  if (t.startsWith('TIMESTAMP')) {
    const p = parameters(type)[0]!;
    supported(p <= 6, 'Avro timestamp precision must be at most 6');
    const prefix = t.includes('ZONE') ? 'local-timestamp-' : 'timestamp-';
    return { type: 'long', logicalType: prefix + (p <= 3 ? 'millis' : 'micros') };
  }
  return 'int';
}

function convert(type: DataType, v: unknown, writing: boolean, name: string): unknown {
  if (v == null) return null;
  if (typeof type !== 'string') {
    if (type.fields) return convertRow(type.fields, v as Row, writing, name + '.');
    if (type.element) return (v as unknown[]).map(x => convert(type.element!, x, writing, name + '[]'));
    const value = (x: unknown) => convert(type.value!, x, writing, name + '.value');
    if (stringKey(type.key!)) {
      if (writing) return Object.fromEntries(Array.from(v as Map<string, unknown>, ([k, x]) => [k, value(x)]));
      return new Map(Object.entries(v).map(([k, x]) => [k, value(x)]));
    }
    const key = (x: unknown) => convert(type.key!, x, writing, name + '.key');
    if (writing) return Array.from(v as Map<unknown, unknown>, ([k, x]) => ({ key: key(k), value: value(x) }));
    return uniqueMap(v as Row[], r => key(r.key), r => value(r.value), name, 'CORRUPT_DATA');
  }
  const t = base(type);
  if (t.startsWith('DECIMAL')) return writing ? encodeAvroDecimal(v as string, decimalOptions(type))
    : decodeAvroDecimal(v as Uint8Array, decimalOptions(type));
  if (t.startsWith('TIMESTAMP') && parameters(type)[0]! <= 3) {
    return writing ? (v as bigint) / 1000n : (v as bigint) * 1000n;
  }
  return v;
}

function convertRow(fields: DataField[], row: Row, writing: boolean, path = ''): Row {
  return Object.fromEntries(fields.map(f => [f.name, convert(f.type, row[f.name], writing, path + f.name)]));
}

// Most Avro scalars already have the table representation. The file reader
// projects by field ID after it has consumed the hidden key and version fields.
function conversions(fields: DataField[], writing: boolean) {
  const selected = fields.filter(({ type }) => {
    if (typeof type !== 'string') return true;
    const t = base(type);
    return t.startsWith('DECIMAL') || (t.startsWith('TIMESTAMP') && parameters(type)[0]! <= 3);
  });
  if (!selected.length) return;
  return (row: Row) => {
    const converted = { ...row };
    for (const { type, name } of selected) converted[name] = convert(type, row[name], writing, name);
    return converted;
  };
}

export function avroData(fields: DataField[], rows: Row[]) {
  const schema = { ...record('record', fields), namespace: 'org.apache.paimon.avro.generated' };
  const encode = conversions(fields, true);
  return writeAvro(schema, encode ? rows.map(encode) : rows, { codec: 'zstandard' });
}

export async function* avroRows(file: RangeFile, fields: DataField[], signal?: AbortSignal) {
  const source = { size: file.size, readRange: file.read.bind(file) };
  const decode = conversions(fields, false);
  for await (const record of streamAvro(source, signal ? { signal } : {})) {
    const row = record as Row;
    yield decode ? decode(row) : row;
  }
}
