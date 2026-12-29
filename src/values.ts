import { decodeAvroDecimal, encodeAvroDecimal } from 'avro-type';
import { defaultInput } from './defaults.js';
import { check, PaimonError, requireSynchronous, supported, valid } from './errors.js';
import { base, parameters, required, type DataField, type DataType, type Row } from './schema.js';

// A Map would look like an empty filter or a row with every column omitted.
export function isColumnRecord(value: unknown): value is Row {
  if (!value || typeof value !== 'object') return false;
  const proto = Object.getPrototypeOf(value);
  return (proto === Object.prototype || proto === null) && Reflect.ownKeys(value).length === Object.keys(value).length;
}

// Copy just the visible bytes. A short binary value can share a whole Parquet page.
export function copyValue(value: unknown): unknown {
  if (value instanceof Uint8Array) return Uint8Array.from(value);
  if (Array.isArray(value)) return value.map(copyValue);
  if (value instanceof Map) return new Map(Array.from(value, ([k, v]) => [copyValue(k), copyValue(v)]));
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, copyValue(v)]));
  }
  return value;
}

export function decimalOptions(type: DataType) {
  const [precision, scale] = parameters(type);
  return { precision: precision!, scale: scale! };
}

// Rows follow schema order, while nested maps can present the same entries in any order.
function keyContent(value: unknown): unknown {
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value instanceof Map) {
    const entries = Array.from(value, ([k, v]) => {
      const key = keyContent(k);
      return { order: JSON.stringify(key), key, value: keyContent(v) };
    });
    entries.sort((a, b) => a.order < b.order ? -1 : a.order > b.order ? 1 : 0);
    return entries.map(entry => [entry.key, entry.value]);
  }
  if (value && typeof value === 'object') return Object.values(value).map(keyContent);
  if (typeof value === 'bigint' || typeof value === 'number' && !Number.isFinite(value)) return String(value);
  return Object.is(value, -0) ? '-0' : value;
}

export function valueId(value: unknown): string {
  return JSON.stringify(keyContent(value));
}

export function uniqueMap<T>(entries: Iterable<T>, keyOf: (entry: T) => unknown, valueOf: (entry: T) => unknown,
  name: string, code: 'INVALID_ARGUMENT' | 'CORRUPT_DATA') {
  const result = new Map<unknown, unknown>();
  let objects: Set<string> | undefined;
  const duplicate = 'Duplicate map key after conversion for ' + name;
  for (const entry of entries) {
    const key = keyOf(entry);
    check(key != null, 'Map keys must have a value for ' + name, code);
    // Map.set() overwrites equivalent scalars and compares objects by reference.
    if (typeof key === 'object') {
      const id = valueId(key);
      objects ??= new Set();
      check(!objects.has(id), duplicate, code);
      objects.add(id);
    } else {
      check(!result.has(key), duplicate, code);
    }
    result.set(key, valueOf(entry));
  }
  return result;
}

const defaults = new WeakMap<DataField, unknown>();

export function normalizeRow(fields: DataField[], row: Row, path = ''): Row {
  if (!isColumnRecord(row)) {
    requireSynchronous(row, 'Row at ' + (path || 'root'));
    throw new PaimonError('INVALID_ARGUMENT', 'Expected a plain row at ' + (path || 'root'));
  }
  // Common inputs follow schema order. Reordered and sparse rows only need
  // one name lookup per input field, even on very wide schemas.
  let names: Set<string> | undefined;
  const columns = Object.keys(row);
  for (let i = 0; i < columns.length; i++) {
    const name = columns[i]!;
    if (fields[i]?.name === name) continue;
    names ??= new Set(fields.map(f => f.name));
    check(names.has(name), 'Unknown column ' + path + name);
  }
  return Object.fromEntries(fields.map(f => {
    const value = Object.hasOwn(row, f.name) ? row[f.name] : null;
    if (!path && value == null && f.defaultValue != null) {
      if (!defaults.has(f)) defaults.set(f, normalize(f.type, defaultInput(f), f.name));
      return [f.name, defaults.get(f)];
    }
    return [f.name, normalize(f.type, value, path + f.name)];
  }));
}

export function normalize(type: DataType, v: unknown, name: string): unknown {
  if (v == null) {
    check(!required(type), 'Missing required value for ' + name);
    return null;
  }
  const t = base(type);
  const error = 'Expected ' + t + ' for ' + name;
  if (v instanceof Promise) requireSynchronous(v, name);
  if (typeof type !== 'string') {
    if (type.fields) return normalizeRow(type.fields, v as Row, name + '.');
    if (type.element) {
      check(Array.isArray(v), error);
      return Array.from(v, x => normalize(type.element!, x, name + '[]'));
    }
    check(v instanceof Map, error);
    return uniqueMap(v, ([k]) => normalize(type.key!, k, name + '.key'),
      ([, val]) => normalize(type.value!, val, name + '.value'), name, 'INVALID_ARGUMENT');
  }
  if (t === 'BOOLEAN') check(typeof v === 'boolean', error);
  else if (t === 'STRING' || t.includes('CHAR')) {
    check(typeof v === 'string' && v.isWellFormed(), error);
    if (t !== 'STRING') check(Array.from(v).length <= parameters(type)[0]!, error);
  } else if (t === 'BYTES' || t.includes('BINARY')) {
    check(v instanceof Uint8Array, error);
    if (t !== 'BYTES') check(t.startsWith('VAR') ? v.length <= parameters(type)[0]! : v.length === parameters(type)[0], error);
    return Uint8Array.from(v);
  } else if (t === 'BIGINT' || t.startsWith('TIMESTAMP')) {
    if (Number.isSafeInteger(v)) v = BigInt(v as number);
    check(typeof v === 'bigint' && BigInt.asIntN(64, v) === v, error);
    if (t !== 'BIGINT') {
      const p = parameters(type)[0]!;
      check(v % (10n ** BigInt((p > 6 ? 9 : 6) - p)) === 0n, 'Excess timestamp precision for ' + name);
    }
  } else if (t.startsWith('DECIMAL')) {
    check(typeof v === 'string', error);
    const options = decimalOptions(type);
    return decodeAvroDecimal(encodeAvroDecimal(v, options), options);
  } else if (t === 'DOUBLE' || t === 'FLOAT') {
    check(typeof v === 'number' && Number.isFinite(v), error);
    if (t === 'FLOAT') {
      check(Number.isFinite(Math.fround(v)), error);
      return Math.fround(v);
    }
  } else {
    const limit = t === 'TINYINT' ? 128 : t === 'SMALLINT' ? 32768 : 2147483648;
    check(typeof v === 'number' && Number.isInteger(v) && v >= -limit && v < limit, error);
  }
  return v;
}

export function compare(type: DataType, a: unknown, b: unknown): number {
  if (Object.is(a, b)) return 0;
  if (a === 0 && b === 0) {
    // Paimon's Float.compare and Double.compare order -0 before +0.
    const t = base(type);
    if (t !== 'FLOAT' && t !== 'DOUBLE') return 0;
    return Object.is(a, -0) ? -1 : 1;
  }
  if (a == null) return -1;
  if (b == null) return 1;
  // Java writers can store NaN. Float.compare and Double.compare put it above +Infinity.
  if (Number.isNaN(a)) return 1;
  if (Number.isNaN(b)) return -1;
  if (a instanceof Uint8Array && b instanceof Uint8Array) return Buffer.compare(a, b);
  if (typeof a === 'string' && typeof b === 'string') {
    if (!base(type).startsWith('DECIMAL')) return Buffer.compare(Buffer.from(a), Buffer.from(b));
    a = BigInt(a.replace('.', ''));
    b = BigInt(b.replace('.', ''));
  }
  return a! < b! ? -1 : a! > b! ? 1 : 0;
}

export function compareRows(fields: DataField[], a: Row, b: Row, descending = false): number {
  for (const f of fields) {
    const left = a[f.name], right = b[f.name];
    const cmp = compare(f.type, left, right);
    // Paimon ranks a null sequence below a present value in either direction.
    if (cmp) return descending && left != null && right != null ? -cmp : cmp;
  }
  return 0;
}

function hasBinary(type: DataType): boolean {
  if (typeof type === 'string') return base(type) === 'BYTES' || base(type).includes('BINARY');
  if (type.fields) return type.fields.some(field => hasBinary(field.type));
  if (type.element) return hasBinary(type.element);
  return hasBinary(type.key!) || hasBinary(type.value!);
}

// Parquet dictionaries can share one byte array across many rows. Detach
// only the projected values of winning rows that pass the final predicate.
export function rowProjector(fields: DataField[], columns?: readonly string[]) {
  const binary = fields.filter(f => hasBinary(f.type));
  return (row: Row): Row => {
    const result = columns ? Object.fromEntries(columns.map(name => [name, row[name]])) : row;
    for (const { name } of binary) result[name] = copyValue(result[name]);
    return result;
  };
}

type Converter = (value: unknown) => unknown;

// Java preserves the instant across precision changes. Our public unit
// switches from microseconds to nanoseconds between precisions 6 and 7.
function timestampConverter(from: DataType, to: DataType, name: string): Converter {
  const source = parameters(from)[0]!;
  const target = parameters(to)[0]!;
  const unit = target > 6 ? 9 : 6;
  const step = 10n ** BigInt(unit - target);
  return value => {
    if (value == null) return null;
    if (value instanceof Uint8Array) {
      // Paimon's INT96 writer uses a signed remainder for pre-epoch times.
      valid(source > 6 && value.byteLength === 12, 'Invalid INT96 timestamp for ' + name);
      const bytes = Buffer.from(value.buffer, value.byteOffset, value.byteLength);
      const days = BigInt(bytes.readInt32LE(8) - 2440588);
      const time = bytes.readBigInt64LE();
      valid(time > -86400000000000n && time < 86400000000000n, 'Invalid INT96 time for ' + name);
      value = days * 86400000000000n + time;
    }
    valid(typeof value === 'bigint', 'Invalid timestamp for ' + name);
    if (source > 6 && target <= 6) {
      supported(value % 1000n === 0n, 'Timestamp loses precision for ' + name);
      value /= 1000n;
    } else if (source <= 6 && target > 6) value *= 1000n;
    supported(BigInt.asIntN(64, value) === value, 'Timestamp outside signed 64-bit range for ' + name);
    supported(value % step === 0n, 'Timestamp loses precision for ' + name);
    return value;
  };
}

export function convertValue(from: DataType, to: DataType, v: unknown, name = 'evolved column'): unknown {
  if (v == null) return null;
  if (base(from) === base(to)) return v;
  if (base(from).startsWith('TIMESTAMP(') && base(to).startsWith('TIMESTAMP(')) {
    return timestampConverter(from, to, name)(v);
  }
  if (base(to) === 'BIGINT' && typeof v === 'number') return BigInt(v);
  if (base(to) === 'DOUBLE') return Number(v);
  if (base(to) === 'FLOAT') return Math.fround(Number(v));
  return normalize(to, v, name);
}

function converter(from: DataType, to: DataType, name: string): Converter {
  if (typeof from === 'object' && typeof to === 'object') {
    if (from.fields && to.fields) {
      const row = rowConverter(from.fields, to.fields, name + '.');
      return v => v == null ? null : row(v as Row);
    }
    if (from.element && to.element) {
      const element = converter(from.element, to.element, name + '[]');
      return v => v == null ? null : (v as unknown[]).map(element);
    }
    if (from.key && to.key) {
      const key = converter(from.key, to.key, name + '.key');
      const value = converter(from.value!, to.value!, name + '.value');
      return v => v == null ? null : uniqueMap(v as Map<unknown, unknown>,
        ([k]) => key(k), ([, val]) => value(val), name, 'CORRUPT_DATA');
    }
  }
  if (typeof from === 'string' && base(from).startsWith('TIMESTAMP(') && base(to).startsWith('TIMESTAMP(')
      && (from !== to || parameters(from)[0]! > 6)) return timestampConverter(from, to, name);
  if (from === to && hasBinary(from)) {
    // Keep the same value type for comparisons across Avro and Parquet files.
    return v => Buffer.isBuffer(v) ? new Uint8Array(v.buffer, v.byteOffset, v.byteLength) : v ?? null;
  }
  return from === to ? v => v ?? null : v => convertValue(from, to, v, name);
}

// Resolve field IDs and conversions once per file, including nested rows.
export function rowConverter(source: DataField[], target: DataField[], path = ''): (row: Row) => Row {
  const byId = new Map(source.map(f => [f.id, f]));
  const fields = target.map(field => {
    const old = byId.get(field.id);
    const convert = old && converter(old.type, field.type, path + field.name);
    return { old, field, convert, mandatory: required(field.type) };
  });
  return row => Object.fromEntries(fields.map(({ old, field, convert, mandatory }) => {
    const value = old && convert ? convert(row[old.name]) : null;
    if (mandatory && value == null) valid(false, 'Missing required column ' + path + field.name);
    return [field.name, value];
  }));
}
