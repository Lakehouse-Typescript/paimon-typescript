import { decodeAvroDecimal, encodeAvroDecimal } from 'avro-type';
import { check, valid } from './errors.js';
import { base, parameters, required, type DataField, type DataType, type Row } from './schema.js';

export function decimalOptions(type: DataType) {
  const [precision, scale] = parameters(type);
  return { precision: precision!, scale: scale! };
}

export function normalizeRow(fields: DataField[], row: Row, path = ''): Row {
  check(row && typeof row === 'object' && !Array.isArray(row), 'Expected a row at ' + (path || 'root'));
  for (const name of Object.keys(row)) {
    check(fields.some(f => f.name === name), 'Unknown column ' + path + name);
  }
  return Object.fromEntries(fields.map(f =>
    [f.name, normalize(f.type, Object.hasOwn(row, f.name) ? row[f.name] : null, path + f.name)]));
}

export function normalize(type: DataType, v: unknown, name: string): unknown {
  if (v == null) {
    check(!required(type), 'Missing required value for ' + name);
    return null;
  }
  const t = base(type);
  const error = 'Expected ' + t + ' for ' + name;
  if (typeof type !== 'string') {
    if (type.fields) return normalizeRow(type.fields, v as Row, name + '.');
    if (type.element) {
      check(Array.isArray(v), error);
      return Array.from(v, x => normalize(type.element!, x, name + '[]'));
    }
    check(v instanceof Map, error);
    const result = new Map();
    for (const [k, val] of v) {
      check(k != null, 'Map keys must have a value');
      result.set(normalize(type.key!, k, name + '.key'), normalize(type.value!, val, name + '.value'));
    }
    return result;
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

export function compareRows(fields: DataField[], a: Row, b: Row): number {
  for (const f of fields) {
    const cmp = compare(f.type, a[f.name], b[f.name]);
    if (cmp) return cmp;
  }
  return 0;
}

export function project(row: Row, names: readonly string[]): Row {
  return Object.fromEntries(names.map(name => [name, row[name]]));
}

export function convertValue(from: DataType, to: DataType, v: unknown): unknown {
  if (v == null) return null;
  if (typeof from === 'object' && typeof to === 'object') {
    if (from.fields && to.fields) return evolve(from.fields, to.fields, v as Row);
    if (from.element && to.element) return (v as unknown[]).map(x => convertValue(from.element!, to.element!, x));
    if (from.key && to.key) return new Map(Array.from(v as Map<unknown, unknown>, ([k, val]) =>
      [convertValue(from.key!, to.key!, k), convertValue(from.value!, to.value!, val)]));
  }
  if (base(from) === base(to)) return v;
  if (base(to) === 'BIGINT' && typeof v === 'number') return BigInt(v);
  if (base(to) === 'DOUBLE' || base(to) === 'FLOAT') return Number(v);
  return normalize(to, v, 'evolved column');
}

export function evolve(source: DataField[], target: DataField[], row: Row): Row {
  return Object.fromEntries(target.map(f => {
    const old = source.find(o => o.id === f.id);
    const value = old ? convertValue(old.type, f.type, row[old.name]) : null;
    valid(value != null || !required(f.type), 'Missing required column ' + f.name);
    return [f.name, value];
  }));
}
