import { decodeAvroDecimal, encodeAvroDecimal } from 'avro-type';
import { valid } from './errors.js';
import { base, parameters, type DataField, type Row } from './schema.js';
import { compare, decimalOptions } from './values.js';

const headerSize = (count: number) => Math.ceil((count + 8) / 64) * 8;

export type KeyId = string | number | bigint | boolean;

// A single integer or text value already has the same identity in a Map.
// Keep BinaryRow for composite keys, binary values and signed floating zeros.
export function keyReader(fields: DataField[]): (row: Row) => KeyId {
  const [field] = fields;
  if (fields.length === 1 && field && /^(BOOLEAN|TINYINT|SMALLINT|INT|BIGINT|DATE|STRING)$/.test(base(field.type))) {
    return row => row[field.name] as KeyId;
  }
  return row => encodeRow(fields, row).toString('base64');
}

// Paimon prefixes the little-endian BinaryRow with a big-endian field count.
export function encodeRow(fields: DataField[], row: Row): Buffer {
  const header = headerSize(fields.length);
  const fixed = Buffer.alloc(4 + header + 8 * fields.length);
  fixed.writeInt32BE(fields.length);
  const blocks = [fixed];
  let cursor = fixed.length - 4;

  fields.forEach(({ name, type }, i) => {
    const pos = 4 + header + i * 8;
    const v = row[name];
    const t = base(type);
    function append(bytes: Uint8Array, size = bytes.length, width = Math.ceil(bytes.length / 8) * 8) {
      fixed.writeUInt32LE(size, pos);
      fixed.writeUInt32LE(cursor, pos + 4);
      const block = Buffer.alloc(width);
      block.set(bytes);
      blocks.push(block);
      cursor += width;
    }
    if (v == null) {
      fixed[5 + (i >> 3)]! |= 1 << (i & 7);
      if (t.startsWith('TIMESTAMP') && parameters(type)[0]! > 3) append(Buffer.alloc(8), 0);
      if (t.startsWith('DECIMAL') && parameters(type)[0]! > 18) append(Buffer.alloc(16), 0);
    } else if (t === 'BOOLEAN') fixed[pos] = v ? 1 : 0;
    else if (t === 'TINYINT') fixed.writeInt8(v as number, pos);
    else if (t === 'SMALLINT') fixed.writeInt16LE(v as number, pos);
    else if (t === 'INT' || t === 'DATE') fixed.writeInt32LE(v as number, pos);
    else if (t === 'BIGINT') fixed.writeBigInt64LE(v as bigint, pos);
    else if (t === 'FLOAT') fixed.writeFloatLE(v as number, pos);
    else if (t === 'DOUBLE') fixed.writeDoubleLE(v as number, pos);
    else if (t.startsWith('DECIMAL')) {
      const options = decimalOptions(type);
      if (options.precision <= 18) fixed.writeBigInt64LE(BigInt((v as string).replace('.', '')), pos);
      else append(encodeAvroDecimal(v as string, options), undefined, 16);
    } else if (t.startsWith('TIMESTAMP')) {
      const precision = parameters(type)[0]!;
      const nanos = (v as bigint) * (precision > 6 ? 1n : 1000n);
      const fraction = ((nanos % 1000000n) + 1000000n) % 1000000n;
      const millis = (nanos - fraction) / 1000000n;
      if (precision <= 3) fixed.writeBigInt64LE(millis, pos);
      else {
        const bytes = Buffer.alloc(8);
        bytes.writeBigInt64LE(millis);
        append(bytes, Number(fraction));
      }
    } else {
      const bytes = typeof v === 'string' ? Buffer.from(v) : v as Uint8Array;
      if (bytes.length <= 7) {
        fixed.set(bytes, pos);
        fixed[pos + 7] = 128 | bytes.length;
      } else append(bytes);
    }
  });
  return Buffer.concat(blocks);
}

export function decodeRow(fields: DataField[], bytes: Uint8Array): Row {
  const read = binaryFieldReader(fields, bytes);
  return Object.fromEntries(fields.map(({ name }, i) => [name, read(i)]));
}

// Statistics use the full source schema even for one projected column.
export function binaryFieldReader(fields: DataField[], bytes: Uint8Array) {
  const b = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const header = headerSize(fields.length);
  const end = 4 + header + fields.length * 8;
  valid(b.length >= end && b.readInt32BE(0) === fields.length, 'Invalid BinaryRow arity or length');
  return (i: number) => {
    if (b[5 + (i >> 3)]! & (1 << (i & 7))) return null;
    const { type } = fields[i]!;
    const pos = 4 + header + i * 8;
    const t = base(type);
    const size = b.readUInt32LE(pos);
    const offset = 4 + b.readUInt32LE(pos + 4);
    function block(length: number) {
      valid(offset >= end && offset + length <= b.length, 'Invalid BinaryRow offset');
      return b.subarray(offset, offset + length);
    }
    let value: unknown;
    switch (t) {
      case 'BOOLEAN': value = !!b[pos]; break;
      case 'TINYINT': value = b.readInt8(pos); break;
      case 'SMALLINT': value = b.readInt16LE(pos); break;
      case 'DATE': case 'INT': value = b.readInt32LE(pos); break;
      case 'BIGINT': value = b.readBigInt64LE(pos); break;
      case 'FLOAT': value = b.readFloatLE(pos); break;
      case 'DOUBLE': value = b.readDoubleLE(pos); break;
      default:
        if (t.startsWith('DECIMAL')) {
          const opts = decimalOptions(type);
          value = decodeAvroDecimal(opts.precision <= 18 ? Buffer.from(b.subarray(pos, pos + 8)).reverse() : block(size), opts);
        } else if (t.startsWith('TIMESTAMP')) {
          const p = parameters(type)[0]!;
          value = p <= 3 ? b.readBigInt64LE(pos) * 1000n :
            (block(8).readBigInt64LE() * 1000000n + BigInt(size)) / (p > 6 ? 1n : 1000n);
        } else {
          const flag = b[pos + 7]!;
          valid(flag < 128 || flag <= 135, 'Invalid inline field length');
          const data = flag < 128 ? block(size) : b.subarray(pos, pos + flag - 128);
          value = t === 'STRING' || t.includes('CHAR') ? data.toString() : Uint8Array.from(data);
        }
    }
    return value;
  };
}

// The default bucket function hashes the row body as aligned 32-bit words.
export function bucketFor(fields: DataField[], row: Row, count: number): number {
  if (count <= 1) return 0;
  const b = encodeRow(fields, row).subarray(4);
  let h = 42;
  for (let i = 0; i < b.length; i += 4) {
    const k = Math.imul(b.readInt32LE(i), 0xcc9e2d51);
    h ^= Math.imul((k << 15) | (k >>> 17), 0x1b873593);
    h = Math.imul((h << 13) | (h >>> 19), 5) + 0xe6546b64;
  }
  h ^= b.length;
  h = Math.imul(h ^ (h >>> 16), 0x85ebca6b);
  h = Math.imul(h ^ (h >>> 13), 0xc2b2ae35);
  return Math.abs((h ^ (h >>> 16)) % count);
}

export interface Stats {
  _MIN_VALUES: Uint8Array;
  _MAX_VALUES: Uint8Array;
  _NULL_COUNTS: (bigint | null)[] | null;
}
export function stats(fields: DataField[], rows: Row[]): Stats {
  const min: Row = Object.create(null);
  const max: Row = Object.create(null);
  const counts = fields.map(({ name, type }) => {
    let nulls = 0;
    for (const row of rows) {
      const v = row[name];
      if (v == null) nulls++;
      else if (typeof type === 'string') {
        if (min[name] == null || compare(type, v, min[name]) < 0) min[name] = v;
        if (max[name] == null || compare(type, v, max[name]) > 0) max[name] = v;
      }
    }
    return BigInt(nulls);
  });
  return { _MIN_VALUES: encodeRow(fields, min), _MAX_VALUES: encodeRow(fields, max), _NULL_COUNTS: counts };
}
