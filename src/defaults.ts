import { supported } from './errors.js';
import { base, parameters, type DataField } from './schema.js';

// Java stores the literal as text in DataField.defaultValue. Only a newly
// submitted value goes through this conversion, never a historical file.
export function defaultInput(field: DataField): unknown {
  const type = base(field.type);
  const literal = field.defaultValue!;
  const text = literal.startsWith("'") && literal.endsWith("'") && literal.length >= 2
    ? literal.slice(1, -1) : literal;
  const message = 'Unsupported default for ' + field.name + '. Supply an explicit ' + type + ' value.';
  if (type === 'STRING') return text;
  if (type === 'BOOLEAN') {
    supported(/^(true|false|t|f|yes|no|y|n|1|0)$/i.test(text), message);
    return /^(true|t|yes|y|1)$/i.test(text);
  }
  if (type === 'FLOAT' || type === 'DOUBLE') {
    supported(text.trim() && Number.isFinite(Number(text)), message);
    return Number(text);
  }
  if (type.endsWith('INT')) {
    supported(/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$/.test(text), message);
    const whole = text.split('.')[0]!;
    const value = /^[+-]?$/.test(whole) ? 0n : BigInt(whole);
    return type === 'BIGINT' ? value : Number(value);
  }
  const [width = 0, scale = 0] = parameters(type);
  if (type.includes('CHAR')) {
    const chars = Array.from(text).slice(0, width);
    return chars.join('') + (type.startsWith('CHAR') ? ' '.repeat(width - chars.length) : '');
  }
  if (type.includes('BINARY') || type === 'BYTES') {
    const bytes = Buffer.from(text);
    if (type === 'BYTES') return bytes;
    if (type.startsWith('VAR')) return bytes.subarray(0, width);
    const fixed = new Uint8Array(width);
    fixed.set(bytes.subarray(0, width));
    return fixed;
  }
  if (type.startsWith('DECIMAL')) {
    // Apply HALF_UP to the magnitude, including values beyond Number precision.
    const parts = /^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(text);
    supported(parts && (parts[2] || parts[3]), message);
    const digits = parts[2]! + (parts[3] ?? '');
    const end = parts[2]!.length + Number(parts[4] ?? 0) + scale;
    // Java's Decimal.fromBigDecimal returns null on precision overflow.
    // Limit the allocation even for a literal with a large positive exponent.
    const first = digits.search(/[1-9]/);
    if (first >= 0 && end - first > width) return null;
    const kept = first >= 0 && end > first ? digits.slice(first, end).padEnd(end - first, '0') : '0';
    const rounded = BigInt(kept) + (end >= 0 && (digits[end] ?? '0') >= '5' ? 1n : 0n);
    const magnitude = String(rounded);
    if (magnitude.length > width) return null;
    const value = magnitude.padStart(scale + 1, '0');
    return parts[1]! + (scale ? value.slice(0, -scale) + '.' + value.slice(-scale) : value);
  }
  if (type === 'DATE' || /^TIMESTAMP\(\d\)$/.test(type)) {
    const unit = width > 6 ? 9 : 6;
    if (/^[+-]?\d+$/.test(text)) {
      if (type === 'DATE') return Number(text);
      supported(width % 3 === 0, message);
      return BigInt(text) * 10n ** BigInt(unit - width);
    }
    const iso = /^(\d{4}-\d\d-\d\d)(?:[ T](\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?)?$/.exec(text);
    supported(iso, message);
    const stamp = iso[1] + 'T' + (iso[2] ?? '00:00:00');
    const millis = Date.parse(stamp + 'Z');
    supported(Number.isFinite(millis) && new Date(millis).toISOString().startsWith(stamp), message);
    if (type === 'DATE') return Math.floor(millis / 86400000);
    const fraction = (iso[3] ?? '').slice(0, width).padEnd(unit, '0');
    return BigInt(millis / 1000) * 10n ** BigInt(unit) + BigInt(fraction);
  }
  supported(false, message);
}
