import { isMap, isPromise, isSet } from 'node:util/types';

export type ErrorCode = 'INVALID_ARGUMENT' | 'NOT_FOUND' | 'ALREADY_EXISTS' | 'CONFLICT'
  | 'CORRUPT_DATA' | 'UNSUPPORTED';

export class PaimonError extends Error {
  override readonly name = 'PaimonError';
  constructor(readonly code: ErrorCode, message: string, options?: ErrorOptions) {
    super(message, options);
  }
}

export function check(value: unknown, message: string, code: ErrorCode = 'INVALID_ARGUMENT'): asserts value {
  if (!value) throw new PaimonError(code, message);
}

export function requireSynchronous(value: unknown, name: string) {
  if (value !== null && (typeof value === 'object' || typeof value === 'function') && 'then' in value && typeof value.then === 'function') {
    // A rejected callback promise must not escape after the operation has already failed.
    void Promise.resolve(value).catch(() => {});
    throw new PaimonError('INVALID_ARGUMENT', name + ' must be synchronous');
  }
}

// Validation stops at the first bad field. Observe any other promises in the
// rejected batch without invoking getters or walking valid batches twice.
export function observeRejectedInputs(input: unknown) {
  const pending = [input];
  const seen = new WeakSet<object>();
  while (pending.length) {
    const value = pending.pop();
    if (!value || typeof value !== 'object' || ArrayBuffer.isView(value) || seen.has(value)) continue;
    seen.add(value);
    try {
      if (isPromise(value)) void Promise.prototype.then.call(value, undefined, () => {});
      else if (isMap(value)) Map.prototype.forEach.call(value, (v, k) => pending.push(k, v));
      else if (isSet(value)) Set.prototype.forEach.call(value, v => pending.push(v));
      else for (const key of Reflect.ownKeys(value)) {
        const field = Object.getOwnPropertyDescriptor(value, key);
        if (field && 'value' in field) pending.push(field.value);
      }
    } catch {
      // A proxy can reject inspection. Preserve the original validation error.
    }
  }
}

export function supported(value: unknown, message: string): asserts value {
  check(value, message, 'UNSUPPORTED');
}

export function valid(value: unknown, message: string): asserts value {
  check(value, message, 'CORRUPT_DATA');
}

export function integer(value: unknown, label: string): number {
  valid(typeof value === 'number' && Number.isSafeInteger(value) && value >= 0, 'Invalid ' + label);
  return value;
}
