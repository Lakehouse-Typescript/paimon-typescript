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
