import { PaimonError } from './errors.js';

export { PaimonError, type ErrorCode } from './errors.js';

/** Match PaimonError and optionally narrow its code. */
export function isPaimonError<Code extends PaimonError['code']>(
  error: unknown, code: Code, ...others: Code[]
): error is PaimonError & { readonly code: Code };
export function isPaimonError(
  error: unknown, ...codes: PaimonError['code'][]
): error is PaimonError;
export function isPaimonError(
  error: unknown, ...codes: PaimonError['code'][]
): error is PaimonError {
  return error instanceof PaimonError &&
    (codes.length === 0 || codes.includes(error.code));
}
