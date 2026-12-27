import assert from 'node:assert/strict';
import { test } from 'node:test';
import { PaimonError, isPaimonError } from 'paimon-typescript/errors';
import { isPaimonError as fromRoot } from 'paimon-typescript';

test('PaimonError matches by class and code', () => {
  assert.equal(fromRoot, isPaimonError);
  const error = new PaimonError('CONFLICT', 'Concurrent write');
  assert.equal(isPaimonError(error, 'other'), false);
  assert.equal(isPaimonError(error, 'other', 'CONFLICT'), true);
  assert.ok(isPaimonError(error, 'CONFLICT'));
  assert.ok(isPaimonError(error));
  assert.equal(isPaimonError({ code: 'CONFLICT' }), false);
  assert.equal(isPaimonError(null), false);
});
