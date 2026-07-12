'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');

const {
  AdapterError,
  adapterFailure,
  isAdapterError,
} = require('../../src/github/errors');

const CATEGORIES = [
  'transient_network',
  'stale_remote_config',
  'invalid_config',
  'unsupported_capability',
  'manual_required',
  'fatal',
];

test('adapter errors map only stable protocol categories and fields', () => {
  for (const category of CATEGORIES) {
    const error = new AdapterError({
      code: `fixture_${category}`,
      category,
      message: `fixed ${category} failure`,
      retryable: category === 'transient_network',
      details: { stage: 'github.fixture' },
    });
    assert.equal(isAdapterError(error), true);
    const result = adapterFailure(request(), error);
    assert.equal(result.status, 'failed');
    assert.equal(result.error.category, category);
    assert.equal(result.error.message, `fixed ${category} failure`);
    assert.equal(result.error.retryable, category === 'transient_network');
    assert.deepEqual(result.error.details, {
      code: `fixture_${category}`,
      stage: 'github.fixture',
    });
    assert.equal(result.retry.category, category);
  }

  assert.throws(() => new AdapterError({
    code: 'fixture_unknown',
    category: 'unknown',
    message: 'invalid category',
  }), /category/);
  assert.throws(() => new AdapterError({
    code: 'fixture_fatal_retry',
    category: 'fatal',
    message: 'fatal retry is invalid',
    retryable: true,
  }), /retryable/);
  assert.throws(() => new AdapterError({
    code: 'fixture_bad_checkpoint',
    category: 'invalid_config',
    message: 'checkpoint category is invalid',
    resumeCheckpoint: 'github.challenge',
  }), /checkpoint/);
});

test('adapter failure preserves controlled resource updates and manual checkpoint', () => {
  const update = {
    resourceType: 'github-session',
    resourceId: 'github-session-fixture',
    action: 'quarantine',
    state: 'suspended',
    data: { reasonCode: 'github_suspended' },
  };
  const error = new AdapterError({
    code: 'github_challenge',
    category: 'manual_required',
    message: 'GitHub challenge requires a configured handler',
    details: { stage: 'github.challenge' },
    resumeCheckpoint: 'github.challenge',
    resourceUpdates: [update],
  });

  const result = adapterFailure(request(), error);

  assert.deepEqual(result.resourceUpdates, [update]);
  assert.equal(result.retry.resumeCheckpoint, 'github.challenge');
  assert.equal(result.error.details.code, 'github_challenge');
});

test('unexpected errors produce one fixed fatal projection without underlying text', () => {
  const marker = 'SENSITIVE_UNEXPECTED_/private/path';
  const result = adapterFailure(request(), new Error(marker));
  const serialized = JSON.stringify(result);

  assert.equal(result.error.category, 'fatal');
  assert.equal(result.error.message, 'worker task failed unexpectedly');
  assert.equal(serialized.includes(marker), false);
  assert.equal(serialized.includes('/private/path'), false);
});

test('adapter detail cannot replace the stable error code', () => {
  const result = adapterFailure(request(), new AdapterError({
    code: 'stable_error_code',
    category: 'fatal',
    message: 'fixed failure',
    details: { code: 'caller_override' },
  }));
  assert.equal(result.error.details.code, 'stable_error_code');
});

function request() {
  return {
    jobId: 'job-adapter-error',
    attemptId: 'attempt-adapter-error',
  };
}
