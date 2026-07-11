'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');

const {
  EXPECTED_HASHES,
  resolveSourceRoot,
  verifySourceSnapshot,
} = require('./source-path');

test('source snapshot matches the audited narrow hashes before characterization', () => {
  const root = resolveSourceRoot();
  const verified = verifySourceSnapshot(root);
  assert.deepEqual(Object.keys(verified).sort(), Object.keys(EXPECTED_HASHES).sort());
  for (const [file, digest] of Object.entries(verified)) {
    assert.equal(digest, EXPECTED_HASHES[file]);
  }
});
