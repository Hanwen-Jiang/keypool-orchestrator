'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

function loadFixture(name) {
  const file = path.join(__dirname, '..', '..', '..', 'testdata', 'fixtures', 'github-node', name);
  return JSON.parse(fs.readFileSync(file, 'utf8'));
}

function jobRequest(taskType, runDirectory, config, transientSecrets = {}, leases = []) {
  return {
    schemaVersion: 'v1',
    protocolVersion: 'keypool.worker/v1',
    jobId: `job-${taskType.replaceAll('.', '-')}`,
    attemptId: `attempt-${taskType.replaceAll('.', '-')}`,
    taskType,
    deadline: new Date(Date.now() + 60_000).toISOString(),
    runDirectory,
    config: { mode: 'fixture', ...config },
    transientSecrets,
    leases,
  };
}

function sessionLease(resourceId) {
  return {
    leaseId: `lease-${resourceId}`,
    resourceType: 'github-session',
    resourceId,
    expiresAt: new Date(Date.now() + 60_000).toISOString(),
  };
}

function assertWorkerDoesNotOwnSinks(result) {
  const forbidden = new Set(['delivery', 'deliveries', 'sink', 'sinks', 'upload', 'uploads']);
  visit(result, (key) => assert.equal(forbidden.has(key.toLowerCase()), false, `worker emitted ${key}`));
}

function visit(value, inspectKey) {
  if (Array.isArray(value)) {
    value.forEach((item) => visit(item, inspectKey));
    return;
  }
  if (!value || typeof value !== 'object') return;
  for (const [key, child] of Object.entries(value)) {
    inspectKey(key);
    visit(child, inspectKey);
  }
}

module.exports = { assertWorkerDoesNotOwnSinks, jobRequest, loadFixture, sessionLease };
