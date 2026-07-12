'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const { produceSession } = require('../../src/github/register');
const { verifySession } = require('../../src/github/verify');
const { refreshSession } = require('../../src/github/refresh');
const {
  assertWorkerDoesNotOwnSinks,
  jobRequest,
  loadFixture,
  sessionLease,
} = require('../../test-support/helpers');

const fixtures = loadFixture('github-lifecycle.json');
const fixedNow = () => new Date('2026-07-11T22:00:00.000Z');

test('github.session.produce returns an active resource with an owner-only artifact reference', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-github-produce-'));
  const request = jobRequest('github.session.produce', runDirectory, {
    sessionId: 'github-session-fixture',
    identity: {
      identityRef: 'identity-fixture',
      emailSecret: 'fixture.identity.email',
      passwordSecret: 'fixture.identity.password',
    },
    otp: { providerTask: 'mail.otp.poll', codeSecret: 'fixture.otp.code' },
    fixture: fixtures.registration.active,
  }, {
    'fixture.identity.email': 'fixture.identity@example.invalid',
    'fixture.identity.password': 'EXAMPLE_IDENTITY_PASSWORD',
    'fixture.otp.code': 'EXAMPLE_OTP_CODE',
  });

  const result = await produceSession(request, { now: fixedNow });

  assert.equal(result.status, 'succeeded');
  assert.equal(result.resourceUpdates.length, 1);
  const resource = result.resourceUpdates[0];
  assert.equal(resource.resourceType, 'github-session');
  assert.equal(resource.resourceId, 'github-session-fixture');
  assert.equal(resource.action, 'create');
  assert.equal(resource.state, 'active');
  assert.equal(resource.data.identityRef, 'identity-fixture');
  assert.match(resource.data.storageStateArtifactRef, /^artifacts\//);
  const artifactPath = path.join(runDirectory, resource.data.storageStateArtifactRef);
  assert.equal(fs.statSync(artifactPath).mode & 0o777, 0o600);
  const artifact = JSON.parse(fs.readFileSync(artifactPath, 'utf8'));
  assert.equal(artifact.cookies[0].name, 'user_session');
  assert.equal(result.diagnostics.artifactRefs.includes(resource.data.storageStateArtifactRef), true);

  const output = JSON.stringify(result);
  for (const forbidden of [
    'fixture.identity@example.invalid',
    'EXAMPLE_IDENTITY_PASSWORD',
    'EXAMPLE_OTP_CODE',
    'EXAMPLE_GITHUB_COOKIE',
  ]) {
    assert.equal(output.includes(forbidden), false, `result leaked ${forbidden}`);
  }
  assertWorkerDoesNotOwnSinks(result);
});

test('github.session.produce reports duplicate email without persisting identity material', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-github-duplicate-'));
  const request = jobRequest('github.session.produce', runDirectory, {
    sessionId: 'github-session-duplicate',
    identity: {
      identityRef: 'identity-duplicate',
      emailSecret: 'fixture.identity.email',
      passwordSecret: 'fixture.identity.password',
    },
    fixture: fixtures.registration.duplicateEmail,
  }, {
    'fixture.identity.email': 'fixture.duplicate@example.invalid',
    'fixture.identity.password': 'EXAMPLE_IDENTITY_PASSWORD',
  });

  const result = await produceSession(request, { now: fixedNow });

  assert.equal(result.status, 'failed');
  assert.equal(result.error.category, 'invalid_config');
  assert.equal(result.error.details.field, 'identityRef');
  assert.equal(result.error.details.reasonCode, 'duplicate_email');
  assert.equal(result.resourceUpdates.length, 0);
  assert.equal(JSON.stringify(result).includes('fixture.duplicate@example.invalid'), false);
  assert.equal(fs.existsSync(path.join(runDirectory, 'artifacts')), false);
});

test('github.session.produce passes OTP, proxy, browser, deadline, and run directory only through adapters', async () => {
  const otpFixture = loadFixture('otp-flow.json');
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-github-boundary-'));
  const proxy = {
    leaseId: 'lease-proxy-fixture',
    resourceType: 'proxy',
    resourceId: 'proxy-fixture',
    expiresAt: new Date(Date.now() + 60_000).toISOString(),
  };
  const request = jobRequest('github.session.produce', runDirectory, {
    sessionId: 'github-session-boundary',
    identity: {
      identityRef: 'identity-boundary',
      emailSecret: 'fixture.identity.email',
      passwordSecret: 'fixture.identity.password',
    },
    otp: { providerTask: 'mail.otp.poll', codeSecret: otpFixture.received.codeInputName },
    browser: { headless: true, locale: 'en-US' },
    fixture: fixtures.registration.active,
  }, {
    'fixture.identity.email': 'fixture.boundary@example.invalid',
    'fixture.identity.password': 'EXAMPLE_BOUNDARY_PASSWORD',
    [otpFixture.received.codeInputName]: 'EXAMPLE_BOUNDARY_OTP',
  }, [proxy]);
  let browserInput;
  let challengeInput;

  const result = await produceSession(request, {
    now: fixedNow,
    retrieveOTP: async (input) => {
      assert.equal(input.providerTask, 'mail.otp.poll');
      assert.equal(input.identityRef, 'identity-boundary');
      return 'EXAMPLE_BOUNDARY_OTP';
    },
    solveChallenge: async (input) => {
      challengeInput = input;
      return { kind: 'token', token: 'EXAMPLE_BOUNDARY_CHALLENGE' };
    },
    registerBrowser: async (input) => {
      browserInput = input;
      const otp = await input.requestOTP('github-signup');
      assert.equal(otp, 'EXAMPLE_BOUNDARY_OTP');
      const solution = await input.solveChallenge({
        schemaVersion: 'v1', type: 'turnstile',
        websiteURL: 'https://github.com/signup', siteKey: 'fixture-site-key',
      }, 'github-signup');
      assert.equal(solution.token, 'EXAMPLE_BOUNDARY_CHALLENGE');
      return {
        browserState: fixtures.registration.active.browserState,
        proxyAffinityRef: 'proxy-fixture',
      };
    },
  });

  assert.equal(result.status, 'succeeded');
  assert.equal(browserInput.identity.email, 'fixture.boundary@example.invalid');
  assert.equal(typeof browserInput.requestOTP, 'function');
  assert.equal(typeof browserInput.solveChallenge, 'function');
  assert.equal(challengeInput.providerTask, 'challenge.solve');
  assert.equal(challengeInput.identityRef, 'identity-boundary');
  assert.equal(challengeInput.purpose, 'github-signup');
  assert.equal(challengeInput.deadline, request.deadline);
  assert.equal(browserInput.proxyLease.leaseId, proxy.leaseId);
  assert.deepEqual(browserInput.browser, { headless: true, locale: 'en-US' });
  assert.equal(browserInput.deadline, request.deadline);
  assert.equal(browserInput.runDirectory, runDirectory);
  assert.equal(JSON.stringify(result).includes('EXAMPLE_BOUNDARY_OTP'), false);
});

test('github.session.verify preserves active, login-required, and suspended lifecycle states', async () => {
  for (const [name, expected] of Object.entries({
    active: { action: 'update', state: 'active' },
    loginRequired: { action: 'update', state: 'login_required' },
    suspended: { action: 'quarantine', state: 'suspended' },
  })) {
    const request = jobRequest('github.session.verify', os.tmpdir(), {
      sessionResourceId: `github-session-${name}`,
      fixture: fixtures.verification[name],
    }, {}, [sessionLease(`github-session-${name}`)]);
    const result = await verifySession(request, { now: fixedNow });
    assert.equal(result.status, 'succeeded', name);
    assert.equal(result.resourceUpdates[0].action, expected.action, name);
    assert.equal(result.resourceUpdates[0].state, expected.state, name);
    assertWorkerDoesNotOwnSinks(result);
  }
});

test('github.session.refresh updates an artifact or quarantines a suspended account', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-github-refresh-'));
  const activeRequest = jobRequest('github.session.refresh', runDirectory, {
    sessionResourceId: 'github-session-refresh',
    fixture: fixtures.refresh.active,
  }, {}, [sessionLease('github-session-refresh')]);
  const active = await refreshSession(activeRequest, { now: fixedNow });
  assert.equal(active.status, 'succeeded');
  assert.equal(active.resourceUpdates[0].state, 'active');
  assert.match(active.resourceUpdates[0].data.storageStateArtifactRef, /^artifacts\//);

  const suspendedRequest = jobRequest('github.session.refresh', runDirectory, {
    sessionResourceId: 'github-session-suspended',
    fixture: fixtures.refresh.suspended,
  }, {}, [sessionLease('github-session-suspended')]);
  const suspended = await refreshSession(suspendedRequest, { now: fixedNow });
  assert.equal(suspended.status, 'succeeded');
  assert.equal(suspended.resourceUpdates[0].action, 'quarantine');
  assert.equal(suspended.resourceUpdates[0].state, 'quarantined');
  assert.equal(JSON.stringify(suspended).includes('EXAMPLE_GITHUB_COOKIE'), false);
});
