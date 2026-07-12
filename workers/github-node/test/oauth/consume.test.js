'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const { consumeOAuthSession, deriveCandidateID } = require('../../src/oauth/consume');
const { AdapterError } = require('../../src/github/errors');
const {
  extractCallbackURL,
  sanitizeURLForTrace,
  traceRedirects,
} = require('../../src/oauth/http-client');
const {
  assertWorkerDoesNotOwnSinks,
  jobRequest,
  loadFixture,
  sessionLease,
} = require('../../test-support/helpers');

const fixture = loadFixture('oauth-consume.json');
const fixedNow = () => new Date('2026-07-11T22:30:00.000Z');

test('OAuth HTTP helpers preserve callback flow while redacting authorization codes', () => {
  const callback = extractCallbackURL(fixture.callbackHtml, fixture.site.origins.site);
  assert.equal(callback, fixture.callbackURL);
  assert.equal(sanitizeURLForTrace(callback).includes('EXAMPLE_OAUTH_CODE'), false);
  const trace = traceRedirects(fixture.redirects);
  assert.equal(trace.length, fixture.redirects.length);
  assert.equal(JSON.stringify(trace).includes('EXAMPLE_OAUTH_CODE'), false);
  assert.equal(trace.at(-1).url, `${fixture.site.origins.site}/dashboard`);
});

test('site.oauth.consume requires a matching GitHub session lease', async () => {
  const request = consumeRequest(fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-oauth-no-lease-')), []);
  const result = await consumeOAuthSession(request, { now: fixedNow });

  assert.equal(result.status, 'failed');
  assert.equal(result.error.category, 'invalid_config');
  assert.equal(result.error.details.field, 'leases');
  assert.equal(result.resourceUpdates.length, 0);
});

test('site.oauth.consume emits key candidates by secret reference and never uploads', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-oauth-consume-'));
  const request = consumeRequest(runDirectory, [sessionLease('github-session-fixture')]);
  const result = await consumeOAuthSession(request, { now: fixedNow });

  assert.equal(result.status, 'succeeded');
  assert.equal(result.outputs.length, 1);
  const candidates = result.outputs[0].candidates;
  assert.deepEqual(candidates.map((candidate) => candidate.groupId), ['group-default', 'group-team']);
  assert.equal(candidates.every((candidate) => candidate.secretRef.startsWith('file://')), true);
  assert.equal(candidates.every((candidate) => candidate.apiBaseURL === fixture.site.origins.api), true);
  for (const candidate of candidates) {
    const secretPath = candidate.secretRef.slice('file://'.length);
    assert.equal(fs.statSync(secretPath).mode & 0o777, 0o600);
    assert.equal(path.resolve(secretPath).startsWith(path.resolve(runDirectory) + path.sep), true);
  }
  assert.equal(result.resourceUpdates.length, 1);
  assert.equal(result.resourceUpdates[0].resourceId, 'github-session-fixture');
  assert.equal(result.resourceUpdates[0].state, 'active');
  assert.deepEqual(result.resourceUpdates[0].data.consumedGroups, ['group-default', 'group-team']);

  const encoded = JSON.stringify(result);
  assert.equal(encoded.includes('EXAMPLE_UPSTREAM_DEFAULT_KEY'), false);
  assert.equal(encoded.includes('EXAMPLE_UPSTREAM_TEAM_KEY'), false);
  assertWorkerDoesNotOwnSinks(result);
});

test('site.oauth.consume does not persist partial key artifacts when one group input is missing', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-oauth-incomplete-'));
  const request = consumeRequest(runDirectory, [sessionLease('github-session-fixture')]);
  delete request.transientSecrets['fixture.key.group-team'];

  const result = await consumeOAuthSession(request, { now: fixedNow });

  assert.equal(result.status, 'failed');
  assert.equal(result.error.category, 'invalid_config');
  const artifactDirectory = path.join(runDirectory, 'artifacts');
  assert.equal(fs.existsSync(artifactDirectory), false);
});

test('site.oauth.consume derives bounded stable candidate IDs from maximum-length site and group IDs', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-oauth-bounded-id-'));
  const request = consumeRequest(runDirectory, [sessionLease('github-session-fixture')]);
  const siteID = 's'.repeat(128);
  const groupID = `g:${'x'.repeat(126)}`;
  request.config.site = { ...request.config.site, siteId: siteID };
  request.config.selectedGroups = [{ id: groupID, name: 'Long group' }];
  request.config.fixture = {
    outcome: 'succeeded',
    keys: [{ groupId: groupID, groupName: 'Long group', inputName: 'fixture.key.long' }],
  };
  request.transientSecrets['fixture.key.long'] = 'EXAMPLE_LONG_GROUP_KEY';

  const first = deriveCandidateID(siteID, groupID);
  const second = deriveCandidateID(siteID, groupID);
  const result = await consumeOAuthSession(request, { now: fixedNow });

  assert.match(first, /^oauth-[a-f0-9]{64}$/);
  assert.equal(first, second);
  assert.equal(result.status, 'succeeded');
  assert.equal(result.outputs[0].candidates[0].candidateId, first);
  assert.equal(result.outputs[0].candidates[0].groupId, groupID);
});

test('site.oauth.consume removes earlier key artifacts when a later artifact write fails', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-oauth-write-failure-'));
  const request = consumeRequest(runDirectory, [sessionLease('github-session-fixture')]);
  const firstID = deriveCandidateID(fixture.site.siteId, fixture.selectedGroups[0].id);
  const secondID = deriveCandidateID(fixture.site.siteId, fixture.selectedGroups[1].id);
  const artifactDirectory = path.join(runDirectory, 'artifacts');
  fs.mkdirSync(path.join(artifactDirectory, `${secondID}.key-ref`), { recursive: true });

  const result = await consumeOAuthSession(request, { now: fixedNow });

  assert.equal(result.status, 'failed');
  assert.equal(result.error.category, 'fatal');
  assert.equal(fs.existsSync(path.join(artifactDirectory, `${firstID}.key-ref`)), false);
  assert.deepEqual(fs.readdirSync(artifactDirectory), [`${secondID}.key-ref`]);
});

test('site.oauth.consume preserves login-required and suspended session outcomes', async () => {
  for (const [name, expected] of Object.entries({
    loginRequired: { state: 'login_required', action: 'update', category: 'manual_required' },
    suspended: { state: 'suspended', action: 'quarantine', category: 'fatal' },
  })) {
    const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), `keypool-oauth-${name}-`));
    const request = consumeRequest(
      runDirectory,
      [sessionLease('github-session-fixture')],
      fixture.failures[name],
    );
    const result = await consumeOAuthSession(request, { now: fixedNow });
    assert.equal(result.status, 'failed', name);
    assert.equal(result.error.category, expected.category, name);
    assert.equal(result.resourceUpdates[0].state, expected.state, name);
    assert.equal(result.resourceUpdates[0].action, expected.action, name);
    assert.equal(result.resourceUpdates[0].resourceId, 'github-session-fixture', name);
    assert.equal(result.outputs.length, 0, name);
    assertWorkerDoesNotOwnSinks(result);
  }
});

test('live site.oauth.consume accepts adapter key material only through owner-only artifacts', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-oauth-live-'));
  const request = consumeRequest(runDirectory, [sessionLease('github-session-fixture')]);
  request.config.mode = 'live';
  delete request.config.fixture;
  delete request.transientSecrets['fixture.key.group-default'];
  delete request.transientSecrets['fixture.key.group-team'];
  const result = await consumeOAuthSession(request, {
    now: fixedNow,
    consumeOAuth: async () => ({ keys: [
      { groupId: 'group-default', groupName: 'Default', secretValue: 'EXAMPLE_LIVE_DEFAULT_KEY' },
      { groupId: 'group-team', groupName: 'Team', secretValue: 'EXAMPLE_LIVE_TEAM_KEY' },
    ] }),
  });

  assert.equal(result.status, 'succeeded');
  assert.deepEqual(
    result.outputs[0].candidates.map(({ groupId, groupName }) => ({ groupId, groupName })),
    [
      { groupId: 'group-default', groupName: 'Default' },
      { groupId: 'group-team', groupName: 'Team' },
    ],
  );
  assert.equal(JSON.stringify(result).includes('EXAMPLE_LIVE_'), false);
  for (const candidate of result.outputs[0].candidates) {
    assert.equal(fs.statSync(candidate.secretRef.slice('file://'.length)).mode & 0o777, 0o600);
  }
});

test('live site.oauth.consume preserves typed adapter failures without session damage', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-oauth-live-stale-'));
  const request = consumeRequest(runDirectory, [sessionLease('github-session-fixture')]);
  request.config.mode = 'live';
  delete request.config.fixture;
  const result = await consumeOAuthSession(request, {
    now: fixedNow,
    consumeOAuth: async () => {
      throw new AdapterError({
        code: 'site_group_stale',
        category: 'stale_remote_config',
        message: 'selected site groups are stale',
        resumeCheckpoint: 'sites.fixture-site.selected_groups',
      });
    },
  });

  assert.equal(result.status, 'failed');
  assert.equal(result.error.category, 'stale_remote_config');
  assert.equal(result.retry.resumeCheckpoint, 'sites.fixture-site.selected_groups');
  assert.deepEqual(result.resourceUpdates, []);
});

test('live site.oauth.consume never falls back to fixture behavior without a live adapter', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-oauth-live-no-adapter-'));
  const request = consumeRequest(runDirectory, [sessionLease('github-session-fixture')]);
  request.config.mode = 'live';

  const result = await consumeOAuthSession(request, { now: fixedNow });

  assert.equal(result.status, 'failed');
  assert.equal(result.error.category, 'unsupported_capability');
  assert.equal(fs.existsSync(path.join(runDirectory, 'artifacts')), false);
});

function consumeRequest(runDirectory, leases, oauthFixture = fixture.oauth) {
  return jobRequest('site.oauth.consume', runDirectory, {
    mode: 'fixture',
    sessionResourceId: 'github-session-fixture',
    sessionMaterialSecret: 'fixture.github.material',
    site: fixture.site,
    selectedGroups: fixture.selectedGroups,
    fixture: oauthFixture,
  }, {
    'fixture.github.material': 'EXAMPLE_GITHUB_SESSION_MATERIAL',
    'fixture.key.group-default': 'EXAMPLE_UPSTREAM_DEFAULT_KEY',
    'fixture.key.group-team': 'EXAMPLE_UPSTREAM_TEAM_KEY',
  }, leases);
}
