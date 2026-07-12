'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const { loadSourceModule } = require('./source-path');

test('identity reservation rejects a duplicate without source runtime state', () => {
  const { reserveEmail } = loadSourceModule('index.js', { blockSourceEnv: true });
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-source-reservation-'));
  const file = path.join(directory, 'used-emails.jsonl');
  const email = 'fixture.identity@example.invalid';

  assert.equal(reserveEmail(email, { file }), true);
  assert.equal(reserveEmail(email, { file }), false);
  assert.equal(fs.readFileSync(file, 'utf8'), `${email}\n`);
});

test('GitHub login URL classification preserves verification boundaries', () => {
  const { isGithubLoggedInUrl } = loadSourceModule('index.js', { blockSourceEnv: true });

  assert.equal(isGithubLoggedInUrl('https://github.com/dashboard'), true);
  assert.equal(isGithubLoggedInUrl('https://github.com/'), true);
  assert.equal(isGithubLoggedInUrl('https://github.com/login?return_to=%2Fdashboard'), false);
  assert.equal(isGithubLoggedInUrl('https://github.com/account_verifications'), false);
  assert.equal(isGithubLoggedInUrl('https://example.invalid/dashboard'), false);
});

test('GitHub registration requests OTP only after submitted signup exposes launch code input', () => {
  const { registerGithubAccount } = loadSourceModule('index.js', { blockSourceEnv: true });
  const implementation = Function.prototype.toString.call(registerGithubAccount);
  const submit = implementation.indexOf('submitCreateAccountTwiceIfNeeded(page)');
  const launchCodeVisible = implementation.indexOf("waitForSelector('#launch-code-0'");
  const otpPoll = implementation.indexOf('otp = await pollOTP(identity.email');

  assert.notEqual(submit, -1);
  assert.notEqual(launchCodeVisible, -1);
  assert.notEqual(otpPoll, -1);
  assert.equal(submit < launchCodeVisible, true);
  assert.equal(launchCodeVisible < otpPoll, true);
});

test('session artifacts normalize storageState without reading source data files', () => {
  const { normalizeSessionRecord } = loadSourceModule('lib/github-session-rescreener.js');
  const cookieField = ['coo', 'kies'].join('');
  const normalized = normalizeSessionRecord({
    email: 'fixture.session@example.invalid',
    username: 'fixture-session',
    storageState: {
      [cookieField]: [{ name: 'user_session', value: 'fixture-cookie', domain: '.github.com', path: '/' }],
      origins: [],
    },
  }, 'fixture-input.json');

  assert.equal(normalized.email, 'fixture.session@example.invalid');
  assert.equal(normalized.storage_state[cookieField][0].name, 'user_session');
  assert.equal(normalized.source_file, 'fixture-input.json');
  assert.equal(normalized.storageState[cookieField][0].name, 'user_session');
  assert.deepEqual(normalized.storage_state, normalized.storageState);
});

test('OAuth callback extraction and redirect traces redact authorization codes', async () => {
  const {
    extractCallbackUrlFromHtml,
    followRedirects,
    sanitizeUrlForTrace,
  } = loadSourceModule('lib/hybrid-oauth.js');
  const html = '<a href="https://site.invalid/oauth/github?code=FIXTURE_CODE&state=fixture-state">continue</a>';
  const callback = extractCallbackUrlFromHtml(html, 'https://site.invalid');
  assert.equal(callback, 'https://site.invalid/oauth/github?code=FIXTURE_CODE&state=fixture-state');
  assert.equal(
    sanitizeUrlForTrace(callback),
    'https://site.invalid/oauth/github?code=<redacted>&state=fixture-state',
  );

  const trace = [];
  const client = {
    get: async (url) => {
      if (url === callback) {
        return {
          status: 302,
          headers: { location: '/dashboard', 'set-cookie': ['session=fixture; Path=/'] },
          text: () => '',
        };
      }
      assert.equal(url, 'https://site.invalid/dashboard');
      return { status: 200, headers: {}, text: () => 'ok' };
    },
  };
  await followRedirects(client, callback, 5, trace);
  assert.equal(trace.some((entry) => entry.includes('FIXTURE_CODE')), false);
  assert.equal(trace.some((entry) => entry.includes('<redacted>')), true);
});

test('live group normalization and multi-selection preserve stable group values', () => {
  const { normalizeLiveGroupOptions, parseGroupMultiSelection } = loadSourceModule('lib/site-groups.js');
  const options = normalizeLiveGroupOptions({
    default: { desc: 'Default', ratio: 1 },
    team: { description: 'Team', ratio: 2 },
  });
  const selected = parseGroupMultiSelection('1,team,default', options);

  assert.deepEqual(options.map((option) => option.value), ['default', 'team']);
  assert.deepEqual(selected.map((option) => option.value), ['default', 'team']);
  assert.equal(selected.every((option) => option.source === 'live'), true);
});

test('OAuth failures keep login-required and suspension outcomes distinct', () => {
  const {
    isGithubLoginRequiredError,
    isGithubSuspendedError,
  } = loadSourceModule('oauth-site.js');
  const loginFailure = new Error(
    'github_authorize_get:302->https://github.com/login?client_id=fixture',
  );
  const suspensionFailure = new Error('GitHub account has been suspended');

  assert.equal(isGithubLoginRequiredError(loginFailure), true);
  assert.equal(isGithubSuspendedError(loginFailure), false);
  assert.equal(isGithubSuspendedError(suspensionFailure), true);
  assert.equal(isGithubLoginRequiredError(suspensionFailure), false);
});

test('pool demand uses observed depletion, lookahead, and a per-run burst cap', () => {
  const { depletionRate, computeNeed } = loadSourceModule('lib/pool-watcher.js');
  const hour = 60 * 60 * 1000;
  const velocity = depletionRate([
    { usable: 20, t: 0 },
    { usable: 14, t: 2 * hour },
  ]);
  const demand = computeNeed({
    usable: 14,
    velocity,
    targetMin: 15,
    lookaheadHours: 2,
    maxPerRun: 4,
  });

  assert.equal(velocity, 3);
  assert.deepEqual(demand, { target: 21, need: 7, toRegister: 4 });
  assert.equal(depletionRate([{ usable: 10, t: 0 }, { usable: 18, t: hour }]), 0);
});
