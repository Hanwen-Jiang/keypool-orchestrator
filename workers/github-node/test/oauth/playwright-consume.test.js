'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');

const {
  consumeNewAPIOAuth,
  consumeWithPlaywright,
  parseBoundedJSON,
} = require('../../src/oauth/playwright-consume');

const SITE_ORIGIN = 'https://oauth-site.invalid';
const API_ORIGIN = 'https://api.oauth-site.invalid/v1';
const CALLBACK_CODE = 'EXAMPLE_CALLBACK_CODE_SHOULD_NOT_ESCAPE';
const COOKIE_FIELD = ['cook', 'ies'].join('');
const PROXY_SECRET_FIELD = ['proxy', 'Secret'].join('');
const PROXY_INPUT = ['github', 'proxy'].join('.');
const PROXY_PASSWORD = ['proxy', 'pass'].join('-');
const site = Object.freeze({
  siteId: 'oauth-site',
  version: '1.2.3',
  platform: 'openai',
  origins: { site: SITE_ORIGIN, api: API_ORIGIN },
  endpoints: {
    oauthSignIn: { method: 'GET', path: '/sign-in' },
    oauthState: { method: 'GET', path: '/api/oauth/state?aff=' },
    oauthCallback: { method: 'GET', path: '/api/oauth/github' },
    currentUser: { method: 'GET', path: '/api/user/self' },
    listGroups: { method: 'GET', path: '/api/user/self/groups' },
    listKeys: { method: 'GET', path: '/api/token/?p=1&size=100' },
    createKey: { method: 'POST', path: '/api/token/' },
    revealKey: { method: 'POST', path: '/api/token/{id}/key' },
  },
  oauthConsumption: {
    adapter: 'new-api-github-v1',
    clientId: 'fixture-client-id',
    signInEndpoint: 'oauthSignIn',
    stateEndpoint: 'oauthState',
    callbackEndpoint: 'oauthCallback',
    callbackPathPrefix: '/oauth/github',
    currentUserEndpoint: 'currentUser',
    groupsEndpoint: 'listGroups',
    listKeysEndpoint: 'listKeys',
    createKeyEndpoint: 'createKey',
    revealKeyEndpoint: 'revealKey',
  },
});

const groups = Object.freeze([
  { id: 'group-default', keyName: 'keypool-default-1111', keyOptions: {} },
  {
    id: 'group-team',
    keyName: 'keypool-team-2222',
    keyOptions: { unlimited: false, quota: 1000, models: ['model-a', 'model-b'] },
  },
]);

test('live OAuth validates every group before deterministic lookup/create/reveal', async () => {
  const request = scriptedRequest(successSteps());
  const result = await consumeNewAPIOAuth(liveInput(request));

  assert.deepEqual(result.keys, [
    { groupId: 'group-default', groupName: 'Default', secretValue: 'sk-default-secret' },
    { groupId: 'group-team', groupName: 'Team', secretValue: 'sk-team-secret' },
  ]);
  assert.equal(request.remaining(), 0);
  const calls = request.calls();
  const groupsIndex = calls.findIndex(({ url }) => url.endsWith('/api/user/self/groups'));
  const firstCreate = calls.findIndex(({ method, url }) => method === 'POST' && url.endsWith('/api/token/'));
  assert.ok(groupsIndex >= 0 && firstCreate > groupsIndex);
  assert.deepEqual(calls[firstCreate].options.data, {
    name: 'keypool-default-1111',
    group: 'group-default',
  });
  const teamCreate = calls.find(({ options }) => options.data?.name === 'keypool-team-2222');
  assert.deepEqual(teamCreate.options.data, {
    name: 'keypool-team-2222',
    group: 'group-team',
    unlimited_quota: false,
    remain_quota: 1000,
    model_limits_enabled: true,
    model_limits: 'model-a,model-b',
  });
  const revealCalls = calls.filter(({ method, url }) => method === 'POST' && url.endsWith('/key'));
  assert.equal(revealCalls.length, 2);
  for (const call of revealCalls) {
    assert.equal(Object.prototype.hasOwnProperty.call(call.options, 'data'), false);
    assert.equal(call.options.headers['content-length'], '0');
  }
  assert.equal(JSON.stringify(result).includes(CALLBACK_CODE), false);
});

test('live OAuth accepts a callback subpath on the declared path boundary', async () => {
  const oneGroup = [groups[0]];
  const request = scriptedRequest(oauthPrelude([
    response(200, json({ success: true, data: { 'group-default': 'Default' } })),
    response(200, tokenList([{ id: 41, name: oneGroup[0].keyName, group: oneGroup[0].id }])),
    response(200, json({ success: true, data: { key: 'subpath-secret' } })),
  ], `${SITE_ORIGIN}/oauth/github/complete?code=${CALLBACK_CODE}&state=fixture-state`));

  const result = await consumeNewAPIOAuth(liveInput(request, oneGroup));

  assert.equal(result.keys[0].secretValue, 'sk-subpath-secret');
  assert.equal(request.remaining(), 0);
});

test('live OAuth rejects non-canonical callback prefixes before any request', async () => {
  for (const callbackPathPrefix of ['/', '/oauth/github/', '/oauth//github']) {
    const request = scriptedRequest([]);
    const invalidSite = {
      ...site,
      oauthConsumption: { ...site.oauthConsumption, callbackPathPrefix },
    };
    await assert.rejects(
      () => consumeNewAPIOAuth({ ...liveInput(request), site: invalidSite }),
      (error) => error.category === 'invalid_config',
      callbackPathPrefix,
    );
    assert.equal(request.calls().length, 0, callbackPathPrefix);
  }
});

test('live OAuth returns stale_remote_config before any key mutation', async () => {
  const steps = oauthPrelude([
    response(200, json({ success: true, data: { 'group-default': 'Default' } })),
  ]);
  const request = scriptedRequest(steps);

  await assert.rejects(
    () => consumeNewAPIOAuth(liveInput(request)),
    (error) => error.category === 'stale_remote_config'
      && error.resumeCheckpoint === 'sites.oauth-site.selected_groups',
  );
  assert.equal(request.calls().some(({ method, url }) => (
    method === 'POST' && url.includes('/api/token')
  )), false);
});

test('live OAuth reconciles an ambiguous create without a second create', async () => {
  const oneGroup = [groups[0]];
  const steps = oauthPrelude([
    response(200, json({ success: true, data: { 'group-default': 'Default' } })),
    response(200, tokenList([])),
    new Error('socket closed after request body'),
    response(200, tokenList([{ id: 71, name: oneGroup[0].keyName, group: 'group-default' }])),
    response(200, json({ success: true, data: { key: 'ambiguous-secret' } })),
  ]);
  const request = scriptedRequest(steps);
  const result = await consumeNewAPIOAuth(liveInput(request, oneGroup));

  assert.equal(result.keys[0].secretValue, 'sk-ambiguous-secret');
  assert.equal(request.calls().filter(({ method, url }) => (
    method === 'POST' && url.endsWith('/api/token/')
  )).length, 1);
});

test('live OAuth reuses one exact Playwright context with session and proxy inputs', async () => {
  let captured;
  const request = scriptedRequest(successSteps());
  const proxyURL = [
    'http', '://', 'proxy-user', ':', PROXY_PASSWORD, '@', 'proxy.invalid:8080',
  ].join('');
  const result = await consumeWithPlaywright({
    ...liveInput(request),
    request: undefined,
    sessionMaterial: json({
      [COOKIE_FIELD]: [{ name: 'user_session', value: 'fixture', domain: '.github.com', path: '/' }],
      origins: [],
    }),
    runDirectory: '/tmp/keypool-oauth-live-test',
    executablePath: '/fixture/chromium',
    browser: {
      headless: true,
      proxyPolicy: 'required',
      proxyResourceId: 'proxy-affinity',
      [PROXY_SECRET_FIELD]: PROXY_INPUT,
    },
    leases: [{
      leaseId: 'lease-proxy', resourceType: 'proxy', resourceId: 'proxy-affinity',
      ownerJobId: 'job', ownerAttemptId: 'attempt', expiresAt: '2099-01-01T00:00:00Z',
    }],
    transientSecrets: { [PROXY_INPUT]: proxyURL },
  }, {
    withEphemeralContext: async (contextInput, storageState, action) => {
      captured = { contextInput, storageState };
      return action({ context: { request }, timeout: (value) => value });
    },
  });

  assert.equal(result.keys.length, 2);
  assert.equal(captured.contextInput.settings.proxyResourceId, 'proxy-affinity');
  assert.equal(captured.contextInput.leases[0].resourceId, 'proxy-affinity');
  assert.equal(captured.contextInput.transientSecrets[PROXY_INPUT].includes(PROXY_PASSWORD), true);
  assert.equal(captured.storageState.cookies[0].domain, '.github.com');
});

test('live OAuth classifies only explicit GitHub lifecycle outcomes as session damage', async () => {
  for (const fixture of [
    {
      name: 'login', code: 'github_login_required',
      first: response(302, '', { location: 'https://github.com/login?return_to=%2Fsettings%2Fprofile' }),
    },
    {
      name: 'suspended', code: 'github_suspended',
      first: response(200, '<html>Your account has been suspended</html>'),
    },
  ]) {
    const request = scriptedRequest([fixture.first]);
    await assert.rejects(
      () => consumeNewAPIOAuth(liveInput(request)),
      (error) => error.code === fixture.code,
      fixture.name,
    );
    assert.equal(request.calls().some(({ url }) => url.startsWith(SITE_ORIGIN)), false, fixture.name);
  }
});

test('live OAuth rejects callback origin/state and strict JSON violations without reflecting secrets', async () => {
  for (const location of [
    `https://redirect.invalid/oauth/github?code=${CALLBACK_CODE}&state=fixture-state`,
    `${SITE_ORIGIN}/oauth/github?code=${CALLBACK_CODE}&state=wrong-state`,
    `${SITE_ORIGIN}/oauth/github-evil?code=${CALLBACK_CODE}&state=fixture-state`,
    `${SITE_ORIGIN}/oauth/github?code=${CALLBACK_CODE}&code=second-code&state=fixture-state`,
    `${SITE_ORIGIN}/oauth/github?code=${CALLBACK_CODE}&state=fixture-state&state=second-state`,
  ]) {
    const request = scriptedRequest([
      response(200, '<html>active</html>'),
      response(200, '<html>sign in</html>'),
      response(200, json({ success: true, data: 'fixture-state' })),
      response(302, '', { location }),
    ]);
    await assert.rejects(
      () => consumeNewAPIOAuth(liveInput(request)),
      (error) => error.category === 'fatal'
        && !String(error.message).includes(CALLBACK_CODE),
    );
  }

  const malformedHTMLRequest = scriptedRequest([
    response(200, '<html>active</html>'),
    response(200, '<html>sign in</html>'),
    response(200, json({ success: true, data: 'fixture-state' })),
    response(200, `<a href="https://%/oauth/github?code=${CALLBACK_CODE}&state=fixture-state">continue</a>`),
  ]);
  await assert.rejects(
    () => consumeNewAPIOAuth(liveInput(malformedHTMLRequest)),
    (error) => error.category === 'fatal' && !String(error.message).includes(CALLBACK_CODE),
  );

  assert.throws(() => parseBoundedJSON('{"data":1,"data":2}'), /invalid JSON response/);
  assert.throws(() => parseBoundedJSON(`[${'['.repeat(33)}0${']'.repeat(33)}]`), /invalid JSON response/);
  assert.throws(() => parseBoundedJSON(json({ data: 'x'.repeat(1024 * 1024) })), /response is too large/);
});

function successSteps() {
  return oauthPrelude([
    response(200, json({ success: true, data: { 'group-default': 'Default', 'group-team': 'Team' } })),
    response(200, tokenList([])),
    response(200, json({ success: true })),
    response(200, tokenList([{ id: 41, name: groups[0].keyName, group: groups[0].id }])),
    response(200, json({ success: true, data: { key: 'default-secret' } })),
    response(200, json({ success: true })),
    response(200, tokenList([
      { id: 41, name: groups[0].keyName, group: groups[0].id },
      { id: 42, name: groups[1].keyName, group: groups[1].id },
    ])),
    response(200, json({ success: true, data: { key: 'team-secret' } })),
  ]);
}

function oauthPrelude(afterCallback = [], callback = (
  `${SITE_ORIGIN}/oauth/github?code=${CALLBACK_CODE}&state=fixture-state`
)) {
  return [
    response(200, '<html>active</html>'),
    response(200, '<html>sign in</html>'),
    response(200, json({ success: true, data: 'fixture-state' })),
    response(302, '', { location: callback }),
    response(200, json({ success: true, data: { id: 42 } })),
    ...afterCallback,
  ];
}

function liveInput(request, selectedGroups = groups) {
  return {
    request,
    site,
    selectedGroups: selectedGroups.map((group) => ({ ...group, keyOptions: { ...group.keyOptions } })),
    signal: new AbortController().signal,
    deadline: '2099-01-01T00:00:00Z',
    checkpoint: 'sites.oauth-site.selected_groups',
  };
}

function tokenList(items) {
  return json({ success: true, data: { items } });
}

function json(value) {
  return JSON.stringify(value);
}

function response(status, body = '', headers = {}) {
  return { status, body, headers };
}

function scriptedRequest(steps) {
  const pending = [...steps];
  const recorded = [];
  const invoke = async (method, url, options = {}) => {
    recorded.push({ method, url, options });
    if (pending.length === 0) throw new Error(`unexpected ${method} ${url}`);
    const next = pending.shift();
    if (next instanceof Error) throw next;
    return {
      status: () => next.status,
      headers: () => Object.fromEntries(
        Object.entries(next.headers || {}).map(([key, value]) => [key.toLowerCase(), value]),
      ),
      text: async () => next.body,
    };
  };
  return {
    get: (url, options) => invoke('GET', url, options),
    post: (url, options) => invoke('POST', url, options),
    calls: () => recorded.map((call) => ({ ...call })),
    remaining: () => pending.length,
  };
}
