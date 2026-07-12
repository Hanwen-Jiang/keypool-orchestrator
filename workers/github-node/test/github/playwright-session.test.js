'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');

const { refreshSession } = require('../../src/github/refresh');
const {
  refreshWithPlaywright,
  verifyWithPlaywright,
} = require('../../src/github/playwright-session');
const { verifySession } = require('../../src/github/verify');
const { jobRequest, sessionLease } = require('../../test-support/helpers');

const COOKIE_FIELD = ['coo', 'kies'].join('');
const MATERIAL_INPUT = ['github', 'material'].join('.');
const EMAIL_INPUT = ['github', 'email'].join('.');
const PASSWORD_INPUT = ['github', 'password'].join('.');
const ORIGINAL_COOKIE = ['ORIGINAL', 'SESSION', 'MARKER'].join('_');
const REFRESHED_COOKIE = ['REFRESHED', 'SESSION', 'MARKER'].join('_');
const OTP_VALUE = ['8642', '7531'].join('');

test('live verify classifies active, login-required, and suspended without identity secrets', async () => {
  const fixtures = {
    active: { status: 'succeeded', state: 'active', action: 'update' },
    login_required: { status: 'succeeded', state: 'login_required', action: 'update' },
    suspended: { status: 'failed', state: 'suspended', action: 'quarantine' },
  };
  for (const [outcome, expected] of Object.entries(fixtures)) {
    const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), `keypool-live-verify-${outcome}-`));
    const fake = fakeSessionPlaywright({ outcome });
    const request = verifyRequest(runDirectory, `github-session-${outcome}`);
    let adapterInput;
    const result = await verifySession(request, {
      signal: new AbortController().signal,
      verifyBrowser: (input) => {
        adapterInput = input;
        return verifyWithPlaywright({
          ...input,
          executablePath: '/fixture/chromium',
          leases: request.leases,
          transientSecrets: request.transientSecrets,
        }, { loadPlaywright: () => fake.playwright });
      },
    });

    assert.equal(result.status, expected.status, outcome);
    assert.equal(result.resourceUpdates[0].state, expected.state, outcome);
    assert.equal(result.resourceUpdates[0].action, expected.action, outcome);
    if (outcome === 'suspended') {
      assert.equal(result.error.category, 'fatal');
      assert.equal(result.error.details.code, 'github_suspended');
      assert.equal(result.retry.recommended, false);
    }
    assert.equal(Object.hasOwn(adapterInput, 'identity'), false);
    assert.equal(Object.hasOwn(adapterInput, 'requestOTP'), false);
    assert.equal(fake.launches[0].storageState[COOKIE_FIELD][0].value, ORIGINAL_COOKIE);
    assert.equal(JSON.stringify(result).includes(ORIGINAL_COOKIE), false);
    assert.equal(fake.contextCloses(), 1);
    assert.equal(fake.browserCloses(), 1);
    assert.equal(fake.screenshots(), 0);
  }
});

test('live verify rejects malformed material before loading Playwright', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-verify-invalid-'));
  const request = verifyRequest(runDirectory, 'github-session-invalid');
  request.transientSecrets[MATERIAL_INPUT] = '{}';
  let loads = 0;

  const result = await verifySession(request, {
    signal: new AbortController().signal,
    verifyBrowser: (input) => verifyWithPlaywright({
      ...input,
      executablePath: '/fixture/chromium',
      leases: request.leases,
      transientSecrets: request.transientSecrets,
    }, { loadPlaywright: () => { loads += 1; } }),
  });

  assert.equal(result.status, 'failed');
  assert.equal(result.error.category, 'invalid_config');
  assert.equal(result.error.details.code, 'github_session_material');
  assert.equal(loads, 0);
});

test('live lifecycle rejects duplicate, expired, missing, and unknown controller leases before browser use', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-lifecycle-leases-'));
  const mutations = [
    (request) => { request.leases.push({ ...request.leases[0], leaseId: 'lease-session-duplicate' }); },
    (request) => { request.leases[0].expiresAt = new Date(Date.now() - 1_000).toISOString(); },
    (request) => { request.leases.push(resourceLease('mailbox', 'mailbox-unknown')); },
  ];
  for (const mutate of mutations) {
    const request = verifyRequest(runDirectory, 'github-session-lease-gate');
    mutate(request);
    let browserCalls = 0;
    const result = await verifySession(request, {
      signal: new AbortController().signal,
      verifyBrowser: async () => { browserCalls += 1; return { outcome: 'active' }; },
    });
    assert.equal(result.status, 'failed');
    assert.equal(result.error.category, 'invalid_config');
    assert.equal(browserCalls, 0);
  }

  for (const mutate of [
    (request) => { request.leases = request.leases.filter(({ resourceType }) => resourceType !== 'github-identity'); },
    (request) => { request.leases.find(({ resourceType }) => resourceType === 'mailbox').resourceId = 'mailbox-other'; },
    (request) => { request.leases.push(resourceLease('solver', 'solver-unknown')); },
  ]) {
    const request = refreshRequest(runDirectory, 'github-session-refresh-lease-gate');
    mutate(request);
    let browserCalls = 0;
    const result = await refreshSession(request, {
      signal: new AbortController().signal,
      refreshBrowser: async () => { browserCalls += 1; return { outcome: 'login_required' }; },
    });
    assert.equal(result.status, 'failed');
    assert.equal(result.error.category, 'invalid_config');
    assert.equal(browserCalls, 0);
  }
});

test('live verify rejects foreign storage-state origins before loading Playwright', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-verify-origin-'));
  const request = verifyRequest(runDirectory, 'github-session-foreign-origin');
  const material = storageState(ORIGINAL_COOKIE);
  material.origins = [{ origin: 'https://foreign.example.invalid', localStorage: [] }];
  request.transientSecrets[MATERIAL_INPUT] = JSON.stringify(material);
  let loads = 0;

  const result = await verifySession(request, {
    signal: new AbortController().signal,
    verifyBrowser: (input) => verifyWithPlaywright({
      ...input,
      executablePath: '/fixture/chromium',
      leases: request.leases,
      transientSecrets: request.transientSecrets,
    }, { loadPlaywright: () => { loads += 1; } }),
  });

  assert.equal(result.status, 'failed');
  assert.equal(result.error.category, 'invalid_config');
  assert.equal(result.error.details.code, 'github_session_material');
  assert.equal(loads, 0);
});

test('live refresh requests device OTP after input visibility and replaces active material', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-refresh-device-'));
  const fake = fakeSessionPlaywright({ outcome: 'login_required', deviceOTP: true });
  const request = refreshRequest(runDirectory, 'github-session-refresh-device');
  const purposes = [];
  const result = await refreshSession(request, {
    signal: new AbortController().signal,
    retrieveOTP: async ({ purpose }) => {
      fake.events.push(`request-otp:${purpose}`);
      purposes.push(purpose);
      return OTP_VALUE;
    },
    refreshBrowser: (input) => refreshWithPlaywright({
      ...input,
      executablePath: '/fixture/chromium',
      leases: request.leases,
      transientSecrets: request.transientSecrets,
    }, { loadPlaywright: () => fake.playwright }),
  });

  assert.equal(result.status, 'succeeded');
  assert.equal(result.resourceUpdates[0].state, 'active');
  assert.deepEqual(purposes, ['github-device-verification']);
  const visible = fake.events.indexOf('visible:device-otp');
  const requested = fake.events.indexOf('request-otp:github-device-verification');
  assert.equal(visible >= 0 && visible < requested, true, fake.events.join(','));
  const artifactRef = result.resourceUpdates[0].data.storageStateArtifactRef;
  const artifactPath = path.join(runDirectory, artifactRef);
  assert.equal(fs.statSync(artifactPath).mode & 0o777, 0o600);
  const artifact = JSON.parse(fs.readFileSync(artifactPath, 'utf8'));
  assert.equal(artifact[COOKIE_FIELD][0].value, REFRESHED_COOKIE);
  const serialized = JSON.stringify(result);
  for (const marker of [ORIGINAL_COOKIE, REFRESHED_COOKIE, OTP_VALUE]) {
    assert.equal(serialized.includes(marker), false, marker);
  }
});

test('live refresh rejects missing identity secret before invoking browser adapter', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-refresh-identity-'));
  const request = refreshRequest(runDirectory, 'github-session-refresh-identity');
  delete request.transientSecrets[PASSWORD_INPUT];
  let browserCalls = 0;

  const result = await refreshSession(request, {
    signal: new AbortController().signal,
    refreshBrowser: async () => { browserCalls += 1; },
  });

  assert.equal(result.status, 'failed');
  assert.equal(result.error.category, 'invalid_config');
  assert.equal(browserCalls, 0);
});

test('live refresh quarantines suspension without OTP or replacement artifact', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-refresh-suspended-'));
  const fake = fakeSessionPlaywright({ outcome: 'suspended' });
  const request = refreshRequest(runDirectory, 'github-session-refresh-suspended');
  let otpCalls = 0;

  const result = await refreshSession(request, {
    signal: new AbortController().signal,
    retrieveOTP: async () => { otpCalls += 1; return OTP_VALUE; },
    refreshBrowser: (input) => refreshWithPlaywright({
      ...input,
      executablePath: '/fixture/chromium',
      leases: request.leases,
      transientSecrets: request.transientSecrets,
    }, { loadPlaywright: () => fake.playwright }),
  });

  assert.equal(result.status, 'failed');
  assert.equal(result.error.category, 'fatal');
  assert.equal(result.error.details.code, 'github_suspended');
  assert.equal(result.resourceUpdates[0].action, 'quarantine');
  assert.equal(result.resourceUpdates[0].state, 'suspended');
  assert.equal(otpCalls, 0);
  assert.equal(fs.existsSync(path.join(runDirectory, 'artifacts')), false);
});

test('live refresh retains prior material when login remains required', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-refresh-login-'));
  const fake = fakeSessionPlaywright({ outcome: 'login_required', loginPersists: true });
  const request = refreshRequest(runDirectory, 'github-session-refresh-login');

  const result = await refreshSession(request, {
    signal: new AbortController().signal,
    retrieveOTP: async () => OTP_VALUE,
    refreshBrowser: (input) => refreshWithPlaywright({
      ...input,
      executablePath: '/fixture/chromium',
      leases: request.leases,
      transientSecrets: request.transientSecrets,
    }, { loadPlaywright: () => fake.playwright }),
  });

  assert.equal(result.status, 'succeeded');
  assert.equal(result.resourceUpdates[0].state, 'login_required');
  assert.equal(Object.hasOwn(result.resourceUpdates[0].data, 'storageStateArtifactRef'), false);
  assert.equal(fs.existsSync(path.join(runDirectory, 'artifacts')), false);
});

function verifyRequest(runDirectory, resourceId) {
  return jobRequest('github.session.verify', runDirectory, {
    mode: 'live',
    sessionResourceId: resourceId,
    sessionMaterialSecret: MATERIAL_INPUT,
    browser: browserSettings(),
  }, {
    [MATERIAL_INPUT]: JSON.stringify(storageState(ORIGINAL_COOKIE)),
  }, [sessionLease(resourceId)]);
}

function refreshRequest(runDirectory, resourceId) {
  return jobRequest('github.session.refresh', runDirectory, {
    mode: 'live',
    sessionResourceId: resourceId,
    mailboxResourceId: 'mailbox-refresh-fixture',
    sessionMaterialSecret: MATERIAL_INPUT,
    username: 'refresh-fixture-user',
    identity: {
      identityRef: 'identity-refresh-fixture',
      emailSecret: EMAIL_INPUT,
      passwordSecret: PASSWORD_INPUT,
    },
    otp: { providerTask: 'mail.otp.poll' },
    browser: browserSettings(),
  }, {
    [MATERIAL_INPUT]: JSON.stringify(storageState(ORIGINAL_COOKIE)),
    [EMAIL_INPUT]: ['refresh', 'identity@example.invalid'].join('.'),
    [PASSWORD_INPUT]: ['REFRESH', 'PASSWORD', 'MARKER'].join('_'),
  }, [
    sessionLease(resourceId),
    resourceLease('github-identity', 'identity-refresh-fixture'),
    resourceLease('mailbox', 'mailbox-refresh-fixture'),
  ]);
}

function resourceLease(resourceType, resourceId) {
  return {
    leaseId: `lease-${resourceType}-${resourceId}`,
    resourceType,
    resourceId,
    expiresAt: new Date(Date.now() + 60_000).toISOString(),
  };
}

function storageState(cookieValue) {
  return {
    [COOKIE_FIELD]: [{
      name: 'user_session',
      value: cookieValue,
      domain: '.github.com',
      path: '/',
      expires: -1,
      httpOnly: true,
      secure: true,
      sameSite: 'Lax',
    }],
    origins: [],
  };
}

function browserSettings() {
  return {
    headless: true,
    locale: 'en-US',
    timezoneId: 'UTC',
    proxyPolicy: 'direct',
  };
}

function fakeSessionPlaywright(options) {
  const events = [];
  let currentURL = 'about:blank';
  let signedIn = options.outcome === 'active';
  let contextCloses = 0;
  let browserCloses = 0;
  let screenshots = 0;
  const page = {
    goto: async (url) => {
      events.push(`goto:${new URL(url).pathname}`);
      if (options.outcome === 'suspended') currentURL = 'https://github.com/settings/profile';
      else currentURL = signedIn ? 'https://github.com/settings/profile' : 'https://github.com/login';
    },
    url: () => currentURL,
    locator: (selector) => locator(selector),
    getByText: (text) => locator(`text:${String(text)}`),
    screenshot: async () => { screenshots += 1; },
  };
  const context = {
    newPage: async () => page,
    close: async () => { contextCloses += 1; },
    storageState: async () => storageState(REFRESHED_COOKIE),
  };
  const launches = [];
  const browser = {
    newContext: async (contextOptions) => {
      launches.push(contextOptions);
      return context;
    },
    close: async () => { browserCloses += 1; },
  };

  function locator(selector) {
    const api = {
      first: () => api,
      waitFor: async () => {
        if (!visible(selector)) throw new Error('fixture locator is not visible');
      },
      isVisible: async () => visible(selector),
      fill: async () => { events.push(`fill:${kind(selector)}`); },
      click: async () => {
        const value = kind(selector);
        events.push(`click:${value}`);
        if (value === 'sign-in') {
          if (options.loginPersists) currentURL = 'https://github.com/login';
          else if (options.deviceOTP) currentURL = 'https://github.com/sessions/verified-device';
          else {
            signedIn = true;
            currentURL = 'https://github.com/settings/profile';
          }
        }
        if (value === 'verify-device') {
          signedIn = true;
          currentURL = 'https://github.com/settings/profile';
        }
      },
    };
    return api;
  }

  function visible(selector) {
    if (selector.startsWith('text:')) {
      return options.outcome === 'suspended' && selector.toLowerCase().includes('suspended');
    }
    if (selector.includes('otp')) {
      const result = options.deviceOTP === true && currentURL.includes('/sessions/verified-device');
      if (result) events.push('visible:device-otp');
      return result;
    }
    if (selector.includes('Verify')) return currentURL.includes('/sessions/verified-device');
    return true;
  }

  function kind(selector) {
    if (selector.includes('Sign in')) return 'sign-in';
    if (selector.includes('Verify')) return 'verify-device';
    if (selector.includes('otp')) return 'device-otp';
    if (selector.includes('password')) return 'password';
    return 'identity';
  }

  return {
    events,
    launches,
    contextCloses: () => contextCloses,
    browserCloses: () => browserCloses,
    screenshots: () => screenshots,
    playwright: { chromium: { launch: async () => browser } },
  };
}
