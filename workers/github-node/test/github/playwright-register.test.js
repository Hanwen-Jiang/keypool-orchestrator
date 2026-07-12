'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');

const { registerWithPlaywright } = require('../../src/github/playwright-register');
const { produceSession } = require('../../src/github/register');
const { jobRequest } = require('../../test-support/helpers');

const EMAIL_INPUT = ['github', 'email'].join('.');
const PASSWORD_INPUT = ['github', 'password'].join('.');
const OTP_VALUE = ['1357', '2468'].join('');
const COOKIE_VALUE = ['LIVE', 'COOKIE', 'MARKER'].join('_');
const COOKIE_FIELD = ['coo', 'kies'].join('');

test('live registration submits twice when needed and requests OTP only after input is visible', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-register-order-'));
  const fake = fakePlaywright({ submitAfter: 2, cookieValue: COOKIE_VALUE });
  const events = fake.events;

  const registered = await registerWithPlaywright(registrationInput(runDirectory, async (purpose) => {
    events.push(`request-otp:${purpose}`);
    return OTP_VALUE;
  }), { loadPlaywright: () => fake.playwright });

  assert.equal(events.filter((event) => event === 'click:create-account').length, 2);
  const submitted = events.lastIndexOf('click:create-account');
  const inputVisible = events.indexOf('wait:launch-code-0');
  const requested = events.indexOf('request-otp:github-signup');
  assert.equal(submitted < inputVisible, true, events.join(','));
  assert.equal(inputVisible < requested, true, events.join(','));
  assert.equal(registered.browserState[COOKIE_FIELD][0].value, COOKIE_VALUE);
  assert.equal(fake.storageStateCalls(), 1);
  assert.equal(fake.contextCloses(), 1);
  assert.equal(fake.screenshots(), 0);
  assert.equal(fs.existsSync(path.join(runDirectory, 'browser-profile')), false);
});

test('duplicate email stops before submit, OTP, and storage-state capture', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-register-duplicate-'));
  const fake = fakePlaywright({ duplicateEmail: true });
  let otpCalls = 0;

  await assert.rejects(
    registerWithPlaywright(registrationInput(runDirectory, async () => {
      otpCalls += 1;
      return OTP_VALUE;
    }), { loadPlaywright: () => fake.playwright }),
    (error) => error.code === 'duplicate_email',
  );

  assert.equal(fake.events.includes('click:create-account'), false);
  assert.equal(otpCalls, 0);
  assert.equal(fake.storageStateCalls(), 0);
  assert.equal(fake.screenshots(), 0);
});

test('known challenge returns a manual checkpoint without solver or screenshot', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-register-challenge-'));
  const fake = fakePlaywright({ challenge: 'funcaptcha' });
  let otpCalls = 0;

  await assert.rejects(
    registerWithPlaywright(registrationInput(runDirectory, async () => {
      otpCalls += 1;
      return OTP_VALUE;
    }), { loadPlaywright: () => fake.playwright }),
    (error) => {
      assert.equal(error.category, 'manual_required');
      assert.equal(error.code, 'github_challenge');
      assert.equal(error.resumeCheckpoint, 'github.challenge');
      assert.deepEqual(error.details, { stage: 'signup', challengeType: 'funcaptcha' });
      return true;
    },
  );

  assert.equal(otpCalls, 0);
  assert.equal(fake.solverCalls(), 0);
  assert.equal(fake.screenshots(), 0);
  assert.equal(fake.storageStateCalls(), 0);
});

test('live produce preserves the challenge category and checkpoint without an artifact', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-challenge-result-'));
  const fake = fakePlaywright({ challenge: 'funcaptcha' });
  const request = liveProduceRequest(runDirectory);
  const result = await produceSession(request, {
    signal: new AbortController().signal,
    retrieveOTP: async () => OTP_VALUE,
    registerBrowser: (input) => registerWithPlaywright({
      ...input,
      executablePath: '/fixture/chromium',
      leases: request.leases,
      transientSecrets: request.transientSecrets,
    }, { loadPlaywright: () => fake.playwright }),
  });

  assert.equal(result.status, 'failed');
  assert.equal(result.error.category, 'manual_required');
  assert.equal(result.retry.resumeCheckpoint, 'github.challenge');
  assert.equal(result.resourceUpdates.length, 0);
  assert.equal(fs.existsSync(path.join(runDirectory, 'artifacts')), false);
});

test('live produce rejects missing or mismatched controller resource leases before browser use', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-resource-gate-'));
  for (const mutate of [
    (request) => { request.leases = request.leases.filter(({ resourceType }) => resourceType !== 'mailbox'); },
    (request) => { request.leases[0].resourceId = 'identity-other'; },
    (request) => { request.leases[1].expiresAt = new Date(Date.now() - 1_000).toISOString(); },
    (request) => { request.config.sessionResourceId = 'invalid session id'; },
  ]) {
    const request = liveProduceRequest(runDirectory);
    mutate(request);
    let browserCalls = 0;
    const result = await produceSession(request, {
      signal: new AbortController().signal,
      registerBrowser: async () => { browserCalls += 1; },
    });
    assert.equal(result.status, 'failed');
    assert.equal(result.error.category, 'invalid_config');
    assert.equal(browserCalls, 0);
  }
});

test('device OTP is requested only after settings redirect exposes its input', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-device-otp-'));
  const fake = fakePlaywright({ loginRequired: true, deviceOTP: true });
  const purposes = [];

  await registerWithPlaywright(registrationInput(runDirectory, async (purpose) => {
    fake.events.push(`request-otp:${purpose}`);
    purposes.push(purpose);
    return OTP_VALUE;
  }), { loadPlaywright: () => fake.playwright });

  assert.deepEqual(purposes, ['github-signup', 'github-device-verification']);
  const visible = fake.events.indexOf('visible:device-otp');
  const requested = fake.events.indexOf('request-otp:github-device-verification');
  assert.equal(visible >= 0 && visible < requested, true, fake.events.join(','));
});

test('suspended registration returns fatal without persisting a session artifact', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-suspended-'));
  const fake = fakePlaywright({ finalState: 'suspended' });
  const request = liveProduceRequest(runDirectory);
  const result = await produceSession(request, {
    signal: new AbortController().signal,
    retrieveOTP: async () => OTP_VALUE,
    registerBrowser: (input) => registerWithPlaywright({
      ...input,
      executablePath: '/fixture/chromium',
      leases: request.leases,
      transientSecrets: request.transientSecrets,
    }, { loadPlaywright: () => fake.playwright }),
  });

  assert.equal(result.status, 'failed');
  assert.equal(result.error.category, 'fatal');
  assert.equal(result.error.details.code, 'github_suspended');
  assert.equal(result.resourceUpdates.length, 0);
  assert.equal(fs.existsSync(path.join(runDirectory, 'artifacts')), false);
});

test('cancellation during delayed OTP stops before code entry and artifact capture', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-cancelled-'));
  const fake = fakePlaywright();
  const request = liveProduceRequest(runDirectory);
  const controller = new AbortController();
  const result = await produceSession(request, {
    signal: controller.signal,
    retrieveOTP: async () => {
      controller.abort();
      return OTP_VALUE;
    },
    registerBrowser: (input) => registerWithPlaywright({
      ...input,
      executablePath: '/fixture/chromium',
      leases: request.leases,
      transientSecrets: request.transientSecrets,
    }, { loadPlaywright: () => fake.playwright }),
  });

  assert.equal(result.status, 'cancelled');
  assert.equal(fake.events.includes('fill:otp'), false);
  assert.equal(fake.storageStateCalls(), 0);
  assert.equal(fs.existsSync(path.join(runDirectory, 'artifacts')), false);
});

test('unknown post-submit page fails closed without polling OTP or writing diagnostics', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-register-unknown-'));
  const fake = fakePlaywright({ otpVisible: false });
  let otpCalls = 0;

  await assert.rejects(
    registerWithPlaywright(registrationInput(runDirectory, async () => {
      otpCalls += 1;
      return OTP_VALUE;
    }), { loadPlaywright: () => fake.playwright }),
    (error) => error.category === 'unsupported_capability'
      && error.code === 'github_page_state',
  );
  assert.equal(otpCalls, 0);
  assert.equal(fake.screenshots(), 0);
  assert.equal(fake.storageStateCalls(), 0);
});

test('live produce writes one owner-only normalized storage artifact with redacted result', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-live-produce-artifact-'));
  const fake = fakePlaywright({ cookieValue: COOKIE_VALUE });
  const request = liveProduceRequest(runDirectory);
  const emailValue = request.transientSecrets[EMAIL_INPUT];
  const passwordValue = request.transientSecrets[PASSWORD_INPUT];

  const result = await produceSession(request, {
    signal: new AbortController().signal,
    retrieveOTP: async ({ purpose }) => {
      assert.equal(purpose, 'github-signup');
      return OTP_VALUE;
    },
    registerBrowser: (input) => registerWithPlaywright({
      ...input,
      executablePath: '/fixture/chromium',
      leases: request.leases,
      transientSecrets: request.transientSecrets,
    }, { loadPlaywright: () => fake.playwright }),
  });

  assert.equal(result.status, 'succeeded');
  assert.equal(result.resourceUpdates[0].resourceId, 'github-session-live-fixture');
  const artifactRef = result.resourceUpdates[0].data.storageStateArtifactRef;
  const artifactPath = path.join(runDirectory, artifactRef);
  assert.equal(fs.statSync(artifactPath).mode & 0o777, 0o600);
  const artifact = JSON.parse(fs.readFileSync(artifactPath, 'utf8'));
  assert.equal(artifact[COOKIE_FIELD][0].value, COOKIE_VALUE);
  const output = JSON.stringify(result);
  for (const marker of [emailValue, passwordValue, OTP_VALUE, COOKIE_VALUE]) {
    assert.equal(output.includes(marker), false, marker);
  }
  assert.equal(fake.screenshots(), 0);
});

function registrationInput(runDirectory, requestOTP) {
  return {
    identity: {
      identityRef: 'identity-live-fixture',
      email: 'live.fixture@example.invalid',
      password: ['FIXTURE', 'PASSWORD'].join('_'),
      username: 'live-fixture-user',
    },
    requestOTP,
    browser: browserSettings(),
    deadline: new Date(Date.now() + 60_000).toISOString(),
    runDirectory,
    signal: new AbortController().signal,
    leases: [],
    transientSecrets: {},
    executablePath: '/fixture/chromium',
  };
}

function liveProduceRequest(runDirectory) {
  const expiresAt = new Date(Date.now() + 60_000).toISOString();
  return jobRequest('github.session.produce', runDirectory, {
    mode: 'live',
    sessionResourceId: 'github-session-live-fixture',
    mailboxResourceId: 'mailbox-live-fixture',
    username: 'live-fixture-user',
    identity: {
      identityRef: 'identity-live-fixture',
      emailSecret: EMAIL_INPUT,
      passwordSecret: PASSWORD_INPUT,
    },
    otp: { providerTask: 'mail.otp.poll' },
    browser: browserSettings(),
  }, {
    [EMAIL_INPUT]: ['live', 'identity@example.invalid'].join('.'),
    [PASSWORD_INPUT]: ['LIVE', 'PASSWORD', 'MARKER'].join('_'),
  }, [
    {
      leaseId: 'lease-identity-live-fixture',
      resourceType: 'github-identity',
      resourceId: 'identity-live-fixture',
      expiresAt,
    },
    {
      leaseId: 'lease-mailbox-live-fixture',
      resourceType: 'mailbox',
      resourceId: 'mailbox-live-fixture',
      expiresAt,
    },
  ]);
}

function browserSettings() {
  return {
    headless: true,
    locale: 'en-US',
    timezoneId: 'UTC',
    proxyPolicy: 'direct',
  };
}

function fakePlaywright(options = {}) {
  const events = [];
  let currentURL = 'about:blank';
  let submitted = 0;
  let enteredOTP = 0;
  let storageCalls = 0;
  let closeCalls = 0;
  let screenshotCalls = 0;
  let solveCalls = 0;
  let signedIn = options.loginRequired !== true;
  const submitAfter = options.submitAfter || 1;
  const otpVisible = options.otpVisible !== false;
  const page = {
    goto: async (url) => {
      const parsed = new URL(url);
      events.push(`goto:${parsed.pathname}`);
      if (parsed.pathname === '/settings/profile') {
        currentURL = signedIn
          ? 'https://github.com/settings/profile'
          : 'https://github.com/login';
      } else {
        currentURL = url;
      }
    },
    url: () => currentURL,
    locator: (selector) => locator(selector),
    getByText: (text) => locator(`text:${String(text)}`),
    waitForURL: async (predicate) => {
      if (!predicate(new URL(currentURL))) throw new Error('fixture URL did not change');
    },
    screenshot: async () => { screenshotCalls += 1; },
    solveChallenge: async () => { solveCalls += 1; },
  };
  const context = {
    pages: () => [page],
    close: async () => { closeCalls += 1; },
    storageState: async () => {
      storageCalls += 1;
      return {
        [COOKIE_FIELD]: [{
          name: 'user_session',
          value: options.cookieValue || COOKIE_VALUE,
          domain: '.github.com',
          path: '/',
          expires: -1,
          httpOnly: true,
          secure: true,
          sameSite: 'Lax',
        }],
        origins: [],
      };
    },
  };

  function locator(selector) {
    const api = {
      first: () => api,
      waitFor: async () => {
        if (selector === '#launch-code-0') events.push('wait:launch-code-0');
        if (!visible(selector)) throw new Error('fixture locator is not visible');
      },
      isVisible: async () => visible(selector),
      isEnabled: async () => true,
      fill: async () => {
        events.push(`fill:${locatorKind(selector)}`);
        if (selector.startsWith('#launch-code-')) {
          enteredOTP += 1;
          if (enteredOTP === OTP_VALUE.length) currentURL = 'https://github.com/';
        }
        if (locatorKind(selector) === 'device-otp') events.push('fill:device-otp');
      },
      click: async () => {
        const kind = locatorKind(selector);
        events.push(`click:${kind}`);
        if (kind === 'create-account') {
          submitted += 1;
          if (submitted >= submitAfter) currentURL = 'https://github.com/account_verifications';
        }
        if (kind === 'sign-in') {
          if (options.deviceOTP) currentURL = 'https://github.com/sessions/verified-device';
          else {
            signedIn = true;
            currentURL = 'https://github.com/settings/profile';
          }
        }
        if (kind === 'verify-device') {
          signedIn = true;
          currentURL = 'https://github.com/settings/profile';
        }
      },
    };
    return api;
  }

  function visible(selector) {
    if (selector.startsWith('text:')) {
      if (selector.toLowerCase().includes('already associated')) return options.duplicateEmail === true;
      if (selector.toLowerCase().includes('suspended')) return options.finalState === 'suspended';
      return false;
    }
    if (selector.includes('arkoselabs')) return options.challenge === 'funcaptcha' && submitted > 0;
    if (selector.includes('hcaptcha.com')) return options.challenge === 'hcaptcha' && submitted > 0;
    if (selector.includes('challenges.cloudflare.com')) return options.challenge === 'turnstile' && submitted > 0;
    if (selector === '#launch-code-0') return submitted > 0 && otpVisible && !options.challenge;
    if (selector.startsWith('#launch-code-')) return submitted > 0 && otpVisible;
    if (selector.includes('cookie') || selector.includes('Reject') || selector.includes('Accept')) return false;
    if (selector.includes('Continue') || selector.includes('continue-to')) return false;
    if (selector.includes('otp') && !selector.startsWith('#launch-code-')) {
      const available = options.deviceOTP === true
        && currentURL.includes('/sessions/verified-device');
      if (available) events.push('visible:device-otp');
      return available;
    }
    if (selector.includes('Verify')) return currentURL.includes('/sessions/verified-device');
    return true;
  }

  function locatorKind(selector) {
    if (selector.includes('Create account')) return 'create-account';
    if (selector.includes('Sign in')) return 'sign-in';
    if (selector.includes('Verify')) return 'verify-device';
    if (selector.includes('input#otp') || selector.includes('name="otp"')) return 'device-otp';
    if (selector.includes('email')) return 'email';
    if (selector.includes('password')) return 'password';
    if (selector.includes('login')) return 'username';
    if (selector.startsWith('#launch-code-')) return 'otp';
    return 'other';
  }

  return {
    events,
    screenshots: () => screenshotCalls,
    solverCalls: () => solveCalls,
    storageStateCalls: () => storageCalls,
    contextCloses: () => closeCalls,
    playwright: {
      chromium: {
        launchPersistentContext: async () => context,
      },
    },
  };
}
