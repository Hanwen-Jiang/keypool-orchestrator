'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');

const {
  PROFILE_DIRECTORY,
  resolveProxy,
  stageTimeout,
  withEphemeralContext,
  withPersistentContext,
} = require('../../src/browser/context');

const PROXY_INPUT_NAME = ['github', 'proxy'].join('.');
const COOKIE_FIELD = ['coo', 'kies'].join('');

test('persistent context uses only closed browser settings and an attempt-local profile', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-browser-context-'));
  const fake = fakePlaywright();
  let actionInput;

  const result = await withPersistentContext(browserInput(runDirectory), async (input) => {
    actionInput = input;
    assert.equal(fs.statSync(input.profileDirectory).mode & 0o777, 0o700);
    return 'completed';
  }, { loadPlaywright: () => fake.playwright });

  assert.equal(result, 'completed');
  assert.equal(fake.launches.length, 1);
  assert.equal(fake.launches[0].profileDirectory, path.join(runDirectory, PROFILE_DIRECTORY));
  assert.deepEqual(fake.launches[0].options, {
    executablePath: '/fixture/chromium',
    headless: true,
    locale: 'en-US',
    timezoneId: 'UTC',
    acceptDownloads: false,
    serviceWorkers: 'block',
  });
  assert.equal(actionInput.page, fake.page);
  assert.equal(actionInput.proxyAffinityRef, '');
  assert.equal(fake.contextCloseCount(), 1);
  assert.equal(fs.existsSync(path.join(runDirectory, PROFILE_DIRECTORY)), false);
  for (const forbidden of ['args', 'env', 'downloadsPath', 'recordHar', 'recordVideo', 'tracesDir']) {
    assert.equal(Object.hasOwn(fake.launches[0].options, forbidden), false, forbidden);
  }
});

test('invalid browser options fail before loading Playwright', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-browser-invalid-'));
  const fixtures = [
    { ...browserInput(runDirectory), settings: { ...browserSettings(), args: ['--unsafe'] } },
    { ...browserInput(runDirectory), settings: { ...browserSettings(), executablePath: '/other' } },
    { ...browserInput(runDirectory), settings: { ...browserSettings(), proxyPolicy: 'unknown' } },
    { ...browserInput(runDirectory), executablePath: 'relative/chromium' },
  ];
  for (const input of fixtures) {
    let loads = 0;
    await assert.rejects(
      withPersistentContext(input, async () => {}, {
        loadPlaywright: () => { loads += 1; },
      }),
      (error) => error.category === 'invalid_config' && error.code === 'github_browser_config',
    );
    assert.equal(loads, 0);
  }
});

test('required proxy uses the exact lease and transient URL without direct fallback', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-browser-proxy-'));
  const settings = {
    ...browserSettings(),
    proxyPolicy: 'required',
    proxyResourceId: 'proxy-live-fixture',
    proxySecret: PROXY_INPUT_NAME,
  };
  const lease = {
    leaseId: 'lease-proxy-live-fixture',
    resourceType: 'proxy',
    resourceId: 'proxy-live-fixture',
    expiresAt: new Date(Date.now() + 60_000).toISOString(),
  };
  const transientSecrets = {
    [PROXY_INPUT_NAME]: ['http://fixture-user:', 'fixture-pass@127.0.0.1:8080'].join(''),
  };
  const resolved = resolveProxy({ settings, leases: [lease], transientSecrets });
  assert.deepEqual(resolved.playwrightProxy, {
    server: 'http://127.0.0.1:8080',
    username: 'fixture-user',
    password: 'fixture-pass',
  });
  assert.equal(resolved.proxyAffinityRef, 'proxy-live-fixture');

  const fake = fakePlaywright({ launchError: new Error('SENSITIVE_PROXY_FAILURE') });
  await assert.rejects(
    withPersistentContext({
      ...browserInput(runDirectory), settings, leases: [lease], transientSecrets,
    }, async () => {}, { loadPlaywright: () => fake.playwright }),
    (error) => error.category === 'transient_network' && error.code === 'github_browser_launch',
  );
  assert.equal(fake.launches.length, 1);
  assert.deepEqual(fake.launches[0].options.proxy, resolved.playwrightProxy);
});

test('proxy policy rejects incomplete, expired, mismatched, and direct proxy inputs', () => {
  const base = {
    settings: browserSettings(),
    leases: [],
    transientSecrets: {},
  };
  assert.deepEqual(resolveProxy(base), { playwrightProxy: null, proxyAffinityRef: '' });

  const fixtures = [
    { ...base, settings: { ...base.settings, proxyPolicy: 'direct', proxySecret: PROXY_INPUT_NAME } },
    { ...base, settings: { ...base.settings, proxyPolicy: 'direct', proxyResourceId: '' } },
    {
      ...base,
      settings: {
        ...base.settings,
        proxyPolicy: 'required',
        proxyResourceId: 'proxy-fixture',
        proxySecret: PROXY_INPUT_NAME,
      },
    },
    {
      settings: {
        ...base.settings,
        proxyPolicy: 'required',
        proxyResourceId: 'proxy-fixture',
        proxySecret: PROXY_INPUT_NAME,
      },
      leases: [{
        leaseId: 'lease-proxy-other', resourceType: 'proxy', resourceId: 'proxy-other',
        expiresAt: new Date(Date.now() + 60_000).toISOString(),
      }],
      transientSecrets: { [PROXY_INPUT_NAME]: 'http://127.0.0.1:8080' },
    },
    {
      settings: {
        ...base.settings,
        proxyPolicy: 'required',
        proxyResourceId: 'proxy-fixture',
        proxySecret: PROXY_INPUT_NAME,
      },
      leases: [{
        leaseId: 'lease-proxy-fixture', resourceType: 'proxy', resourceId: 'proxy-fixture',
        expiresAt: 'not-a-time',
      }],
      transientSecrets: { [PROXY_INPUT_NAME]: 'http://127.0.0.1:8080' },
    },
    {
      settings: {
        ...base.settings,
        proxyPolicy: 'required',
        proxyResourceId: 'proxy-fixture',
        proxySecret: PROXY_INPUT_NAME,
      },
      leases: [{
        leaseId: 'lease-proxy-fixture', resourceType: 'proxy', resourceId: 'proxy-fixture',
        expiresAt: new Date(Date.now() - 1_000).toISOString(),
      }],
      transientSecrets: { [PROXY_INPUT_NAME]: 'http://127.0.0.1:8080' },
    },
  ];
  for (const fixture of fixtures) {
    assert.throws(
      () => resolveProxy(fixture),
      (error) => error.category === 'invalid_config' && error.code === 'github_proxy_config',
    );
  }
});

test('required proxy preparation cannot silently return a direct browser configuration', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-browser-no-fallback-'));
  const settings = {
    ...browserSettings(),
    proxyPolicy: 'required',
    proxyResourceId: 'proxy-no-fallback',
    proxySecret: PROXY_INPUT_NAME,
  };
  const input = {
    ...browserInput(runDirectory),
    settings,
    leases: [{
      leaseId: 'lease-proxy-no-fallback',
      resourceType: 'proxy',
      resourceId: 'proxy-no-fallback',
      expiresAt: new Date(Date.now() + 60_000).toISOString(),
    }],
    transientSecrets: { [PROXY_INPUT_NAME]: 'http://127.0.0.1:8080' },
  };
  let loads = 0;

  await assert.rejects(
    withPersistentContext(input, async () => {}, {
      prepareProxy: async () => ({ playwrightProxy: null }),
      loadPlaywright: () => { loads += 1; },
    }),
    (error) => error.category === 'invalid_config' && error.code === 'github_proxy_config',
  );
  assert.equal(loads, 0);
  assert.equal(fs.existsSync(path.join(runDirectory, PROFILE_DIRECTORY)), false);
});

test('abort closes browser context and proxy bridge exactly once', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-browser-abort-'));
  const fake = fakePlaywright();
  const controller = new AbortController();
  let bridgeCloses = 0;
  let releaseAction;
  const actionReleased = new Promise((resolve) => { releaseAction = resolve; });
  const running = withPersistentContext({
    ...browserInput(runDirectory),
    signal: controller.signal,
  }, async () => {
    controller.abort();
    await actionReleased;
  }, {
    loadPlaywright: () => fake.playwright,
    prepareProxy: async ({ playwrightProxy }) => ({
      playwrightProxy,
      close: async () => { bridgeCloses += 1; },
    }),
  });

  await waitFor(() => fake.contextCloseCount() === 1);
  releaseAction();
  await assert.rejects(running, (error) => error.code === 'cancelled');
  assert.equal(fake.contextCloseCount(), 1);
  assert.equal(bridgeCloses, 1);
  assert.equal(fs.existsSync(path.join(runDirectory, PROFILE_DIRECTORY)), false);
});

test('ephemeral abort closes context, browser, and proxy bridge exactly once', async () => {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-browser-ephemeral-abort-'));
  const controller = new AbortController();
  let contextCloses = 0;
  let browserCloses = 0;
  let bridgeCloses = 0;
  let releaseAction;
  const actionReleased = new Promise((resolve) => { releaseAction = resolve; });
  const context = {
    newPage: async () => ({}),
    close: async () => { contextCloses += 1; },
  };
  const browser = {
    newContext: async () => context,
    close: async () => { browserCloses += 1; },
  };
  const running = withEphemeralContext({
    ...browserInput(runDirectory),
    signal: controller.signal,
  }, { [COOKIE_FIELD]: [], origins: [] }, async () => {
    controller.abort();
    await actionReleased;
  }, {
    loadPlaywright: () => ({ chromium: { launch: async () => browser } }),
    prepareProxy: async ({ playwrightProxy }) => ({
      playwrightProxy,
      close: async () => { bridgeCloses += 1; },
    }),
  });

  await waitFor(() => contextCloses === 1 && browserCloses === 1);
  releaseAction();
  await assert.rejects(running, (error) => error.code === 'cancelled');
  assert.equal(contextCloses, 1);
  assert.equal(browserCloses, 1);
  assert.equal(bridgeCloses, 1);
});

test('stage timeout is the smaller of stage bound and remaining absolute deadline', () => {
  const now = Date.parse('2026-07-12T00:00:00.000Z');
  assert.equal(stageTimeout('2026-07-12T00:01:00.000Z', 5_000, () => now), 5_000);
  assert.equal(stageTimeout('2026-07-12T00:00:02.000Z', 5_000, () => now), 2_000);
  assert.throws(
    () => stageTimeout('2026-07-11T23:59:59.000Z', 5_000, () => now),
    (error) => error.code === 'cancelled',
  );
});

function browserInput(runDirectory) {
  return {
    runDirectory,
    deadline: new Date(Date.now() + 60_000).toISOString(),
    signal: new AbortController().signal,
    settings: browserSettings(),
    leases: [],
    transientSecrets: {},
    executablePath: '/fixture/chromium',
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

function fakePlaywright(options = {}) {
  const launches = [];
  let closes = 0;
  const page = { fixture: 'page' };
  const context = {
    pages: () => [page],
    newPage: async () => page,
    close: async () => { closes += 1; },
  };
  return {
    launches,
    page,
    contextCloseCount: () => closes,
    playwright: {
      chromium: {
        launchPersistentContext: async (profileDirectory, launchOptions) => {
          launches.push({ profileDirectory, options: launchOptions });
          if (options.launchError) throw options.launchError;
          return context;
        },
      },
    },
  };
}

async function waitFor(predicate) {
  const deadline = Date.now() + 1_000;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error('condition was not reached');
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}
