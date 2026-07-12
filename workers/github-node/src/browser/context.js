'use strict';

const fs = require('node:fs/promises');
const path = require('node:path');

const {
  AdapterCancelledError,
  AdapterError,
  isAdapterError,
  isCancellationError,
} = require('../github/errors');

const PROFILE_DIRECTORY = 'browser-profile';
const BROWSER_FIELDS = new Set([
  'headless',
  'locale',
  'timezoneId',
  'proxyPolicy',
  'proxyResourceId',
  'proxySecret',
]);
const PROXY_POLICIES = new Set(['direct', 'optional', 'required']);
const PROXY_PROTOCOLS = new Set(['http:', 'https:', 'socks5:']);

async function withPersistentContext(input, action, dependencies = {}) {
  validateBrowserInput(input, action);
  if (input.signal.aborted) throw new AdapterCancelledError();
  const proxy = resolveProxy(input);
  const profileDirectory = path.join(input.runDirectory, PROFILE_DIRECTORY);
  await createProfileDirectory(input.runDirectory, profileDirectory);

  let context;
  let proxySession;
  let contextClosed = false;
  let proxyClosed = false;
  let cleanupChain = Promise.resolve();
  let aborted = false;
  const cleanup = () => {
    cleanupChain = cleanupChain.then(async () => {
      if (context && !contextClosed) {
        contextClosed = true;
        await ignoreCleanupError(() => context.close());
      }
      if (proxySession && !proxyClosed && typeof proxySession.close === 'function') {
        proxyClosed = true;
        await ignoreCleanupError(() => proxySession.close());
      }
    });
    return cleanupChain;
  };
  const onAbort = () => {
    aborted = true;
    void cleanup();
  };
  input.signal.addEventListener('abort', onAbort, { once: true });

  try {
    proxySession = await prepareProxySession(proxy, input, dependencies);
    if (aborted || input.signal.aborted) throw new AdapterCancelledError();

    let playwright;
    try {
      const loadPlaywright = dependencies.loadPlaywright || (() => require('playwright'));
      playwright = loadPlaywright();
      if (!playwright || !playwright.chromium
        || typeof playwright.chromium.launchPersistentContext !== 'function') {
        throw new Error('invalid Playwright runtime');
      }
      context = await playwright.chromium.launchPersistentContext(
        profileDirectory,
        launchOptions(input, proxySession.playwrightProxy),
      );
    } catch (error) {
      if (isCancellationError(error) || input.signal.aborted) throw new AdapterCancelledError();
      if (isAdapterError(error)) throw error;
      throw new AdapterError({
        code: 'github_browser_launch',
        category: 'transient_network',
        message: 'GitHub browser could not start',
        retryable: true,
      });
    }
    if (!context || typeof context.close !== 'function') throw browserRuntimeError();
    if (aborted || input.signal.aborted) throw new AdapterCancelledError();
    const pages = typeof context.pages === 'function' ? context.pages() : [];
    let page;
    if (Array.isArray(pages) && pages.length > 0) {
      [page] = pages;
    } else if (typeof context.newPage === 'function') {
      page = await context.newPage();
    }
    if (!page) throw browserRuntimeError();
    const result = await action({
      context,
      page,
      profileDirectory,
      proxyAffinityRef: proxy.proxyAffinityRef,
      timeout: (limitMs) => stageTimeout(input.deadline, limitMs, dependencies.now),
    });
    if (aborted || input.signal.aborted) throw new AdapterCancelledError();
    return result;
  } finally {
    input.signal.removeEventListener('abort', onAbort);
    await cleanup();
    await ignoreCleanupError(() => fs.rm(profileDirectory, { recursive: true, force: true }));
  }
}

async function withEphemeralContext(input, storageState, action, dependencies = {}) {
  validateBrowserInput(input, action);
  if (!validStorageState(storageState)) throw browserConfigError();
  await validateRunDirectory(input.runDirectory);
  if (input.signal.aborted) throw new AdapterCancelledError();
  const proxy = resolveProxy(input);

  let browser;
  let context;
  let proxySession;
  let browserClosed = false;
  let contextClosed = false;
  let proxyClosed = false;
  let cleanupChain = Promise.resolve();
  let aborted = false;
  const cleanup = () => {
    cleanupChain = cleanupChain.then(async () => {
      if (context && !contextClosed) {
        contextClosed = true;
        await ignoreCleanupError(() => context.close());
      }
      if (browser && !browserClosed) {
        browserClosed = true;
        await ignoreCleanupError(() => browser.close());
      }
      if (proxySession && !proxyClosed && typeof proxySession.close === 'function') {
        proxyClosed = true;
        await ignoreCleanupError(() => proxySession.close());
      }
    });
    return cleanupChain;
  };
  const onAbort = () => {
    aborted = true;
    void cleanup();
  };
  input.signal.addEventListener('abort', onAbort, { once: true });

  try {
    proxySession = await prepareProxySession(proxy, input, dependencies);
    if (aborted || input.signal.aborted) throw new AdapterCancelledError();
    try {
      const loadPlaywright = dependencies.loadPlaywright || (() => require('playwright'));
      const playwright = loadPlaywright();
      if (!playwright || !playwright.chromium || typeof playwright.chromium.launch !== 'function') {
        throw new Error('invalid Playwright runtime');
      }
      browser = await playwright.chromium.launch(ephemeralLaunchOptions(
        input,
        proxySession.playwrightProxy,
      ));
      if (!browser || typeof browser.newContext !== 'function' || typeof browser.close !== 'function') {
        throw new Error('invalid browser runtime');
      }
      context = await browser.newContext(ephemeralContextOptions(input, storageState));
    } catch (error) {
      if (isCancellationError(error) || input.signal.aborted) throw new AdapterCancelledError();
      if (isAdapterError(error)) throw error;
      throw new AdapterError({
        code: 'github_browser_launch',
        category: 'transient_network',
        message: 'GitHub browser could not start',
        retryable: true,
      });
    }
    if (!context || typeof context.newPage !== 'function' || typeof context.close !== 'function') {
      throw browserRuntimeError();
    }
    if (aborted || input.signal.aborted) throw new AdapterCancelledError();
    const page = await context.newPage();
    if (!page) throw browserRuntimeError();
    const result = await action({
      browser,
      context,
      page,
      proxyAffinityRef: proxy.proxyAffinityRef,
      timeout: (limitMs) => stageTimeout(input.deadline, limitMs, dependencies.now),
    });
    if (aborted || input.signal.aborted) throw new AdapterCancelledError();
    return result;
  } finally {
    input.signal.removeEventListener('abort', onAbort);
    await cleanup();
  }
}

function launchOptions(input, playwrightProxy) {
  return {
    executablePath: input.executablePath,
    headless: input.settings.headless,
    ...(input.settings.locale ? { locale: input.settings.locale } : {}),
    ...(input.settings.timezoneId ? { timezoneId: input.settings.timezoneId } : {}),
    acceptDownloads: false,
    serviceWorkers: 'block',
    ...(playwrightProxy ? { proxy: playwrightProxy } : {}),
  };
}

function ephemeralLaunchOptions(input, playwrightProxy) {
  return {
    executablePath: input.executablePath,
    headless: input.settings.headless,
    ...(playwrightProxy ? { proxy: playwrightProxy } : {}),
  };
}

function ephemeralContextOptions(input, storageState) {
  return {
    storageState,
    ...(input.settings.locale ? { locale: input.settings.locale } : {}),
    ...(input.settings.timezoneId ? { timezoneId: input.settings.timezoneId } : {}),
    acceptDownloads: false,
    serviceWorkers: 'block',
  };
}

function resolveProxy(input) {
  const settings = input.settings;
  validateBrowserSettings(settings);
  const leases = Array.isArray(input.leases) ? input.leases : [];
  const transientSecrets = plainObject(input.transientSecrets) ? input.transientSecrets : {};
  const proxyLeases = leases.filter((lease) => lease && lease.resourceType === 'proxy');
  const resourcePresent = Object.prototype.hasOwnProperty.call(settings, 'proxyResourceId');
  const secretPresent = Object.prototype.hasOwnProperty.call(settings, 'proxySecret');
  const hasResource = resourcePresent
    && typeof settings.proxyResourceId === 'string'
    && settings.proxyResourceId !== '';
  const hasSecret = secretPresent
    && typeof settings.proxySecret === 'string'
    && settings.proxySecret !== '';

  if (resourcePresent !== hasResource || secretPresent !== hasSecret) throw proxyConfigError();

  if (settings.proxyPolicy === 'direct') {
    if (resourcePresent || secretPresent || proxyLeases.length > 0) throw proxyConfigError();
    return { playwrightProxy: null, proxyAffinityRef: '' };
  }
  if (settings.proxyPolicy === 'required' && (!hasResource || !hasSecret)) {
    throw proxyConfigError();
  }
  if (settings.proxyPolicy === 'optional' && hasResource !== hasSecret) throw proxyConfigError();
  if (!hasResource && !hasSecret) {
    if (proxyLeases.length > 0) throw proxyConfigError();
    return { playwrightProxy: null, proxyAffinityRef: '' };
  }
  if (!/^[A-Za-z][A-Za-z0-9_.-]{0,127}$/.test(settings.proxySecret)) {
    throw proxyConfigError();
  }
  const matching = proxyLeases.filter((lease) => lease.resourceId === settings.proxyResourceId);
  const expiresAt = matching.length === 1 ? Date.parse(matching[0].expiresAt) : Number.NaN;
  if (matching.length !== 1 || !Number.isFinite(expiresAt) || expiresAt <= Date.now()) {
    throw proxyConfigError();
  }
  const rawProxy = transientSecrets[settings.proxySecret];
  if (typeof rawProxy !== 'string' || !rawProxy) throw proxyConfigError();
  let parsed;
  try {
    parsed = new URL(rawProxy);
  } catch (_) {
    throw proxyConfigError();
  }
  if (
    !PROXY_PROTOCOLS.has(parsed.protocol)
    || !parsed.hostname
    || (parsed.pathname !== '' && parsed.pathname !== '/')
    || parsed.search
    || parsed.hash
  ) {
    throw proxyConfigError();
  }
  let username = '';
  let password = '';
  try {
    username = decodeURIComponent(parsed.username);
    password = decodeURIComponent(parsed.password);
  } catch (_) {
    throw proxyConfigError();
  }
  return {
    playwrightProxy: {
      server: `${parsed.protocol}//${parsed.host}`,
      ...(username ? { username } : {}),
      ...(password ? { password } : {}),
    },
    proxyAffinityRef: settings.proxyResourceId,
  };
}

function validateBrowserInput(input, action) {
  if (
    !plainObject(input)
    || typeof input.runDirectory !== 'string'
    || !path.isAbsolute(input.runDirectory)
    || typeof input.executablePath !== 'string'
    || !path.isAbsolute(input.executablePath)
    || !input.signal
    || typeof input.signal.addEventListener !== 'function'
    || typeof input.signal.removeEventListener !== 'function'
    || typeof action !== 'function'
  ) {
    throw browserConfigError();
  }
  validateBrowserSettings(input.settings);
  stageTimeout(input.deadline, 1);
}

function validateBrowserSettings(settings) {
  if (!plainObject(settings)) throw browserConfigError();
  for (const key of Object.keys(settings)) {
    if (!BROWSER_FIELDS.has(key)) throw browserConfigError();
  }
  if (typeof settings.headless !== 'boolean' || !PROXY_POLICIES.has(settings.proxyPolicy)) {
    throw browserConfigError();
  }
  if (
    settings.locale !== undefined
    && (typeof settings.locale !== 'string'
      || settings.locale.length > 32
      || !/^[A-Za-z]{2,3}(?:-[A-Za-z0-9]{2,8})*$/.test(settings.locale))
  ) {
    throw browserConfigError();
  }
  if (
    settings.timezoneId !== undefined
    && (typeof settings.timezoneId !== 'string'
      || settings.timezoneId.length > 64
      || !/^[A-Za-z0-9_+.-]+(?:\/[A-Za-z0-9_+.-]+)*$/.test(settings.timezoneId))
  ) {
    throw browserConfigError();
  }
}

function stageTimeout(deadline, limitMs, now = Date.now) {
  const deadlineTime = Date.parse(deadline);
  const current = typeof now === 'function' ? now() : Date.now();
  if (!Number.isFinite(deadlineTime) || !Number.isInteger(limitMs) || limitMs <= 0) {
    throw browserConfigError();
  }
  const remaining = Math.ceil(deadlineTime - current);
  if (remaining <= 0) throw new AdapterCancelledError();
  return Math.min(limitMs, remaining);
}

async function createProfileDirectory(runDirectory, profileDirectory) {
  let created = false;
  try {
    const realRun = await fs.realpath(runDirectory);
    const stat = await fs.stat(realRun);
    if (!stat.isDirectory()) throw new Error('run directory is not a directory');
    await fs.mkdir(profileDirectory, { mode: 0o700 });
    created = true;
    const realProfile = await fs.realpath(profileDirectory);
    const relative = path.relative(realRun, realProfile);
    if (!relative || relative.startsWith('..') || path.isAbsolute(relative)) {
      throw new Error('profile directory escapes run directory');
    }
  } catch (_) {
    if (created) await ignoreCleanupError(() => fs.rm(profileDirectory, { recursive: true, force: true }));
    throw new AdapterError({
      code: 'github_browser_profile',
      category: 'invalid_config',
      message: 'GitHub browser profile directory is invalid',
    });
  }
}

async function validateRunDirectory(runDirectory) {
  try {
    const realRun = await fs.realpath(runDirectory);
    const stat = await fs.stat(realRun);
    if (!stat.isDirectory()) throw new Error('run directory is not a directory');
  } catch (_) {
    throw new AdapterError({
      code: 'github_browser_profile',
      category: 'invalid_config',
      message: 'GitHub browser profile directory is invalid',
    });
  }
}

async function prepareProxySession(proxy, input, dependencies) {
  const prepareProxy = dependencies.prepareProxy || defaultPrepareProxy;
  let session;
  try {
    session = await prepareProxy({
      playwrightProxy: proxy.playwrightProxy,
      proxyAffinityRef: proxy.proxyAffinityRef,
      deadline: input.deadline,
      signal: input.signal,
    });
  } catch (error) {
    if (isCancellationError(error) || input.signal.aborted) throw new AdapterCancelledError();
    if (isAdapterError(error)) throw error;
    throw new AdapterError({
      code: 'github_proxy_prepare',
      category: 'transient_network',
      message: 'GitHub proxy could not start',
      retryable: true,
    });
  }
  if (!plainObject(session)
    || Boolean(session.playwrightProxy) !== Boolean(proxy.playwrightProxy)) {
    throw proxyConfigError();
  }
  return session;
}

function defaultPrepareProxy({ playwrightProxy }) {
  return Promise.resolve({ playwrightProxy });
}

async function ignoreCleanupError(action) {
  try {
    await action();
  } catch (_) {
    // Cleanup must continue through every remaining attempt-local handle.
  }
}

function browserConfigError() {
  return new AdapterError({
    code: 'github_browser_config',
    category: 'invalid_config',
    message: 'GitHub browser configuration is invalid',
  });
}

function proxyConfigError() {
  return new AdapterError({
    code: 'github_proxy_config',
    category: 'invalid_config',
    message: 'GitHub proxy configuration is invalid',
  });
}

function browserRuntimeError() {
  return new AdapterError({
    code: 'github_browser_runtime',
    category: 'fatal',
    message: 'GitHub browser runtime is invalid',
  });
}

function plainObject(value) {
  return Boolean(value && typeof value === 'object' && !Array.isArray(value));
}

function validStorageState(value) {
  return plainObject(value)
    && Array.isArray(value.cookies)
    && Array.isArray(value.origins);
}

module.exports = {
  PROFILE_DIRECTORY,
  resolveProxy,
  stageTimeout,
  withEphemeralContext,
  withPersistentContext,
};
