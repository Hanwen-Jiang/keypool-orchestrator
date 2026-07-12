'use strict';

const { withEphemeralContext } = require('../browser/context');
const { classifyGitHubState, fixedGitHubURL } = require('./page-state');
const { normalizeStorageState } = require('./serialize');
const {
  AdapterCancelledError,
  AdapterError,
  isAdapterError,
  isCancellationError,
} = require('./errors');

const MAX_SESSION_MATERIAL_BYTES = 1024 * 1024;

async function verifyWithPlaywright(input, dependencies = {}) {
  const storageState = parseSessionMaterial(input.storageState);
  try {
    return await withEphemeralContext(contextInput(input), storageState, async ({ page, timeout }) => {
      const outcome = await navigateAndClassify(page, timeout, 'verify');
      return { outcome: outcome.state };
    }, dependencies);
  } catch (error) {
    throw classifyAdapterFailure(error, input.signal, 'GitHub session verification failed');
  }
}

async function refreshWithPlaywright(input, dependencies = {}) {
  validateRefreshInput(input);
  const storageState = parseSessionMaterial(input.storageState);
  try {
    return await withEphemeralContext(contextInput(input), storageState, async ({
      context,
      page,
      timeout,
    }) => {
      let outcome = await navigateAndClassify(page, timeout, 'refresh');
      if (outcome.state === 'login_required') {
        await login(page, input.identity, input.requestOTP, input.signal, timeout);
        outcome = await navigateAndClassify(page, timeout, 'refresh');
      }
      if (outcome.state !== 'active') return { outcome: outcome.state };
      assertActive(input.signal);
      let browserState;
      try {
        browserState = normalizeStorageState(await context.storageState());
      } catch (_) {
        throw new AdapterError({
          code: 'github_session_missing',
          category: 'unsupported_capability',
          message: 'GitHub refresh did not produce a scoped session',
        });
      }
      return { outcome: 'active', browserState };
    }, dependencies);
  } catch (error) {
    throw classifyAdapterFailure(error, input.signal, 'GitHub session refresh failed');
  }
}

function contextInput(input) {
  return {
    runDirectory: input.runDirectory,
    deadline: input.deadline,
    signal: input.signal,
    settings: input.browser,
    leases: input.leases,
    transientSecrets: input.transientSecrets,
    executablePath: input.executablePath,
  };
}

async function navigateAndClassify(page, timeout, stage) {
  await page.goto(fixedGitHubURL('settings-profile'), {
    waitUntil: 'domcontentloaded',
    timeout: timeout(30_000),
  });
  const suspended = await fixedTextVisible(page, 'Your account has been suspended', timeout(2_000));
  const pathname = githubPath(page.url());
  return classifyGitHubState({
    url: page.url(),
    stage,
    signals: {
      suspended,
      loginRequired: pathname === '/login',
      activeProfile: pathname === '/settings/profile' && !suspended,
    },
  });
}

async function login(page, identity, requestOTP, signal, timeout) {
  assertActive(signal);
  await fillVisible(page, 'input#login_field', identity.username || identity.email, timeout(20_000));
  await fillVisible(page, 'input#password', identity.password, timeout(20_000));
  const submit = page.locator('input[type="submit"][value="Sign in"], button:has-text("Sign in")').first();
  await submit.click({ timeout: timeout(15_000) });
  const deviceInput = page.locator('input#otp, input[name="otp"]').first();
  if (!await safeIsVisible(deviceInput, timeout(5_000))) return;
  classifyGitHubState({
    url: page.url(), stage: 'refresh', signals: { deviceOTPInput: true },
  });
  const code = await requestOTP('github-device-verification');
  assertActive(signal);
  if (typeof code !== 'string' || !/^[A-Za-z0-9]{4,12}$/.test(code)) {
    throw new AdapterError({
      code: 'github_otp_invalid',
      category: 'fatal',
      message: 'GitHub OTP provider returned an invalid code',
    });
  }
  await deviceInput.fill(code, { timeout: timeout(10_000) });
  await clickIfVisible(page, 'button:has-text("Verify")', timeout(5_000));
}

function parseSessionMaterial(raw) {
  if (typeof raw !== 'string' || !raw || Buffer.byteLength(raw, 'utf8') > MAX_SESSION_MATERIAL_BYTES) {
    throw sessionMaterialError();
  }
  try {
    return normalizeStorageState(JSON.parse(raw));
  } catch (_) {
    throw sessionMaterialError();
  }
}

function validateRefreshInput(input) {
  const identity = input && input.identity;
  if (!identity
    || typeof identity.email !== 'string'
    || !identity.email
    || typeof identity.password !== 'string'
    || !identity.password
    || typeof identity.username !== 'string'
    || !identity.username
    || typeof input.requestOTP !== 'function') {
    throw new AdapterError({
      code: 'github_refresh_input',
      category: 'invalid_config',
      message: 'GitHub refresh input is invalid',
    });
  }
}

function classifyAdapterFailure(error, signal, message) {
  if (isCancellationError(error) || (signal && signal.aborted)) return new AdapterCancelledError();
  if (isAdapterError(error)) return error;
  return new AdapterError({
    code: 'github_session_transport',
    category: 'transient_network',
    message,
    retryable: true,
  });
}

async function fillVisible(page, selector, value, timeout) {
  const locator = page.locator(selector).first();
  await locator.waitFor({ state: 'visible', timeout });
  await locator.fill(value, { timeout });
}

async function clickIfVisible(page, selector, timeout) {
  const locator = page.locator(selector).first();
  if (!await safeIsVisible(locator, timeout)) return false;
  await locator.click({ timeout });
  return true;
}

function fixedTextVisible(page, text, timeout) {
  return safeIsVisible(page.getByText(text, { exact: false }).first(), timeout);
}

async function safeIsVisible(locator, timeout) {
  try {
    return await locator.isVisible({ timeout });
  } catch (_) {
    return false;
  }
}

function githubPath(value) {
  try {
    const parsed = new URL(value);
    return parsed.origin === 'https://github.com' ? parsed.pathname : '';
  } catch (_) {
    return '';
  }
}

function assertActive(signal) {
  if (signal && signal.aborted) throw new AdapterCancelledError();
}

function sessionMaterialError() {
  return new AdapterError({
    code: 'github_session_material',
    category: 'invalid_config',
    message: 'GitHub session material is invalid',
  });
}

module.exports = { refreshWithPlaywright, verifyWithPlaywright };
