'use strict';

const { withPersistentContext } = require('../browser/context');
const { normalizeStorageState } = require('./serialize');
const { classifyGitHubState, fixedGitHubURL } = require('./page-state');
const { DuplicateEmailError } = require('./identity');
const {
  AdapterCancelledError,
  AdapterError,
  isAdapterError,
  isCancellationError,
} = require('./errors');

const EMAIL_SELECTOR = 'input#email, input[name="user[email]"]';
const PASSWORD_SELECTOR = 'input#password, input[name="user[password]"]';
const USERNAME_SELECTOR = 'input#login, input[name="user[login]"]';
const CREATE_ACCOUNT_SELECTOR = 'button[data-disable-invalid="true"]:has-text("Create account")';
const COOKIE_SELECTORS = [
  'button:has-text("Reject optional cookies")',
  'button:has-text("Reject")',
  'button:has-text("Decline")',
  'button:has-text("Accept")',
];
const CHALLENGE_SELECTORS = [
  { type: 'funcaptcha', selector: 'iframe[src*="arkoselabs"]' },
  { type: 'hcaptcha', selector: 'iframe[src*="hcaptcha.com"]' },
  { type: 'turnstile', selector: 'iframe[src*="challenges.cloudflare.com"]' },
];

async function registerWithPlaywright(input, dependencies = {}) {
  validateRegistrationInput(input);
  try {
    return await withPersistentContext({
      runDirectory: input.runDirectory,
      deadline: input.deadline,
      signal: input.signal,
      settings: input.browser,
      leases: input.leases,
      transientSecrets: input.transientSecrets,
      executablePath: input.executablePath,
    }, ({ context, page, proxyAffinityRef, timeout }) => registerPage({
      context,
      page,
      proxyAffinityRef,
      timeout,
      identity: input.identity,
      requestOTP: input.requestOTP,
      signal: input.signal,
    }), dependencies);
  } catch (error) {
    if (error instanceof DuplicateEmailError || isAdapterError(error) || isCancellationError(error)) {
      throw error;
    }
    if (input.signal.aborted) throw new AdapterCancelledError();
    throw new AdapterError({
      code: 'github_registration_transport',
      category: 'transient_network',
      message: 'GitHub registration browser operation failed',
      retryable: true,
    });
  }
}

async function registerPage({ context, page, proxyAffinityRef, timeout, identity, requestOTP, signal }) {
  assertActive(signal);
  await page.goto(fixedGitHubURL('signup'), {
    waitUntil: 'domcontentloaded',
    timeout: timeout(60_000),
  });
  await dismissCookieBanner(page, timeout);
  await fillVisible(page, EMAIL_SELECTOR, identity.email, timeout(30_000));
  if (await duplicateEmailVisible(page, timeout)) {
    classifyGitHubState({
      url: page.url(), stage: 'signup', signals: { duplicateEmail: true },
    });
    throw new DuplicateEmailError();
  }
  await clickIfVisible(page, 'button[data-continue-to="password-container"]', timeout(3_000));
  await fillVisible(page, PASSWORD_SELECTOR, identity.password, timeout(30_000));
  await clickIfVisible(page, 'button[data-continue-to="username-container"]', timeout(3_000));
  await fillVisible(page, USERNAME_SELECTOR, identity.username, timeout(30_000));
  await submitCreateAccount(page, timeout);
  assertActive(signal);

  const challenge = await detectChallenge(page, timeout);
  if (challenge) throw challengeError(page.url(), challenge);
  const otpInput = page.locator('#launch-code-0').first();
  try {
    await otpInput.waitFor({ state: 'visible', timeout: timeout(15_000) });
  } catch (_) {
    const retryChallenge = await detectChallenge(page, timeout);
    if (retryChallenge) throw challengeError(page.url(), retryChallenge);
    classifyGitHubState({ url: page.url(), stage: 'signup', signals: {} });
  }
  classifyGitHubState({ url: page.url(), stage: 'signup', signals: { otpInput: true } });
  const otp = await requestOTP('github-signup');
  assertActive(signal);
  await enterLaunchCode(page, otp, timeout);
  await clickIfVisible(page, 'button:has-text("Continue")', timeout(3_000));

  await page.goto(fixedGitHubURL('settings-profile'), {
    waitUntil: 'domcontentloaded',
    timeout: timeout(30_000),
  });
  if (githubPath(page.url()) === '/login') {
    await confirmLoginIfRequired(page, identity, requestOTP, timeout, signal);
    await page.goto(fixedGitHubURL('settings-profile'), {
      waitUntil: 'domcontentloaded',
      timeout: timeout(30_000),
    });
  }
  assertActive(signal);
  const finalState = await classifyFinalState(page, timeout);
  if (finalState.state === 'suspended') {
    throw new AdapterError({
      code: 'github_suspended',
      category: 'fatal',
      message: 'GitHub account is suspended',
      details: { state: 'suspended' },
    });
  }
  if (finalState.state === 'login_required') {
    throw new AdapterError({
      code: 'github_login_required',
      category: 'manual_required',
      message: 'GitHub login requires manual action',
      details: { state: 'login_required' },
      resumeCheckpoint: 'github.login',
    });
  }

  let browserState;
  try {
    assertActive(signal);
    browserState = normalizeStorageState(await context.storageState());
  } catch (_) {
    throw new AdapterError({
      code: 'github_session_missing',
      category: 'unsupported_capability',
      message: 'GitHub registration did not produce a scoped session',
    });
  }
  return { browserState, proxyAffinityRef };
}

async function submitCreateAccount(page, timeout) {
  const button = page.locator(CREATE_ACCOUNT_SELECTOR).first();
  for (let attempt = 0; attempt < 2; attempt += 1) {
    await button.waitFor({ state: 'visible', timeout: timeout(30_000) });
    if (typeof button.isEnabled === 'function'
      && !await button.isEnabled({ timeout: timeout(10_000) })) {
      throw unsupportedState('github_signup_submit');
    }
    await button.click({ timeout: timeout(15_000) });
    try {
      await page.waitForURL((value) => (
        value.origin === 'https://github.com' && value.pathname !== '/signup'
      ), { timeout: timeout(attempt === 0 ? 8_000 : 15_000) });
      return;
    } catch (_) {
      await dismissCookieBanner(page, timeout);
    }
  }
  throw unsupportedState('github_signup_submit');
}

async function confirmLoginIfRequired(page, identity, requestOTP, timeout, signal) {
  if (githubPath(page.url()) !== '/login') return;
  await fillVisible(page, 'input#login_field', identity.username || identity.email, timeout(20_000));
  await fillVisible(page, 'input#password', identity.password, timeout(20_000));
  const submit = page.locator('input[type="submit"][value="Sign in"], button:has-text("Sign in")').first();
  await submit.click({ timeout: timeout(15_000) });
  const deviceInput = page.locator('input#otp, input[name="otp"]').first();
  if (await safeIsVisible(deviceInput, timeout(5_000))) {
    classifyGitHubState({
      url: page.url(), stage: 'login', signals: { deviceOTPInput: true },
    });
    const code = await requestOTP('github-device-verification');
    assertActive(signal);
    if (typeof code !== 'string' || !/^[A-Za-z0-9]{4,12}$/.test(code)) {
      throw invalidOTPError();
    }
    await deviceInput.fill(code, { timeout: timeout(10_000) });
    await clickIfVisible(page, 'button:has-text("Verify")', timeout(5_000));
  }
}

async function classifyFinalState(page, timeout) {
  const suspended = await fixedTextVisible(page, 'Your account has been suspended', timeout(2_000));
  const pathname = githubPath(page.url());
  return classifyGitHubState({
    url: page.url(),
    stage: 'verify',
    signals: {
      suspended,
      loginRequired: pathname === '/login',
      activeProfile: pathname === '/settings/profile' && !suspended,
    },
  });
}

async function enterLaunchCode(page, code, timeout) {
  if (typeof code !== 'string' || !/^[A-Za-z0-9]{4,12}$/.test(code)) throw invalidOTPError();
  for (let index = 0; index < code.length; index += 1) {
    const input = page.locator(`#launch-code-${index}`).first();
    await input.waitFor({ state: 'visible', timeout: timeout(10_000) });
    await input.fill(code[index], { timeout: timeout(10_000) });
  }
}

async function dismissCookieBanner(page, timeout) {
  for (const selector of COOKIE_SELECTORS) {
    const button = page.locator(selector).first();
    if (!await safeIsVisible(button, timeout(500))) continue;
    await button.click({ timeout: timeout(3_000) });
    return;
  }
}

async function duplicateEmailVisible(page, timeout) {
  for (const text of [
    'Email is already associated with an account',
    'Email is already in use',
  ]) {
    if (await fixedTextVisible(page, text, timeout(1_000))) return true;
  }
  return false;
}

async function detectChallenge(page, timeout) {
  for (const challenge of CHALLENGE_SELECTORS) {
    const locator = page.locator(challenge.selector).first();
    if (await safeIsVisible(locator, timeout(500))) return challenge.type;
  }
  return '';
}

function challengeError(url, challengeType) {
  const state = classifyGitHubState({
    url, stage: 'signup', signals: { challenge: challengeType },
  });
  return new AdapterError({
    code: 'github_challenge',
    category: 'manual_required',
    message: 'GitHub challenge requires a configured handler',
    details: { stage: state.stage, challengeType: state.challengeType },
    resumeCheckpoint: 'github.challenge',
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

async function fixedTextVisible(page, text, timeout) {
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

function validateRegistrationInput(input) {
  const identity = input && input.identity;
  if (
    !identity
    || typeof identity.identityRef !== 'string'
    || !identity.identityRef
    || typeof identity.email !== 'string'
    || !identity.email
    || typeof identity.password !== 'string'
    || !identity.password
    || typeof identity.username !== 'string'
    || !/^[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?$/.test(identity.username)
    || identity.username.includes('--')
    || typeof input.requestOTP !== 'function'
  ) {
    throw new AdapterError({
      code: 'github_registration_input',
      category: 'invalid_config',
      message: 'GitHub registration input is invalid',
    });
  }
}

function invalidOTPError() {
  return new AdapterError({
    code: 'github_otp_invalid',
    category: 'fatal',
    message: 'GitHub OTP provider returned an invalid code',
  });
}

function unsupportedState(code) {
  return new AdapterError({
    code,
    category: 'unsupported_capability',
    message: 'GitHub registration page state is unsupported',
  });
}

function assertActive(signal) {
  if (signal && signal.aborted) throw new AdapterCancelledError();
}

module.exports = { registerWithPlaywright };
