'use strict';

const { AdapterError } = require('./errors');

const GITHUB_ORIGIN = 'https://github.com';
const FIXED_URLS = Object.freeze({
  signup: `${GITHUB_ORIGIN}/signup`,
  login: `${GITHUB_ORIGIN}/login`,
  'settings-profile': `${GITHUB_ORIGIN}/settings/profile`,
});
const STAGES = new Set(['signup', 'login', 'verify', 'refresh']);
const BOOLEAN_SIGNALS = new Set([
  'duplicateEmail',
  'otpInput',
  'deviceOTPInput',
  'loginRequired',
  'suspended',
  'activeProfile',
]);
const CHALLENGES = new Set(['turnstile', 'hcaptcha', 'funcaptcha']);
const STAGE_PATHS = Object.freeze({
  signup: new Set(['/signup', '/account_verifications', '/sessions/verified-device', '/']),
  login: new Set(['/login', '/sessions', '/sessions/verified-device', '/settings/profile']),
  verify: new Set(['/login', '/sessions', '/sessions/verified-device', '/settings/profile']),
  refresh: new Set(['/login', '/sessions', '/sessions/verified-device', '/settings/profile']),
});

function fixedGitHubURL(name) {
  const value = FIXED_URLS[name];
  if (!value) {
    throw new AdapterError({
      code: 'github_fixed_url',
      category: 'invalid_config',
      message: 'GitHub navigation target is invalid',
    });
  }
  return value;
}

function classifyGitHubState(input = {}) {
  if (!STAGES.has(input.stage) || !validGitHubURL(input.url, input.stage) || !plainObject(input.signals)) {
    throw pageStateError();
  }
  const states = [];
  for (const [key, value] of Object.entries(input.signals)) {
    if (key === 'challenge') {
      if (value === '' || value === null || value === undefined) continue;
      if (typeof value !== 'string' || !CHALLENGES.has(value)) throw pageStateError();
      states.push({ state: 'challenge', challengeType: value, stage: input.stage });
      continue;
    }
    if (!BOOLEAN_SIGNALS.has(key) || typeof value !== 'boolean') throw pageStateError();
    if (!value) continue;
    states.push(signalState(key));
  }
  if (states.length !== 1) throw pageStateError();
  return states[0];
}

function signalState(signal) {
  switch (signal) {
    case 'duplicateEmail': return { state: 'duplicate_email' };
    case 'otpInput': return { state: 'otp_required' };
    case 'deviceOTPInput': return { state: 'device_verification' };
    case 'loginRequired': return { state: 'login_required' };
    case 'suspended': return { state: 'suspended' };
    case 'activeProfile': return { state: 'active' };
    default: throw pageStateError();
  }
}

function validGitHubURL(value, stage) {
  try {
    const parsed = new URL(value);
    return parsed.origin === GITHUB_ORIGIN
      && !parsed.username
      && !parsed.password
      && STAGE_PATHS[stage].has(parsed.pathname);
  } catch (_) {
    return false;
  }
}

function pageStateError() {
  return new AdapterError({
    code: 'github_page_state',
    category: 'unsupported_capability',
    message: 'GitHub page state is unsupported',
  });
}

function plainObject(value) {
  return Boolean(value && typeof value === 'object' && !Array.isArray(value));
}

module.exports = { classifyGitHubState, fixedGitHubURL };
