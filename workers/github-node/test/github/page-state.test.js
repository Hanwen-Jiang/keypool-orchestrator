'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');

const {
  classifyGitHubState,
  fixedGitHubURL,
} = require('../../src/github/page-state');

test('fixed GitHub URLs cannot be overridden to another origin or arbitrary path', () => {
  assert.equal(fixedGitHubURL('signup'), 'https://github.com/signup');
  assert.equal(fixedGitHubURL('login'), 'https://github.com/login');
  assert.equal(fixedGitHubURL('settings-profile'), 'https://github.com/settings/profile');
  for (const value of [
    'https://other.invalid/signup',
    '//other.invalid/signup',
    '/arbitrary',
    'javascript:fixture',
  ]) {
    assert.throws(
      () => fixedGitHubURL(value),
      (error) => error.category === 'invalid_config' && error.code === 'github_fixed_url',
    );
  }
});

test('GitHub page states are classified from closed boolean evidence', () => {
  const fixtures = [
    ['https://github.com/signup', 'signup', { duplicateEmail: true }, { state: 'duplicate_email' }],
    ['https://github.com/signup', 'signup', { otpInput: true }, { state: 'otp_required' }],
    [
      'https://github.com/sessions/verified-device',
      'signup',
      { deviceOTPInput: true },
      { state: 'device_verification' },
    ],
    ['https://github.com/login', 'verify', { loginRequired: true }, { state: 'login_required' }],
    ['https://github.com/settings/profile', 'verify', { suspended: true }, { state: 'suspended' }],
    ['https://github.com/settings/profile', 'verify', { activeProfile: true }, { state: 'active' }],
    [
      'https://github.com/signup',
      'signup',
      { challenge: 'funcaptcha' },
      { state: 'challenge', challengeType: 'funcaptcha', stage: 'signup' },
    ],
  ];
  for (const [url, stage, signals, expected] of fixtures) {
    assert.deepEqual(classifyGitHubState({
      url,
      stage,
      signals,
    }), expected);
  }
});

test('foreign origins, unknown evidence, conflicting states, and unknown pages fail closed', () => {
  const fixtures = [
    { url: 'https://other.invalid/signup', stage: 'signup', signals: { otpInput: true } },
    { url: 'https://github.com/signup', stage: 'signup', signals: { arbitrary: true } },
    {
      url: 'https://github.com/signup',
      stage: 'signup',
      signals: { otpInput: true, duplicateEmail: true },
    },
    { url: 'https://github.com/unknown', stage: 'signup', signals: { otpInput: true } },
    { url: 'https://github.com/signup', stage: 'unknown', signals: { otpInput: true } },
    { url: 'https://github.com/signup', stage: 'signup', signals: { challenge: 'unknown' } },
  ];
  for (const fixture of fixtures) {
    assert.throws(
      () => classifyGitHubState(fixture),
      (error) => error.category === 'unsupported_capability'
        && error.code === 'github_page_state',
    );
  }
});

test('page-state errors never include URL query, HTML, or arbitrary evidence text', () => {
  const marker = 'SENSITIVE_PAGE_MARKER';
  let captured;
  try {
    classifyGitHubState({
      url: `https://github.com/unknown?value=${marker}`,
      stage: 'signup',
      signals: { html: `<body>${marker}</body>` },
    });
  } catch (error) {
    captured = error;
  }
  assert.equal(captured.code, 'github_page_state');
  assert.equal(String(captured).includes(marker), false);
  assert.equal(JSON.stringify(captured.details).includes(marker), false);
});
