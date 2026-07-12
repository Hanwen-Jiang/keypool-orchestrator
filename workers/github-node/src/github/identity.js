'use strict';

const ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const USERNAME_PATTERN = /^[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?$/;

class DuplicateEmailError extends Error {
  constructor() {
    super('reserved identity was rejected as already associated');
    this.name = 'DuplicateEmailError';
    this.code = 'duplicate_email';
  }
}

function resolveIdentity(request) {
  const identity = request.config && request.config.identity;
  if (!identity || !ID_PATTERN.test(String(identity.identityRef || ''))) {
    throw new Error('identity.identityRef is required');
  }
  const emailInput = String(identity.emailSecret || '');
  const passphraseInput = String(identity.passwordSecret || '');
  const email = request.transientSecrets && request.transientSecrets[emailInput];
  const password = request.transientSecrets && request.transientSecrets[passphraseInput];
  if (typeof email !== 'string' || !email || typeof password !== 'string' || !password) {
    throw new Error('identity transient inputs are required');
  }
  const username = String(request.config.username || identity.username || '');
  if (
    request.config.mode === 'live'
    && (!USERNAME_PATTERN.test(username) || username.includes('--'))
  ) {
    throw new Error('GitHub username is invalid');
  }
  return {
    identityRef: identity.identityRef,
    email,
    password,
    username,
  };
}

function registrationOutcome(fixture = {}) {
  switch (fixture.outcome) {
    case 'active':
      return fixture;
    case 'duplicate_email':
      throw new DuplicateEmailError();
    default:
      throw new Error(`unsupported registration fixture outcome: ${fixture.outcome}`);
  }
}

module.exports = { DuplicateEmailError, registrationOutcome, resolveIdentity };
