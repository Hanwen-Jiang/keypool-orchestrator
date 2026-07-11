'use strict';

const ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;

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
  return {
    identityRef: identity.identityRef,
    email,
    password,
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
