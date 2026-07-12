'use strict';

async function retrieveOTP(request, dependencies = {}, purpose = 'github-signup') {
  const options = request.config && request.config.otp;
  if (!options) return '';
  if (typeof options.providerTask !== 'string' || !options.providerTask) {
    throw new Error('OTP provider task is required');
  }
  if (typeof dependencies.retrieveOTP === 'function') {
    const value = await dependencies.retrieveOTP({
      providerTask: options.providerTask,
      identityRef: request.config.identity.identityRef,
      deadline: request.deadline,
      signal: dependencies.signal,
      purpose,
    });
    if (typeof value !== 'string' || !value) throw new Error('OTP provider returned no code');
    return value;
  }
  const inputName = String(options.codeSecret || '');
  const value = request.transientSecrets && request.transientSecrets[inputName];
  if (typeof value !== 'string' || !value) throw new Error('fixture OTP transient input is required');
  return value;
}

module.exports = { retrieveOTP };
