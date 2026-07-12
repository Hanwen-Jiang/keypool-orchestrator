'use strict';

const { DuplicateEmailError, registrationOutcome, resolveIdentity } = require('./identity');
const { retrieveOTP } = require('./otp');
const { writeStorageStateArtifact } = require('./serialize');
const { cancelled, failed, succeeded, timestamp } = require('../task-result');
const { adapterFailure, isAdapterError, isCancellationError } = require('./errors');
const { validLiveProductionLeases } = require('./leases');

async function produceSession(request, dependencies = {}) {
  if (dependencies.signal && dependencies.signal.aborted) return cancelled(request);
  let identity;
  try {
    identity = resolveIdentity(request);
    if (!validLiveProductionLeases(request, identity.identityRef)) {
      throw new Error('live resource lease is invalid');
    }
    const requestOTP = (purpose = 'github-signup') => retrieveOTP(
      request,
      dependencies,
      purpose,
    );
    const requestChallenge = typeof dependencies.solveChallenge === 'function'
      ? (challenge, purpose = 'github-signup') => dependencies.solveChallenge({
        providerTask: 'challenge.solve',
        identityRef: identity.identityRef,
        purpose,
        challenge,
        deadline: request.deadline,
        signal: dependencies.signal,
      })
      : undefined;
    const registerBrowser = dependencies.registerBrowser || fixtureRegistration;
    const registered = await registerBrowser({
      identity,
      requestOTP,
      ...(requestChallenge ? { solveChallenge: requestChallenge } : {}),
      proxyLease: proxyLease(request.leases),
      browser: { ...(request.config.browser || {}) },
      deadline: request.deadline,
      runDirectory: request.runDirectory,
      fixture: request.config.fixture,
      signal: dependencies.signal,
      sessionResourceId: request.config.sessionResourceId,
    });
    if (dependencies.signal && dependencies.signal.aborted) return cancelled(request);
    const sessionID = String(
      request.config.mode === 'live'
        ? request.config.sessionResourceId || ''
        : request.config.sessionId || '',
    );
    const { artifactRef } = writeStorageStateArtifact(request.runDirectory, sessionID, registered.browserState);
    const producedAt = timestamp(dependencies);
    return succeeded(request, {
      outputs: [{
        kind: 'github-session',
        resourceId: sessionID,
        state: 'active',
        identityRef: identity.identityRef,
        storageStateArtifactRef: artifactRef,
      }],
      resourceUpdates: [{
        resourceType: 'github-session',
        resourceId: sessionID,
        action: 'create',
        state: 'active',
        data: {
          identityRef: identity.identityRef,
          storageStateArtifactRef: artifactRef,
          producedAt,
          ...(registered.proxyAffinityRef ? { proxyAffinityRef: registered.proxyAffinityRef } : {}),
        },
      }],
      summary: 'GitHub session produced',
      artifactRefs: [artifactRef],
    });
  } catch (error) {
    if (error instanceof DuplicateEmailError || (error && error.code === 'duplicate_email')) {
      return failed(request, 'invalid_config', 'reserved identity was rejected as already associated', {
        field: 'identityRef',
        reasonCode: 'duplicate_email',
      });
    }
    if (isCancellationError(error)) return cancelled(request);
    if (isAdapterError(error)) return adapterFailure(request, error);
    return failed(request, 'invalid_config', 'GitHub session production input was rejected', {
      field: identity ? 'registration' : 'identityRef',
    });
  }
}

async function fixtureRegistration({ fixture, requestOTP }) {
  const outcome = registrationOutcome(fixture);
  if (outcome.otpRequired && typeof requestOTP === 'function') await requestOTP('github-signup');
  return {
    browserState: outcome.browserState,
    proxyAffinityRef: outcome.proxyAffinityRef || '',
  };
}

function proxyLease(leases = []) {
  const lease = leases.find((candidate) => candidate.resourceType === 'proxy');
  return lease ? { ...lease } : null;
}

module.exports = { fixtureRegistration, produceSession };
