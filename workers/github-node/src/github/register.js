'use strict';

const { DuplicateEmailError, registrationOutcome, resolveIdentity } = require('./identity');
const { retrieveOTP } = require('./otp');
const { writeStorageStateArtifact } = require('./serialize');
const { cancelled, failed, succeeded, timestamp } = require('../task-result');
const { adapterFailure, isAdapterError } = require('./errors');

async function produceSession(request, dependencies = {}) {
  if (dependencies.signal && dependencies.signal.aborted) return cancelled(request);
  let identity;
  try {
    identity = resolveIdentity(request);
    const otp = request.config.otp ? await retrieveOTP(request, dependencies) : '';
    const registerBrowser = dependencies.registerBrowser || fixtureRegistration;
    const registered = await registerBrowser({
      identity,
      otp,
      proxyLease: proxyLease(request.leases),
      browser: { ...(request.config.browser || {}) },
      deadline: request.deadline,
      runDirectory: request.runDirectory,
      fixture: request.config.fixture,
      signal: dependencies.signal,
    });
    if (dependencies.signal && dependencies.signal.aborted) return cancelled(request);
    const sessionID = String(request.config.sessionId || '');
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
      });
    }
    if (isAdapterError(error)) return adapterFailure(request, error);
    return failed(request, 'invalid_config', 'GitHub session production input was rejected', {
      field: identity ? 'registration' : 'identityRef',
    });
  }
}

async function fixtureRegistration({ fixture }) {
  const outcome = registrationOutcome(fixture);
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
