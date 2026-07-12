'use strict';

const { cancelled, failed, succeeded, timestamp } = require('../task-result');
const {
  AdapterError,
  adapterFailure,
  isAdapterError,
  isCancellationError,
} = require('./errors');
const {
  matchingSessionLease,
  validLiveVerificationLeases,
} = require('./leases');

async function verifySession(request, dependencies = {}) {
  if (dependencies.signal && dependencies.signal.aborted) return cancelled(request);
  const resourceID = String(request.config && request.config.sessionResourceId || '');
  if (!matchingSessionLease(request.leases, resourceID)) {
    return failed(request, 'invalid_config', 'GitHub session verification requires a matching lease', {
      field: 'leases',
    });
  }
  if (request.config.mode === 'live' && !validLiveVerificationLeases(request, resourceID)) {
    return failed(request, 'invalid_config', 'GitHub session verification requires exact leases', {
      field: 'leases',
    });
  }
  const verify = dependencies.verifyBrowser || fixtureVerification;
  let outcome;
  try {
    outcome = await verify({
      resourceId: resourceID,
      storageState: sessionMaterial(request),
      browser: { ...(request.config.browser || {}) },
      fixture: request.config.fixture,
      deadline: request.deadline,
      runDirectory: request.runDirectory,
      signal: dependencies.signal,
    });
  } catch (error) {
    if (isCancellationError(error)) return cancelled(request);
    if (isAdapterError(error)) return adapterFailure(request, error);
    return failed(request, 'transient_network', 'GitHub session verification failed', {}, {
      recommended: true,
      category: 'transient_network',
    });
  }
  if (dependencies.signal && dependencies.signal.aborted) return cancelled(request);
  const lifecycle = verificationLifecycle(outcome.outcome);
  if (!lifecycle) {
    return failed(request, 'unsupported_capability', 'GitHub verification outcome is unsupported', {
      field: 'fixture.outcome',
    });
  }
  if (request.config.mode === 'live' && lifecycle.action === 'quarantine') {
    return adapterFailure(request, new AdapterError({
      code: 'github_suspended',
      category: 'fatal',
      message: 'GitHub session is suspended',
      details: { state: 'suspended' },
      resourceUpdates: [{
        resourceType: 'github-session',
        resourceId: resourceID,
        action: 'quarantine',
        state: 'suspended',
        data: { verifiedAt: timestamp(dependencies), reasonCode: 'github_suspended' },
      }],
    }));
  }
  return succeeded(request, {
    outputs: [{ kind: 'github-session-verification', resourceId: resourceID, state: lifecycle.state }],
    resourceUpdates: [{
      resourceType: 'github-session',
      resourceId: resourceID,
      action: lifecycle.action,
      state: lifecycle.state,
      data: { verifiedAt: timestamp(dependencies), reasonCode: lifecycle.reasonCode },
    }],
    summary: 'GitHub session verification completed',
    fields: { state: lifecycle.state },
  });
}

function sessionMaterial(request) {
  if (request.config.mode !== 'live') return '';
  const inputName = String(request.config.sessionMaterialSecret || '');
  return request.transientSecrets && request.transientSecrets[inputName];
}

function fixtureVerification({ fixture }) {
  return Promise.resolve({ outcome: fixture && fixture.outcome });
}

function verificationLifecycle(outcome) {
  switch (outcome) {
    case 'active':
      return { action: 'update', state: 'active', reasonCode: 'session_live' };
    case 'login_required':
      return { action: 'update', state: 'login_required', reasonCode: 'github_login_required' };
    case 'suspended':
      return { action: 'quarantine', state: 'suspended', reasonCode: 'github_suspended' };
    case 'quarantined':
      return { action: 'quarantine', state: 'quarantined', reasonCode: 'session_quarantined' };
    default:
      return null;
  }
}

module.exports = { matchingSessionLease, verificationLifecycle, verifySession };
