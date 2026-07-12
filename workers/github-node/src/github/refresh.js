'use strict';

const { writeStorageStateArtifact } = require('./serialize');
const { matchingSessionLease } = require('./verify');
const { cancelled, failed, succeeded, timestamp } = require('../task-result');
const { adapterFailure, isAdapterError } = require('./errors');

async function refreshSession(request, dependencies = {}) {
  if (dependencies.signal && dependencies.signal.aborted) return cancelled(request);
  const resourceID = String(request.config && request.config.sessionResourceId || '');
  if (!matchingSessionLease(request.leases, resourceID)) {
    return failed(request, 'invalid_config', 'GitHub session refresh requires a matching lease', {
      field: 'leases',
    });
  }
  const refresh = dependencies.refreshBrowser || fixtureRefresh;
  let refreshed;
  try {
    refreshed = await refresh({
      resourceId: resourceID,
      fixture: request.config.fixture,
      deadline: request.deadline,
      runDirectory: request.runDirectory,
      signal: dependencies.signal,
    });
  } catch (error) {
    if (isAdapterError(error)) return adapterFailure(request, error);
    return failed(request, 'transient_network', 'GitHub session refresh failed', {}, {
      recommended: true,
      category: 'transient_network',
    });
  }
  if (dependencies.signal && dependencies.signal.aborted) return cancelled(request);
  if (refreshed.outcome === 'suspended') {
    return lifecycleResult(request, dependencies, resourceID, 'quarantine', 'quarantined', 'github_suspended');
  }
  if (refreshed.outcome === 'login_required') {
    return lifecycleResult(request, dependencies, resourceID, 'update', 'login_required', 'github_login_required');
  }
  if (refreshed.outcome !== 'active') {
    return failed(request, 'unsupported_capability', 'GitHub refresh outcome is unsupported', {
      field: 'fixture.outcome',
    });
  }
  const { artifactRef } = writeStorageStateArtifact(request.runDirectory, resourceID, refreshed.browserState);
  return succeeded(request, {
    outputs: [{ kind: 'github-session-refresh', resourceId: resourceID, state: 'active' }],
    resourceUpdates: [{
      resourceType: 'github-session',
      resourceId: resourceID,
      action: 'update',
      state: 'active',
      data: { storageStateArtifactRef: artifactRef, refreshedAt: timestamp(dependencies) },
    }],
    summary: 'GitHub session refreshed',
    artifactRefs: [artifactRef],
  });
}

function lifecycleResult(request, dependencies, resourceID, action, state, reasonCode) {
  return succeeded(request, {
    outputs: [{ kind: 'github-session-refresh', resourceId: resourceID, state }],
    resourceUpdates: [{
      resourceType: 'github-session',
      resourceId: resourceID,
      action,
      state,
      data: { refreshedAt: timestamp(dependencies), reasonCode },
    }],
    summary: `GitHub session refresh classified ${state}`,
  });
}

function fixtureRefresh({ fixture }) {
  return Promise.resolve({
    outcome: fixture && fixture.outcome,
    browserState: fixture && fixture.browserState,
  });
}

module.exports = { refreshSession };
