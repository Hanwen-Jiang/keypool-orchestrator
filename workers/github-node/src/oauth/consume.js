'use strict';

const crypto = require('node:crypto');

const { matchingSessionLease } = require('../github/leases');
const {
  adapterFailure,
  isAdapterError,
  isCancellationError,
} = require('../github/errors');
const { cancelled, failed, succeeded, timestamp } = require('../task-result');
const { removeKeyCandidateArtifacts, writeKeyCandidate } = require('./keys');

const CANDIDATE_ID_DOMAIN = 'keypool-site-oauth-candidate-v1';

async function consumeOAuthSession(request, dependencies = {}) {
  if (dependencies.signal && dependencies.signal.aborted) return cancelled(request);
  const config = request.config || {};
  const resourceID = String(config.sessionResourceId || '');
  if (!matchingSessionLease(request.leases, resourceID)) {
    return failed(request, 'invalid_config', 'OAuth consumption requires a matching GitHub session lease', {
      field: 'leases',
    });
  }
  const materialInput = String(config.sessionMaterialSecret || '');
  if (!materialInput || typeof request.transientSecrets[materialInput] !== 'string') {
    return failed(request, 'invalid_config', 'OAuth consumption requires leased session material', {
      field: 'sessionMaterialRef',
    });
  }
  const site = config.site;
  if (!site || typeof site.siteId !== 'string' || !site.origins || typeof site.origins.api !== 'string') {
    return failed(request, 'invalid_config', 'OAuth consumption requires a site manifest projection', {
      field: 'site',
    });
  }
  if (!Array.isArray(config.selectedGroups) || config.selectedGroups.length === 0) {
    return failed(request, 'invalid_config', 'OAuth consumption requires selected groups', {
      field: 'selectedGroups',
    });
  }
  let oauth;
  if (config.mode === 'fixture') {
    oauth = fixtureOAuth;
  } else if (config.mode === 'live' && typeof dependencies.consumeOAuth === 'function') {
    oauth = dependencies.consumeOAuth;
  } else {
    return failed(request, 'unsupported_capability', 'OAuth task mode is unavailable', {
      field: 'mode',
    });
  }
  let consumed;
  try {
    consumed = await oauth({
      site,
      selectedGroups: config.selectedGroups.map((group) => ({ ...group })),
      sessionMaterial: request.transientSecrets[materialInput],
      fixture: config.fixture,
      deadline: request.deadline,
      signal: dependencies.signal,
    });
  } catch (error) {
    if (error && error.code === 'github_login_required') {
      return lifecycleFailure(
        request,
        dependencies,
        resourceID,
        'update',
        'login_required',
        'manual_required',
        'GitHub session requires login before OAuth consumption',
        'github-session.login',
      );
    }
    if (error && error.code === 'github_suspended') {
      return lifecycleFailure(
        request,
        dependencies,
        resourceID,
        'quarantine',
        'suspended',
        'fatal',
        'GitHub account is suspended',
      );
    }
    if (isCancellationError(error) || (dependencies.signal && dependencies.signal.aborted)) {
      return cancelled(request);
    }
    if (isAdapterError(error)) return adapterFailure(request, error);
    return failed(request, 'transient_network', 'OAuth site consumption failed', {}, {
      recommended: true,
      category: 'transient_network',
    });
  }
  if (dependencies.signal && dependencies.signal.aborted) return cancelled(request);

  const byGroup = new Map((consumed.keys || []).map((key) => [String(key.groupId), key]));
  const candidateInputs = [];
  for (const group of config.selectedGroups) {
    const groupID = String(group.id || '');
    const key = byGroup.get(groupID);
    if (!key) {
      return failed(request, 'stale_remote_config', 'selected site group did not produce a key', {
        field: 'selectedGroups',
      });
    }
    const secretValue = config.mode === 'live'
      ? key.secretValue
      : request.transientSecrets[String(key.inputName || '')];
    if (typeof secretValue !== 'string' || !secretValue) {
      return failed(request, 'invalid_config', 'OAuth key material is missing', {
        field: 'transientSecrets',
      });
    }
    candidateInputs.push({
      candidateId: deriveCandidateID(site.siteId, groupID),
      siteId: site.siteId,
      groupId: groupID,
      groupName: String(key.groupName || group.name || groupID),
      platform: String(site.platform || 'openai'),
      apiBaseURL: site.origins.api,
      secretValue,
    });
    if (config.mode === 'live') key.secretValue = '';
  }

  const candidates = [];
  const artifactRefs = [];
  try {
    for (const input of candidateInputs) {
      const candidate = writeKeyCandidate(request.runDirectory, input);
      input.secretValue = '';
      candidates.push(candidate);
      artifactRefs.push(candidate.secretArtifactRef);
    }
  } catch (_) {
    removeKeyCandidateArtifacts(request.runDirectory, artifactRefs);
    return failed(request, 'fatal', 'OAuth key artifacts could not be persisted');
  } finally {
    for (const input of candidateInputs) input.secretValue = '';
  }
  return succeeded(request, {
    outputs: [{ kind: 'upstream-key-candidates', candidates }],
    resourceUpdates: [{
      resourceType: 'github-session',
      resourceId: resourceID,
      action: 'update',
      state: 'active',
      data: {
        consumedSiteId: site.siteId,
        consumedGroups: candidates.map((candidate) => candidate.groupId),
        consumedAt: timestamp(dependencies),
      },
    }],
    summary: 'OAuth session consumed and key candidates created',
    artifactRefs,
    fields: { candidateCount: candidates.length },
  });
}

function deriveCandidateID(siteID, groupID) {
  const digest = crypto.createHash('sha256')
    .update(CANDIDATE_ID_DOMAIN)
    .update('\0')
    .update(String(siteID))
    .update('\0')
    .update(String(groupID))
    .digest('hex');
  return `oauth-${digest}`;
}

function fixtureOAuth({ fixture }) {
  if (fixture && fixture.outcome === 'github_login_required') {
    const error = new Error('GitHub login required');
    error.code = 'github_login_required';
    throw error;
  }
  if (fixture && fixture.outcome === 'github_suspended') {
    const error = new Error('GitHub account suspended');
    error.code = 'github_suspended';
    throw error;
  }
  if (!fixture || fixture.outcome !== 'succeeded' || !Array.isArray(fixture.keys)) {
    throw new Error('unsupported OAuth fixture outcome');
  }
  return Promise.resolve({ keys: fixture.keys.map((key) => ({ ...key })) });
}

function lifecycleFailure(
  request,
  dependencies,
  resourceID,
  action,
  state,
  category,
  message,
  resumeCheckpoint = '',
) {
  return {
    schemaVersion: 'v1',
    jobId: request.jobId,
    attemptId: request.attemptId,
    status: 'failed',
    outputs: [],
    resourceUpdates: [{
      resourceType: 'github-session',
      resourceId: resourceID,
      action,
      state,
      data: { classifiedAt: timestamp(dependencies), reasonCode: state },
    }],
    diagnostics: { summary: message, artifactRefs: [], fields: { state } },
    retry: {
      recommended: false,
      category,
      ...(resumeCheckpoint ? { resumeCheckpoint } : {}),
    },
    error: { category, message, retryable: false, details: { state } },
  };
}

module.exports = {
  consumeOAuthSession,
  deriveCandidateID,
  fixtureOAuth,
  lifecycleFailure,
};
