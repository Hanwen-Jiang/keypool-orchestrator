'use strict';

const ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const PROXY_POLICIES = new Set(['direct', 'optional', 'required']);

function matchingSessionLease(leases, resourceID) {
  return matchingLease(leases, 'github-session', resourceID);
}

function validLiveProductionLeases(request, identityRef) {
  const config = request && request.config;
  if (!config || config.mode !== 'live') return true;
  if (!ID_PATTERN.test(String(config.sessionResourceId || ''))) return false;
  return exactLiveLeaseSet(request, [
    ['github-identity', identityRef],
    ['mailbox', config.mailboxResourceId],
  ]);
}

function validLiveVerificationLeases(request, sessionResourceID) {
  return exactLiveLeaseSet(request, [['github-session', sessionResourceID]]);
}

function validLiveRefreshLeases(request, sessionResourceID, identityRef) {
  const config = request && request.config;
  return exactLiveLeaseSet(request, [
    ['github-session', sessionResourceID],
    ['github-identity', identityRef],
    ['mailbox', config && config.mailboxResourceId],
  ]);
}

function exactLiveLeaseSet(request, required) {
  const leases = Array.isArray(request && request.leases) ? request.leases : [];
  const proxy = proxyExpectation(request && request.config && request.config.browser);
  if (!proxy.valid) return false;
  const expected = proxy.resourceID
    ? [...required, ['proxy', proxy.resourceID]]
    : [...required];
  if (leases.length !== expected.length) return false;
  return expected.every(([resourceType, resourceID]) => (
    matchingLease(leases, resourceType, resourceID)
  ));
}

function matchingLease(leases, resourceType, resourceID) {
  if (!Array.isArray(leases) || !ID_PATTERN.test(String(resourceID || ''))) return false;
  const typed = leases.filter((lease) => lease && lease.resourceType === resourceType);
  if (typed.length !== 1) return false;
  const [lease] = typed;
  const expiresAt = Date.parse(lease.expiresAt);
  return ID_PATTERN.test(String(lease.leaseId || ''))
    && lease.resourceId === resourceID
    && Number.isFinite(expiresAt)
    && expiresAt > Date.now();
}

function proxyExpectation(browser) {
  if (!browser || typeof browser !== 'object' || Array.isArray(browser)
    || !PROXY_POLICIES.has(browser.proxyPolicy)) {
    return { valid: false, resourceID: '' };
  }
  const resourcePresent = Object.prototype.hasOwnProperty.call(browser, 'proxyResourceId');
  const secretPresent = Object.prototype.hasOwnProperty.call(browser, 'proxySecret');
  const resourceID = resourcePresent ? browser.proxyResourceId : '';
  const secretName = secretPresent ? browser.proxySecret : '';
  const hasResource = typeof resourceID === 'string' && ID_PATTERN.test(resourceID);
  const hasSecret = typeof secretName === 'string'
    && /^[A-Za-z][A-Za-z0-9_.-]{0,127}$/.test(secretName);
  if (resourcePresent !== hasResource || secretPresent !== hasSecret || hasResource !== hasSecret) {
    return { valid: false, resourceID: '' };
  }
  if (browser.proxyPolicy === 'direct' && hasResource) return { valid: false, resourceID: '' };
  if (browser.proxyPolicy === 'required' && !hasResource) return { valid: false, resourceID: '' };
  return { valid: true, resourceID: hasResource ? resourceID : '' };
}

module.exports = {
  matchingSessionLease,
  validLiveProductionLeases,
  validLiveRefreshLeases,
  validLiveVerificationLeases,
};
