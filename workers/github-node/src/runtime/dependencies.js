'use strict';

const {
  BROKER_TOKEN_INPUT,
  CHALLENGE_BROKER_TOKEN_INPUT,
  pollOTP,
  solveChallenge,
} = require('../broker/client');
const { registerWithPlaywright } = require('../github/playwright-register');
const {
  refreshWithPlaywright,
  verifyWithPlaywright,
} = require('../github/playwright-session');
const { consumeWithPlaywright } = require('../oauth/playwright-consume');

const LIVE_TASKS = new Set([
  'github.session.produce',
  'github.session.verify',
  'github.session.refresh',
  'site.oauth.consume',
]);

const FIXTURE_ONLY_FIELDS = new Set([
  'fixture',
  'lifecycleFixtureRef',
  'oauthFixtureRef',
  'otpSecretRef',
  'sessionId',
]);

const DEFAULT_LIVE_FACTORIES = Object.freeze({
  'github.session.produce': liveProduceDependencies,
  'github.session.verify': liveVerifyDependencies,
  'github.session.refresh': liveRefreshDependencies,
  'site.oauth.consume': liveOAuthDependencies,
});

function liveProduceDependencies({ request, readiness, registerSecret }) {
  const dependencies = {
    registerBrowser: (input) => registerWithPlaywright({
      ...input,
      executablePath: readiness.chromiumExecutable,
      leases: request.leases,
      transientSecrets: request.transientSecrets,
    }),
    retrieveOTP: ({ identityRef, deadline, signal, purpose }) => pollOTP({
      runDirectory: request.runDirectory,
      capabilityToken: request.transientSecrets[BROKER_TOKEN_INPUT],
      identityRef,
      purpose,
      deadline,
      signal,
      registerSecret,
    }),
  };
  const challengeToken = request.transientSecrets[CHALLENGE_BROKER_TOKEN_INPUT];
  if (typeof challengeToken === 'string' && challengeToken) {
    dependencies.solveChallenge = ({ identityRef, purpose, challenge, deadline, signal }) => (
      solveChallenge({
        runDirectory: request.runDirectory,
        capabilityToken: challengeToken,
        identityRef,
        purpose,
        challenge,
        deadline,
        signal,
        registerSecret,
      })
    );
  }
  return dependencies;
}

function liveVerifyDependencies({ request, readiness }) {
  return {
    verifyBrowser: (input) => verifyWithPlaywright({
      ...input,
      executablePath: readiness.chromiumExecutable,
      leases: request.leases,
      transientSecrets: request.transientSecrets,
    }),
  };
}

function liveRefreshDependencies({ request, readiness, registerSecret }) {
  return {
    refreshBrowser: (input) => refreshWithPlaywright({
      ...input,
      executablePath: readiness.chromiumExecutable,
      leases: request.leases,
      transientSecrets: request.transientSecrets,
    }),
    retrieveOTP: ({ identityRef, deadline, signal, purpose }) => pollOTP({
      runDirectory: request.runDirectory,
      capabilityToken: request.transientSecrets[BROKER_TOKEN_INPUT],
      identityRef,
      purpose,
      deadline,
      signal,
      registerSecret,
    }),
  };
}

function liveOAuthDependencies({ request, readiness }) {
  return {
    consumeOAuth: (input) => consumeWithPlaywright({
      ...input,
      runDirectory: request.runDirectory,
      executablePath: readiness.chromiumExecutable,
      browser: request.config.browser,
      leases: request.leases,
      transientSecrets: request.transientSecrets,
      checkpoint: request.config.selectedGroupsCheckpoint,
    }),
  };
}

function validateRequestMode(request, workerManifest) {
  const mode = request.config.mode;
  const capability = workerManifest.capabilities.find(({ name }) => name === request.taskType);
  if (!capability || !capability.modes.includes(mode)) {
    return { code: -32004, message: 'unsupported task mode' };
  }
  if (mode === 'live') {
    if (!LIVE_TASKS.has(request.taskType)) {
      return { code: -32004, message: 'unsupported task mode' };
    }
    for (const field of FIXTURE_ONLY_FIELDS) {
      if (Object.prototype.hasOwnProperty.call(request.config, field)) {
        return { code: -32005, message: 'live task contains fixture-only configuration' };
      }
    }
    if (
      request.config.otp
      && Object.prototype.hasOwnProperty.call(request.config.otp, 'codeSecret')
    ) {
      return { code: -32005, message: 'live task contains fixture-only configuration' };
    }
  }
  return null;
}

function attemptDependencies(request, signal, options = {}) {
  if (request.config.mode === 'fixture') return { signal };
  const factories = options.liveFactories || DEFAULT_LIVE_FACTORIES;
  const factory = factories[request.taskType];
  if (typeof factory !== 'function') throw new Error('live dependency factory is unavailable');
  const dependencies = factory({
    request,
    readiness: options.readiness,
    registerSecret: options.registerSecret,
  });
  if (!dependencies || typeof dependencies !== 'object' || Array.isArray(dependencies)) {
    throw new Error('live dependency factory returned an invalid value');
  }
  return { ...dependencies, signal };
}

module.exports = { attemptDependencies, validateRequestMode };
