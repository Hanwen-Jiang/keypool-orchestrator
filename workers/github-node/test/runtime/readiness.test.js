'use strict';

const assert = require('node:assert/strict');
const { PassThrough } = require('node:stream');
const test = require('node:test');

const {
  EXPECTED_PLAYWRIGHT_VERSION,
  evaluateLiveReadiness,
} = require('../../src/runtime/readiness');
const { manifest } = require('../../src/manifest');
const { WorkerServer } = require('../../src/worker');
const { attemptDependencies } = require('../../src/runtime/dependencies');

test('live readiness is disabled without probing dependencies unless explicitly enabled', () => {
  let probes = 0;
  const readiness = evaluateLiveReadiness({
    env: {},
    readPlaywrightVersion: () => { probes += 1; },
    resolveChromiumExecutable: () => { probes += 1; },
    stat: () => { probes += 1; },
  });

  assert.deepEqual(readiness.enabledModes, ['fixture']);
  assert.equal(readiness.liveReady, false);
  assert.equal(readiness.reason, 'disabled');
  assert.equal(probes, 0);
  assert.equal(Object.isFrozen(readiness), true);
});

test('live readiness requires the locked package version and an executable regular file', () => {
  const base = {
    env: { KEYPOOL_ENABLE_LIVE_WORKERS: '1' },
    resolveChromiumExecutable: () => '/fixture/chromium',
    stat: () => ({ isFile: () => true, mode: 0o100755 }),
  };

  const wrongVersion = evaluateLiveReadiness({
    ...base,
    readPlaywrightVersion: () => '0.0.0',
  });
  assert.equal(wrongVersion.liveReady, false);
  assert.equal(wrongVersion.reason, 'playwright_version_mismatch');

  const directory = evaluateLiveReadiness({
    ...base,
    readPlaywrightVersion: () => EXPECTED_PLAYWRIGHT_VERSION,
    stat: () => ({ isFile: () => false, mode: 0o40755 }),
  });
  assert.equal(directory.liveReady, false);
  assert.equal(directory.reason, 'chromium_not_executable');

  const notExecutable = evaluateLiveReadiness({
    ...base,
    readPlaywrightVersion: () => EXPECTED_PLAYWRIGHT_VERSION,
    stat: () => ({ isFile: () => true, mode: 0o100644 }),
  });
  assert.equal(notExecutable.liveReady, false);
  assert.equal(notExecutable.reason, 'chromium_not_executable');

  const ready = evaluateLiveReadiness({
    ...base,
    readPlaywrightVersion: () => EXPECTED_PLAYWRIGHT_VERSION,
  });
  assert.equal(ready.liveReady, true);
  assert.equal(ready.reason, 'ready');
  assert.deepEqual(ready.enabledModes, ['fixture', 'live']);
  assert.equal(ready.chromiumExecutable, '/fixture/chromium');
});

test('readiness failures expose stable reasons without dependency error text or paths', () => {
  const marker = 'SENSITIVE_DEPENDENCY_ERROR_/private/path';
  const missingPackage = evaluateLiveReadiness({
    env: { KEYPOOL_ENABLE_LIVE_WORKERS: '1' },
    readPlaywrightVersion: () => { throw new Error(marker); },
  });
  assert.equal(missingPackage.reason, 'playwright_unavailable');
  assert.equal(JSON.stringify(missingPackage).includes(marker), false);

  const missingBrowser = evaluateLiveReadiness({
    env: { KEYPOOL_ENABLE_LIVE_WORKERS: '1' },
    readPlaywrightVersion: () => EXPECTED_PLAYWRIGHT_VERSION,
    resolveChromiumExecutable: () => '/private/browser-path',
    stat: () => { throw new Error(marker); },
  });
  assert.equal(missingBrowser.reason, 'chromium_unavailable');
  assert.equal(JSON.stringify({
    liveReady: missingBrowser.liveReady,
    reason: missingBrowser.reason,
    enabledModes: missingBrowser.enabledModes,
  }).includes('/private/browser-path'), false);
});

test('manifest advertises live only for implemented GitHub lifecycle tasks when ready', () => {
  const fixture = manifest({
    liveReady: false,
    reason: 'disabled',
    enabledModes: ['fixture'],
    chromiumExecutable: '',
  });
  for (const capability of fixture.capabilities) {
    assert.deepEqual(capability.modes, ['fixture'], capability.name);
  }

  const live = manifest({
    liveReady: true,
    reason: 'ready',
    enabledModes: ['fixture', 'live'],
    chromiumExecutable: '/fixture/chromium',
  });
  const modes = Object.fromEntries(live.capabilities.map((capability) => (
    [capability.name, capability.modes]
  )));
  assert.deepEqual(modes['github.session.produce'], ['fixture', 'live']);
  assert.deepEqual(modes['github.session.verify'], ['fixture', 'live']);
  assert.deepEqual(modes['github.session.refresh'], ['fixture', 'live']);
  assert.deepEqual(modes['site.oauth.consume'], ['fixture', 'live']);
  assert.deepEqual(modes['hello.echo'], ['fixture']);
  assert.equal(JSON.stringify(live).includes('/fixture/chromium'), false);
});

test('worker health and capabilities use one immutable sanitized readiness snapshot', async () => {
  const source = {
    liveReady: true,
    reason: 'ready',
    enabledModes: ['fixture', 'live'],
    chromiumExecutable: '/private/fixture/chromium',
  };
  const server = unitServer({ readiness: source });
  source.liveReady = false;
  source.reason = 'mutated';
  source.enabledModes.length = 0;
  source.chromiumExecutable = '/private/mutated';

  await server.handle({ jsonrpc: '2.0', id: 1, method: 'health', params: {} });
  await server.handle({ jsonrpc: '2.0', id: 2, method: 'capabilities', params: {} });

  const health = server.messages[0].result;
  const capabilities = server.messages[1].result.capabilities;
  assert.deepEqual(health.details.enabledModes, ['fixture', 'live']);
  assert.equal(health.details.browserReadiness, 'ready');
  assert.equal(JSON.stringify(health).includes('/private/'), false);
  assert.deepEqual(
    capabilities.find(({ name }) => name === 'github.session.produce').modes,
    ['fixture', 'live'],
  );
});

test('worker rejects invalid or unadvertised modes before invoking a handler', async () => {
  let calls = 0;
  const handler = async (request) => {
    calls += 1;
    return succeededResult(request);
  };
  const server = unitServer({
    readiness: {
      liveReady: false,
      reason: 'disabled',
      enabledModes: ['fixture'],
      chromiumExecutable: '',
    },
    handlers: new Map([['github.session.produce', handler]]),
  });

  const missing = workerRequest(undefined);
  await server.handle({ jsonrpc: '2.0', id: 1, method: 'execute', params: missing });
  assert.equal(server.messages.pop().error.code, -32005);

  const unknown = workerRequest('unknown');
  await server.handle({ jsonrpc: '2.0', id: 2, method: 'execute', params: unknown });
  assert.equal(server.messages.pop().error.code, -32005);

  const live = workerRequest('live');
  await server.handle({ jsonrpc: '2.0', id: 3, method: 'execute', params: live });
  assert.equal(server.messages.pop().error.code, -32004);

  assert.equal(calls, 0);
  assert.equal(server.active.size, 0);
});

test('worker rejects fixture-only fields in live mode before acknowledgement', async () => {
  let calls = 0;
  const server = unitServer({
    readiness: {
      liveReady: true,
      reason: 'ready',
      enabledModes: ['fixture', 'live'],
      chromiumExecutable: '/fixture/chromium',
    },
    handlers: new Map([['github.session.produce', async (request) => {
      calls += 1;
      return succeededResult(request);
    }]]),
  });
  const request = workerRequest('live');
  request.config.fixture = { outcome: 'active' };

  await server.handle({ jsonrpc: '2.0', id: 1, method: 'execute', params: request });

  assert.equal(server.messages.pop().error.code, -32005);
  assert.equal(calls, 0);
  assert.equal(server.active.size, 0);
});

test('fixture execution never resolves live dependency factories', async () => {
  let handlerDependencies;
  const liveFactories = {};
  Object.defineProperty(liveFactories, 'github.session.produce', {
    enumerable: true,
    get() {
      throw new Error('live dependency factory was accessed');
    },
  });
  const server = unitServer({
    readiness: {
      liveReady: true,
      reason: 'ready',
      enabledModes: ['fixture', 'live'],
      chromiumExecutable: '/fixture/chromium',
    },
    liveFactories,
    handlers: new Map([['github.session.produce', async (request, dependencies) => {
      handlerDependencies = dependencies;
      return succeededResult(request);
    }]]),
  });
  const request = workerRequest('fixture');

  await server.handle({ jsonrpc: '2.0', id: 1, method: 'execute', params: request });
  await Promise.all([...server.tasks]);

  assert.equal(server.messages[0].result.accepted, true);
  assert.equal(server.messages[1].method, 'event');
  assert.equal(server.messages[1].params.message, 'fixture task started');
  assert.equal(server.messages[2].method, 'result');
  assert.deepEqual(Object.keys(handlerDependencies), ['signal']);
});

test('supported live execution resolves only its task dependency factory', async () => {
  let factoryCalls = 0;
  let handlerDependencies;
  const liveFactories = {
    'github.session.produce': () => {
      factoryCalls += 1;
      return { registerBrowser: 'fixture-live-adapter' };
    },
  };
  Object.defineProperty(liveFactories, 'github.session.verify', {
    enumerable: true,
    get() {
      throw new Error('unrelated live dependency factory was accessed');
    },
  });
  const server = unitServer({
    readiness: {
      liveReady: true,
      reason: 'ready',
      enabledModes: ['fixture', 'live'],
      chromiumExecutable: '/fixture/chromium',
    },
    liveFactories,
    handlers: new Map([['github.session.produce', async (request, dependencies) => {
      handlerDependencies = dependencies;
      return succeededResult(request);
    }]]),
  });
  const request = workerRequest('live');
  delete request.config.sessionId;

  await server.handle({ jsonrpc: '2.0', id: 1, method: 'execute', params: request });
  await Promise.all([...server.tasks]);

  assert.equal(factoryCalls, 1);
  assert.equal(handlerDependencies.registerBrowser, 'fixture-live-adapter');
  assert.equal(handlerDependencies.signal instanceof AbortSignal, true);
  assert.equal(server.messages[0].result.accepted, true);
  assert.equal(server.messages[1].params.message, 'live task started');
  assert.equal(server.messages[2].params.status, 'succeeded');
});

test('live production exposes challenge solving only with its dedicated runtime token', () => {
  const request = workerRequest('live');
  request.transientSecrets['github.broker.token'] = 'OTP_CAPABILITY_FIXTURE';
  const readiness = { chromiumExecutable: '/fixture/chromium' };
  const withoutChallenge = attemptDependencies(request, new AbortController().signal, {
    readiness,
    registerSecret: () => {},
  });
  assert.equal(typeof withoutChallenge.retrieveOTP, 'function');
  assert.equal(Object.hasOwn(withoutChallenge, 'solveChallenge'), false);

  request.transientSecrets['github.broker.challenge.token'] = 'CHALLENGE_CAPABILITY_FIXTURE';
  const withChallenge = attemptDependencies(request, new AbortController().signal, {
    readiness,
    registerSecret: () => {},
  });
  assert.equal(typeof withChallenge.solveChallenge, 'function');
});

test('worker converts unexpected handler text to a fixed fatal result', async () => {
  const marker = 'SENSITIVE_HANDLER_EXCEPTION_/private/path';
  const server = unitServer({
    readiness: {
      liveReady: false,
      reason: 'disabled',
      enabledModes: ['fixture'],
      chromiumExecutable: '',
    },
    handlers: new Map([['github.session.produce', async () => {
      throw new Error(marker);
    }]]),
  });

  await server.handle({
    jsonrpc: '2.0', id: 1, method: 'execute', params: workerRequest('fixture'),
  });
  await Promise.all([...server.tasks]);

  const result = server.messages[2].params;
  assert.equal(result.error.category, 'fatal');
  assert.equal(result.error.message, 'worker task failed unexpectedly');
  assert.equal(JSON.stringify(result).includes(marker), false);
});

function unitServer(options) {
  const server = new WorkerServer(new PassThrough(), new PassThrough(), new PassThrough(), options);
  server.initialized = true;
  server.messages = [];
  server.codec = { write: async (message) => { server.messages.push(message); } };
  return server;
}

function workerRequest(mode) {
  return {
    schemaVersion: 'v1',
    protocolVersion: 'keypool.worker/v1',
    jobId: 'job-runtime-mode',
    attemptId: `attempt-runtime-${mode || 'missing'}`,
    taskType: 'github.session.produce',
    deadline: new Date(Date.now() + 60_000).toISOString(),
    runDirectory: '/run/keypool/jobs/job-runtime-mode',
    config: {
      ...(mode === undefined ? {} : { mode }),
      sessionId: 'github-session-fixture',
    },
    transientSecrets: {},
    leases: [],
  };
}

function succeededResult(request) {
  return {
    schemaVersion: 'v1',
    jobId: request.jobId,
    attemptId: request.attemptId,
    status: 'succeeded',
    outputs: [],
    resourceUpdates: [],
    diagnostics: { summary: 'fixture completed', artifactRefs: [] },
    retry: { recommended: false },
  };
}
