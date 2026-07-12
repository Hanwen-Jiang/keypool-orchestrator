'use strict';

const PROTOCOL = 'keypool.worker/v1';

const LIVE_GITHUB_TASKS = new Set([
  'github.session.produce',
  'github.session.verify',
  'github.session.refresh',
  'site.oauth.consume',
]);

function manifest(readiness = fixtureReadiness()) {
  const capability = (name) => ({
    name,
    version: 'v1',
    modes: readiness.liveReady && LIVE_GITHUB_TASKS.has(name)
      ? ['fixture', 'live']
      : ['fixture'],
  });
  return {
    schemaVersion: 'v1',
    workerId: 'github-node',
    workerVersion: '0.4.0',
    protocolVersions: [PROTOCOL],
    capabilities: [
      capability('hello.echo'),
      capability('github.session.produce'),
      capability('github.session.verify'),
      capability('github.session.refresh'),
      capability('site.oauth.consume'),
    ],
    taskSchemas: {
      'hello.echo': {
        request: 'https://schemas.keypool-orchestrator.invalid/tasks/hello-echo-request.json',
        result: 'https://schemas.keypool-orchestrator.invalid/tasks/hello-echo-result.json',
      },
      'github.session.produce': taskSchema('github-session-produce'),
      'github.session.verify': taskSchema('github-session-verify'),
      'github.session.refresh': taskSchema('github-session-refresh'),
      'site.oauth.consume': taskSchema('site-oauth-consume'),
    },
    artifactTypes: ['github-session-storage', 'upstream-key-secret'],
    health: {
      summary: readiness.liveReady
        ? 'GitHub worker fixture and live modes ready'
        : 'GitHub worker fixture mode ready',
      dependencies: ['node>=20'],
    },
  };
}

function healthDetails(readiness) {
  return {
    enabledModes: [...readiness.enabledModes],
    browserReadiness: readiness.reason,
  };
}

function fixtureReadiness() {
  return {
    liveReady: false,
    reason: 'disabled',
    enabledModes: ['fixture'],
    chromiumExecutable: '',
  };
}

function taskSchema(name) {
  return {
    request: `https://schemas.keypool-orchestrator.invalid/tasks/${name}-request.json`,
    result: `https://schemas.keypool-orchestrator.invalid/tasks/${name}-result.json`,
  };
}

module.exports = { PROTOCOL, healthDetails, manifest };
