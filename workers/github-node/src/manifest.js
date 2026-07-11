'use strict';

const PROTOCOL = 'keypool.worker/v1';

function manifest() {
  return {
    schemaVersion: 'v1',
    workerId: 'github-node',
    workerVersion: '0.2.0',
    protocolVersions: [PROTOCOL],
    capabilities: [
      { name: 'hello.echo', version: 'v1', modes: ['fixture'] },
      { name: 'github.session.produce', version: 'v1', modes: ['fixture'] },
      { name: 'github.session.verify', version: 'v1', modes: ['fixture'] },
      { name: 'github.session.refresh', version: 'v1', modes: ['fixture'] },
      { name: 'site.oauth.consume', version: 'v1', modes: ['fixture'] },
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
      summary: 'fixture-backed GitHub worker ready',
      dependencies: ['node>=20'],
    },
  };
}

function taskSchema(name) {
  return {
    request: `https://schemas.keypool-orchestrator.invalid/tasks/${name}-request.json`,
    result: `https://schemas.keypool-orchestrator.invalid/tasks/${name}-result.json`,
  };
}

module.exports = { PROTOCOL, manifest };
