'use strict';

const PROTOCOL = 'keypool.worker/v1';

function manifest() {
  return {
    schemaVersion: 'v1',
    workerId: 'github-node',
    workerVersion: '0.1.0',
    protocolVersions: [PROTOCOL],
    capabilities: [
      { name: 'hello.echo', version: 'v1', modes: ['fixture'] },
    ],
    taskSchemas: {
      'hello.echo': {
        request: 'https://schemas.keypool-orchestrator.invalid/tasks/hello-echo-request.json',
        result: 'https://schemas.keypool-orchestrator.invalid/tasks/hello-echo-result.json',
      },
    },
    health: {
      summary: 'fixture worker ready',
      dependencies: [],
    },
  };
}

module.exports = { PROTOCOL, manifest };
