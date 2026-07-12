'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const lifecycle = JSON.parse(fs.readFileSync(
  path.join(__dirname, '..', '..', '..', 'testdata', 'fixtures', 'github-node', 'github-lifecycle.json'),
  'utf8',
));

test('stdio worker advertises and executes fixture-backed GitHub session production', async () => {
  const worker = new WorkerProcess();
  worker.send(initializeRequest());
  const initialized = await worker.next();
  const names = initialized.result.manifest.capabilities.map((capability) => capability.name);
  for (const taskType of [
    'github.session.produce',
    'github.session.verify',
    'github.session.refresh',
    'site.oauth.consume',
  ]) {
    assert.equal(names.includes(taskType), true, taskType);
  }

  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-worker-produce-'));
  worker.send({
    jsonrpc: '2.0',
    id: 2,
    method: 'execute',
    params: {
      schemaVersion: 'v1',
      protocolVersion: 'keypool.worker/v1',
      jobId: 'job-worker-produce',
      attemptId: 'attempt-worker-produce',
      taskType: 'github.session.produce',
      deadline: new Date(Date.now() + 60_000).toISOString(),
      runDirectory,
      config: {
        mode: 'fixture',
        sessionId: 'github-session-worker',
        identity: {
          identityRef: 'identity-worker',
          emailSecret: 'fixture.identity.email',
          passwordSecret: 'fixture.identity.password',
        },
        fixture: lifecycle.registration.active,
      },
      transientSecrets: {
        'fixture.identity.email': 'fixture.worker@example.invalid',
        'fixture.identity.password': 'EXAMPLE_WORKER_PASSWORD',
      },
      leases: [],
    },
  });

  assert.equal((await worker.next()).result.accepted, true);
  assert.equal((await worker.next()).method, 'event');
  const result = await worker.next();
  assert.equal(result.method, 'result');
  assert.equal(result.params.status, 'succeeded');
  assert.equal(result.params.resourceUpdates[0].state, 'active');
  assert.equal(JSON.stringify(result).includes('EXAMPLE_WORKER_PASSWORD'), false);

  await worker.stop();
});

class WorkerProcess {
  constructor() {
    this.child = spawn(process.execPath, [path.join(__dirname, '..', 'src', 'worker.js')], {
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    this.lines = [];
    this.waiters = [];
    this.buffer = '';
    this.stderr = '';
    this.child.stdout.setEncoding('utf8');
    this.child.stdout.on('data', (chunk) => this.onData(chunk));
    this.child.stderr.setEncoding('utf8');
    this.child.stderr.on('data', (chunk) => { this.stderr += chunk; });
    this.exit = new Promise((resolve) => this.child.once('exit', (code, signal) => resolve({ code, signal })));
  }

  onData(chunk) {
    this.buffer += chunk;
    for (;;) {
      const newline = this.buffer.indexOf('\n');
      if (newline < 0) return;
      const line = this.buffer.slice(0, newline).replace(/\r$/, '');
      this.buffer = this.buffer.slice(newline + 1);
      if (!line) continue;
      const message = JSON.parse(line);
      const waiter = this.waiters.shift();
      if (waiter) waiter(message);
      else this.lines.push(message);
    }
  }

  send(message) {
    this.child.stdin.write(`${JSON.stringify(message)}\n`);
  }

  next() {
    if (this.lines.length) return Promise.resolve(this.lines.shift());
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`worker timeout; stderr=${this.stderr}`)), 2000);
      this.waiters.push((message) => {
        clearTimeout(timer);
        resolve(message);
      });
    });
  }

  async stop() {
    this.child.stdin.end();
    const outcome = await this.exit;
    assert.equal(outcome.code, 0, `worker exit=${JSON.stringify(outcome)} stderr=${this.stderr}`);
  }
}

function initializeRequest() {
  return {
    jsonrpc: '2.0',
    id: 1,
    method: 'initialize',
    params: {
      protocolVersions: ['keypool.worker/v1'],
      controller: { id: 'node-task-test', version: '0.1.0' },
      maxFrameBytes: 4194304,
    },
  };
}
