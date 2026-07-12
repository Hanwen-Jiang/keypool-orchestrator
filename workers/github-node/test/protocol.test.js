'use strict';

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const path = require('node:path');
const test = require('node:test');

const PROTOCOL = 'keypool.worker/v1';

class WorkerProcess {
  constructor() {
    this.child = spawn(process.execPath, [path.join(__dirname, '..', 'src', 'worker.js')], {
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    this.buffer = '';
    this.messages = [];
    this.waiters = [];
    this.stderr = '';
    this.exit = new Promise((resolve) => {
      this.child.once('exit', (code, signal) => {
        const outcome = { code, signal, stderr: this.stderr };
        for (const waiter of this.waiters.splice(0)) {
          clearTimeout(waiter.timer);
          waiter.reject(new Error(`worker exited before message: ${JSON.stringify(outcome)}`));
        }
        resolve(outcome);
      });
    });
    this.child.stdout.setEncoding('utf8');
    this.child.stdout.on('data', (chunk) => this.onData(chunk));
    this.child.stderr.setEncoding('utf8');
    this.child.stderr.on('data', (chunk) => { this.stderr += chunk; });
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
      if (waiter) {
        clearTimeout(waiter.timer);
        waiter.resolve(message);
      } else {
        this.messages.push(message);
      }
    }
  }

  send(message) {
    this.child.stdin.write(`${JSON.stringify(message)}\n`);
  }

  nextMessage() {
    if (this.messages.length > 0) return Promise.resolve(this.messages.shift());
    return new Promise((resolve, reject) => {
      const waiter = { resolve, reject, timer: null };
      waiter.timer = setTimeout(() => {
        const index = this.waiters.indexOf(waiter);
        if (index >= 0) this.waiters.splice(index, 1);
        reject(new Error(`timed out waiting for worker message; stderr=${this.stderr}`));
      }, 1500);
      this.waiters.push(waiter);
    });
  }

  async stop() {
    this.child.stdin.end();
    const outcome = await this.exit;
    assert.equal(outcome.code, 0, `worker exit: ${JSON.stringify(outcome)}`);
  }
}

function initializeRequest(id = 1) {
  return {
    jsonrpc: '2.0',
    id,
    method: 'initialize',
    params: {
      protocolVersions: [PROTOCOL],
      controller: { id: 'node-test', version: '0.1.0' },
      maxFrameBytes: 4194304,
    },
  };
}

function jobRequest({ jobId, attemptId, delayMs = 0, secret = '' }) {
  return {
    schemaVersion: 'v1',
    protocolVersion: PROTOCOL,
    jobId,
    attemptId,
    taskType: 'hello.echo',
    deadline: new Date(Date.now() + 60_000).toISOString(),
    runDirectory: `/run/keypool/jobs/${jobId}`,
    config: { mode: 'fixture', message: `visible ${secret}`, delayMs },
    transientSecrets: secret ? { fixture: secret } : {},
    leases: [],
  };
}

test('node worker negotiates and emits ordered redacted execution messages', async () => {
  const worker = new WorkerProcess();
  worker.send({ jsonrpc: '2.0', id: 1, method: 'health', params: {} });
  const preInit = await worker.nextMessage();
  assert.equal(preInit.error.code, -32002);

  worker.send(initializeRequest(2));
  const initialized = await worker.nextMessage();
  assert.equal(initialized.result.protocolVersion, PROTOCOL);
  assert.equal(initialized.result.manifest.workerId, 'github-node');

  worker.send({ jsonrpc: '2.0', id: 3, method: 'health', params: {} });
  assert.equal((await worker.nextMessage()).result.status, 'healthy');
  worker.send({ jsonrpc: '2.0', id: 4, method: 'capabilities', params: {} });
  assert.equal((await worker.nextMessage()).result.capabilities[0].name, 'hello.echo');

  const secret = 'CONTRACT_NODE_SECRET_VALUE';
  worker.send({
    jsonrpc: '2.0',
    id: 5,
    method: 'execute',
    params: jobRequest({ jobId: 'job-node-001', attemptId: 'attempt-node-001', secret }),
  });
  const ack = await worker.nextMessage();
  const event = await worker.nextMessage();
  const result = await worker.nextMessage();
  assert.equal(ack.id, 5);
  assert.equal(ack.result.accepted, true);
  assert.equal(event.method, 'event');
  assert.equal(event.params.sequence, 1);
  assert.equal(result.method, 'result');
  assert.equal(result.params.status, 'succeeded');
  assert.equal(result.params.outputs[0].message, 'visible [REDACTED]');
  assert.equal(JSON.stringify([event, result]).includes(secret), false);

  await worker.stop();
  assert.equal(worker.stderr.includes(secret), false);
});

test('node worker processes cancel while an execution is active', async () => {
  const worker = new WorkerProcess();
  worker.send(initializeRequest());
  await worker.nextMessage();
  worker.send({
    jsonrpc: '2.0',
    id: 2,
    method: 'execute',
    params: jobRequest({ jobId: 'job-node-cancel', attemptId: 'attempt-node-cancel', delayMs: 500 }),
  });
  assert.equal((await worker.nextMessage()).result.accepted, true);
  assert.equal((await worker.nextMessage()).method, 'event');
  worker.send({
    jsonrpc: '2.0',
    id: 3,
    method: 'cancel',
    params: { attemptId: 'attempt-node-cancel', reason: 'fixture cancellation' },
  });
  const cancel = await worker.nextMessage();
  const result = await worker.nextMessage();
  assert.equal(cancel.id, 3);
  assert.equal(cancel.result.accepted, true);
  assert.equal(result.method, 'result');
  assert.equal(result.params.status, 'cancelled');

  await worker.stop();
});
