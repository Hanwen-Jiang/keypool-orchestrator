#!/usr/bin/env node
'use strict';

const { LineCodec } = require('./jsonrpc');
const { PROTOCOL, manifest } = require('./manifest');

const REDACTED = '[REDACTED]';

class WorkerServer {
  constructor(input, output, errorOutput) {
    this.codec = new LineCodec(input, output);
    this.errorOutput = errorOutput;
    this.initialized = false;
    this.active = new Map();
    this.tasks = new Set();
  }

  async run() {
    for await (const message of this.codec.messages()) {
      if (!Object.prototype.hasOwnProperty.call(message, 'id') || !message.method) {
        throw new Error('worker received a non-request JSON-RPC message');
      }
      await this.handle(message);
    }
    for (const attempt of this.active.values()) attempt.controller.abort();
    await Promise.allSettled([...this.tasks]);
  }

  async handle(message) {
    switch (message.method) {
      case 'initialize':
        return this.initialize(message);
      case 'health':
        return this.withInitialization(message, () => this.reply(message.id, {
          status: 'healthy',
          checkedAt: new Date().toISOString(),
          details: { mode: 'fixture' },
        }));
      case 'capabilities':
        return this.withInitialization(message, () => {
          const current = manifest();
          return this.reply(message.id, {
            capabilities: current.capabilities,
            taskSchemas: current.taskSchemas,
          });
        });
      case 'execute':
        return this.withInitialization(message, () => this.accept(message));
      case 'cancel':
        return this.withInitialization(message, () => this.cancel(message));
      default:
        return this.error(message.id, -32601, 'method not found');
    }
  }

  async withInitialization(message, action) {
    if (!this.initialized) return this.error(message.id, -32002, 'initialize required');
    return action();
  }

  async initialize(message) {
    const versions = message.params && message.params.protocolVersions;
    if (!Array.isArray(versions) || !versions.includes(PROTOCOL)) {
      return this.error(message.id, -32001, 'incompatible protocol');
    }
    this.initialized = true;
    return this.reply(message.id, { protocolVersion: PROTOCOL, manifest: manifest() });
  }

  async accept(message) {
    const request = message.params;
    if (!validJobRequest(request)) return this.error(message.id, -32005, 'invalid job request');
    if (request.taskType !== 'hello.echo') return this.error(message.id, -32004, 'unsupported task type');
    if (this.active.has(request.attemptId)) return this.error(message.id, -32003, 'duplicate active attempt');

    const controller = new AbortController();
    const deadlineDelay = Math.max(0, Date.parse(request.deadline) - Date.now());
    const deadlineTimer = setTimeout(() => controller.abort(), deadlineDelay);
    const attempt = { controller, deadlineTimer };
    this.active.set(request.attemptId, attempt);
    try {
      await this.reply(message.id, { accepted: true });
    } catch (error) {
      clearTimeout(deadlineTimer);
      this.active.delete(request.attemptId);
      controller.abort();
      throw error;
    }

    const task = this.executeHello(request, attempt)
      .catch(() => { this.errorOutput.write('github-node attempt output failed\n'); })
      .finally(() => this.tasks.delete(task));
    this.tasks.add(task);
  }

  async cancel(message) {
    const attemptId = message.params && message.params.attemptId;
    if (typeof attemptId !== 'string' || !attemptId) {
      return this.error(message.id, -32602, 'invalid cancel params');
    }
    const attempt = this.active.get(attemptId);
    await this.reply(message.id, { accepted: Boolean(attempt) });
    if (attempt) attempt.controller.abort();
  }

  async executeHello(request, attempt) {
    const redactor = makeRedactor(request.transientSecrets);
    await this.notify('event', {
      schemaVersion: 'v1',
      jobId: request.jobId,
      attemptId: request.attemptId,
      sequence: 1,
      stage: 'hello.running',
      timestamp: new Date().toISOString(),
      severity: 'info',
      message: 'fixture task started',
      artifacts: [],
    });

    const delayMs = positiveNumber(request.config && request.config.delayMs);
    const completed = await waitForDelay(delayMs, attempt.controller.signal);
    const status = completed ? 'succeeded' : 'cancelled';
    clearTimeout(attempt.deadlineTimer);
    if (this.active.get(request.attemptId) === attempt) this.active.delete(request.attemptId);

    const message = typeof request.config.message === 'string' ? request.config.message : '';
    await this.notify('result', {
      schemaVersion: 'v1',
      jobId: request.jobId,
      attemptId: request.attemptId,
      status,
      outputs: [{ kind: 'hello', message: redactor(message) }],
      resourceUpdates: [],
      diagnostics: {
        summary: completed ? 'fixture task completed' : 'fixture task cancelled',
        artifactRefs: [],
      },
      retry: { recommended: false },
    });
  }

  reply(id, result) {
    return this.codec.write({ jsonrpc: '2.0', id, result });
  }

  error(id, code, message) {
    return this.codec.write({ jsonrpc: '2.0', id, error: { code, message } });
  }

  notify(method, params) {
    return this.codec.write({ jsonrpc: '2.0', method, params });
  }
}

function validJobRequest(request) {
  return Boolean(
    request
      && request.schemaVersion === 'v1'
      && request.protocolVersion === PROTOCOL
      && typeof request.jobId === 'string'
      && request.jobId
      && typeof request.attemptId === 'string'
      && request.attemptId
      && typeof request.taskType === 'string'
      && Number.isFinite(Date.parse(request.deadline))
      && Date.parse(request.deadline) > Date.now()
      && typeof request.runDirectory === 'string'
      && request.runDirectory
      && request.config
      && typeof request.config === 'object'
      && request.transientSecrets
      && typeof request.transientSecrets === 'object'
      && Array.isArray(request.leases)
  );
}

function positiveNumber(value) {
  return typeof value === 'number' && Number.isFinite(value) && value > 0 ? value : 0;
}

function waitForDelay(delayMs, signal) {
  if (signal.aborted) return Promise.resolve(false);
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve(true);
    }, delayMs);
    const onAbort = () => {
      clearTimeout(timer);
      resolve(false);
    };
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

function makeRedactor(secretMap) {
  const secrets = [...new Set(Object.values(secretMap || {}).filter((value) => typeof value === 'string' && value))]
    .sort((left, right) => right.length - left.length || left.localeCompare(right));
  return (value) => {
    let redacted = String(value);
    for (const secret of secrets) redacted = redacted.split(secret).join(REDACTED);
    return redacted;
  };
}

async function main() {
  const server = new WorkerServer(process.stdin, process.stdout, process.stderr);
  await server.run();
}

if (require.main === module) {
  main().catch((error) => {
    process.stderr.write(`github-node worker stopped: ${error.message}\n`);
    process.exitCode = 1;
  });
}

module.exports = { WorkerServer, makeRedactor, validJobRequest, waitForDelay };
