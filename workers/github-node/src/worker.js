#!/usr/bin/env node
'use strict';

const { LineCodec } = require('./jsonrpc');
const { PROTOCOL, healthDetails, manifest } = require('./manifest');
const { attemptDependencies, validateRequestMode } = require('./runtime/dependencies');
const { evaluateLiveReadiness } = require('./runtime/readiness');
const { produceSession } = require('./github/register');
const { refreshSession } = require('./github/refresh');
const { verifySession } = require('./github/verify');
const { consumeOAuthSession } = require('./oauth/consume');
const { cancelled, failed } = require('./task-result');
const { adapterFailure, isCancellationError } = require('./github/errors');

const REDACTED = '[REDACTED]';

const DEFAULT_HANDLERS = new Map([
  ['github.session.produce', produceSession],
  ['github.session.verify', verifySession],
  ['github.session.refresh', refreshSession],
  ['site.oauth.consume', consumeOAuthSession],
]);

class WorkerServer {
  constructor(input, output, errorOutput, options = {}) {
    this.codec = new LineCodec(input, output);
    this.errorOutput = errorOutput;
    this.initialized = false;
    this.active = new Map();
    this.tasks = new Set();
    this.handlers = options.handlers || DEFAULT_HANDLERS;
    this.readiness = readinessSnapshot(options.readiness || evaluateLiveReadiness());
    this.workerManifest = deepFreeze(manifest(this.readiness));
    this.liveFactories = options.liveFactories;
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
          details: healthDetails(this.readiness),
        }));
      case 'capabilities':
        return this.withInitialization(message, () => {
          return this.reply(message.id, {
            capabilities: this.workerManifest.capabilities,
            taskSchemas: this.workerManifest.taskSchemas,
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
    return this.reply(message.id, { protocolVersion: PROTOCOL, manifest: this.workerManifest });
  }

  async accept(message) {
    const request = message.params;
    if (!validJobRequest(request)) return this.error(message.id, -32005, 'invalid job request');
    if (request.taskType !== 'hello.echo' && !this.handlers.has(request.taskType)) {
      return this.error(message.id, -32004, 'unsupported task type');
    }
    const modeError = validateRequestMode(request, this.workerManifest);
    if (modeError) return this.error(message.id, modeError.code, modeError.message);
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

    const task = this.executeTask(request, attempt)
      .catch(() => { this.errorOutput.write('github-node attempt output failed\n'); })
      .finally(() => this.tasks.delete(task));
    this.tasks.add(task);
  }

  executeTask(request, attempt) {
    if (request.taskType === 'hello.echo') return this.executeHello(request, attempt);
    return this.executeHandler(request, attempt);
  }

  async executeHandler(request, attempt) {
    const redactor = makeRedactor(request.transientSecrets);
    await this.notify('event', {
      schemaVersion: 'v1',
      jobId: request.jobId,
      attemptId: request.attemptId,
      sequence: 1,
      stage: `${request.taskType}.running`,
      timestamp: new Date().toISOString(),
      severity: 'info',
      message: `${request.config.mode} task started`,
      artifacts: [],
    });

    let result;
    try {
      const handler = this.handlers.get(request.taskType);
      const dependencies = attemptDependencies(request, attempt.controller.signal, {
        liveFactories: this.liveFactories,
        readiness: this.readiness,
        registerSecret: redactor.addSecret,
      });
      result = await handler(request, dependencies);
      if (attempt.controller.signal.aborted) result = cancelled(request);
      if (!validTaskResult(result, request)) {
        result = failed(request, 'fatal', 'worker task returned an invalid result');
      }
    } catch (error) {
      result = attempt.controller.signal.aborted || isCancellationError(error)
        ? cancelled(request)
        : adapterFailure(request, error);
    }

    clearTimeout(attempt.deadlineTimer);
    if (this.active.get(request.attemptId) === attempt) this.active.delete(request.attemptId);
    await this.notify('result', redactDocument(result, redactor));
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
      message: `${request.config.mode} task started`,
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
      && ['fixture', 'live'].includes(request.config.mode)
      && request.transientSecrets
      && typeof request.transientSecrets === 'object'
      && Array.isArray(request.leases)
  );
}

function readinessSnapshot(value) {
  return Object.freeze({
    liveReady: value.liveReady === true,
    reason: typeof value.reason === 'string' ? value.reason : 'unavailable',
    enabledModes: Object.freeze(value.liveReady === true ? ['fixture', 'live'] : ['fixture']),
    chromiumExecutable: value.liveReady === true && typeof value.chromiumExecutable === 'string'
      ? value.chromiumExecutable
      : '',
  });
}

function deepFreeze(value) {
  if (!value || typeof value !== 'object' || Object.isFrozen(value)) return value;
  for (const child of Object.values(value)) deepFreeze(child);
  return Object.freeze(value);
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
  const secrets = [];
  const addSecret = (value) => {
    if (typeof value !== 'string' || !value || secrets.includes(value)) return;
    secrets.push(value);
    secrets.sort((left, right) => right.length - left.length || left.localeCompare(right));
  };
  for (const value of Object.values(secretMap || {})) addSecret(value);
  const redactor = (value) => {
    let redacted = String(value);
    for (const secret of secrets) redacted = redacted.split(secret).join(REDACTED);
    return redacted;
  };
  redactor.addSecret = addSecret;
  return redactor;
}

function redactDocument(value, redactor) {
  if (typeof value === 'string') return redactor(value);
  if (Array.isArray(value)) return value.map((item) => redactDocument(item, redactor));
  if (!value || typeof value !== 'object') return value;
  return Object.fromEntries(
    Object.entries(value).map(([key, child]) => [key, redactDocument(child, redactor)]),
  );
}

function validTaskResult(result, request) {
  return Boolean(
    result
      && result.schemaVersion === 'v1'
      && result.jobId === request.jobId
      && result.attemptId === request.attemptId
      && ['succeeded', 'failed', 'cancelled', 'paused'].includes(result.status)
      && Array.isArray(result.outputs)
      && Array.isArray(result.resourceUpdates)
      && result.diagnostics
      && Array.isArray(result.diagnostics.artifactRefs)
      && result.retry
      && typeof result.retry.recommended === 'boolean'
  );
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

module.exports = {
  WorkerServer,
  makeRedactor,
  redactDocument,
  validJobRequest,
  validTaskResult,
  waitForDelay,
};
