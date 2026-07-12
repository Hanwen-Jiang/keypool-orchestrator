'use strict';

const { failed } = require('../task-result');

const ERROR_CATEGORIES = new Set([
  'transient_network',
  'stale_remote_config',
  'invalid_config',
  'unsupported_capability',
  'manual_required',
  'fatal',
]);

class AdapterError extends Error {
  constructor(options = {}) {
    if (!ERROR_CATEGORIES.has(options.category)) {
      throw new Error('adapter error category is unsupported');
    }
    if (typeof options.code !== 'string' || !/^[a-z][a-z0-9_]{1,63}$/.test(options.code)) {
      throw new Error('adapter error code is invalid');
    }
    if (typeof options.message !== 'string' || !options.message || options.message.length > 2048) {
      throw new Error('adapter error message is invalid');
    }
    super(options.message);
    this.name = 'AdapterError';
    this.code = options.code;
    this.category = options.category;
    if (options.retryable === true && options.category !== 'transient_network') {
      throw new Error('only transient adapter errors can be retryable');
    }
    if (
      options.resumeCheckpoint !== undefined
      && options.resumeCheckpoint !== ''
      && (!validCheckpoint(options.resumeCheckpoint)
        || !['manual_required', 'stale_remote_config'].includes(options.category))
    ) {
      throw new Error('adapter error checkpoint is invalid');
    }
    this.retryable = options.retryable === true;
    this.details = plainObject(options.details) ? { ...options.details } : {};
    this.resumeCheckpoint = validCheckpoint(options.resumeCheckpoint)
      ? options.resumeCheckpoint
      : '';
    this.resourceUpdates = Array.isArray(options.resourceUpdates)
      ? options.resourceUpdates.map((update) => ({ ...update }))
      : [];
    this.delayMs = Number.isInteger(options.delayMs) && options.delayMs >= 0
      ? options.delayMs
      : 0;
  }
}

class AdapterCancelledError extends Error {
  constructor() {
    super('adapter operation cancelled');
    this.name = 'AbortError';
    this.code = 'cancelled';
  }
}

function isAdapterError(error) {
  return error instanceof AdapterError;
}

function isCancellationError(error) {
  return error instanceof AdapterCancelledError
    || Boolean(error && error.code === 'cancelled' && error.name === 'AbortError');
}

function adapterFailure(request, error) {
  const typed = isAdapterError(error) ? error : new AdapterError({
    code: 'unexpected_failure',
    category: 'fatal',
    message: 'worker task failed unexpectedly',
  });
  return failed(
    request,
    typed.category,
    typed.message,
    { ...typed.details, code: typed.code },
    {
      recommended: typed.retryable,
      category: typed.category,
      ...(typed.delayMs > 0 ? { delayMs: typed.delayMs } : {}),
      ...(typed.resumeCheckpoint ? { resumeCheckpoint: typed.resumeCheckpoint } : {}),
    },
    { resourceUpdates: typed.resourceUpdates },
  );
}

function plainObject(value) {
  return Boolean(value && typeof value === 'object' && !Array.isArray(value));
}

function validCheckpoint(value) {
  return typeof value === 'string'
    && /^[A-Za-z0-9][A-Za-z0-9._-]{0,255}$/.test(value);
}

module.exports = {
  AdapterCancelledError,
  AdapterError,
  adapterFailure,
  isAdapterError,
  isCancellationError,
};
