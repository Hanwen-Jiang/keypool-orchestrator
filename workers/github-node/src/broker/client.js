'use strict';

const net = require('node:net');
const path = require('node:path');
const { TextDecoder } = require('node:util');

const { AdapterCancelledError, AdapterError } = require('../github/errors');

const BROKER_MAX_FRAME_BYTES = 16 * 1024;
const BROKER_MAX_WAIT_MS = 2 * 60 * 1000;
const BROKER_SOCKET_RELATIVE = 'broker/capability.sock';
const BROKER_TOKEN_INPUT = ['github', 'broker', 'token'].join('.');
const PURPOSES = new Set(['github-signup', 'github-device-verification']);

const PROVIDER_FAILURES = Object.freeze({
  provider_timeout: {
    category: 'transient_network',
    code: 'otp_provider_timeout',
    message: 'OTP provider is temporarily unavailable',
    retryable: true,
  },
  provider_unavailable: {
    category: 'transient_network',
    code: 'otp_provider_unavailable',
    message: 'OTP provider is temporarily unavailable',
    retryable: true,
  },
  stale_config: {
    category: 'stale_remote_config',
    code: 'otp_provider_stale_config',
    message: 'OTP provider configuration is stale',
  },
  invalid_request: {
    category: 'invalid_config',
    code: 'otp_provider_invalid_request',
    message: 'OTP provider rejected the request',
  },
  unsupported: {
    category: 'unsupported_capability',
    code: 'otp_provider_unsupported',
    message: 'OTP provider does not support the requested operation',
  },
  manual_action_required: {
    category: 'manual_required',
    code: 'otp_provider_manual_required',
    message: 'OTP provider requires manual action',
  },
  provider_failed: {
    category: 'fatal',
    code: 'otp_provider_failed',
    message: 'OTP provider failed',
  },
});

async function pollOTP(input = {}) {
  const prepared = prepareRequest(input);
  const response = await exchange(prepared, input);
  if (response.ok) {
    if (typeof input.registerSecret === 'function') input.registerSecret(response.code);
    return response.code;
  }
  const mapped = PROVIDER_FAILURES[response.error.reasonCode];
  if (!mapped || mapped.category !== response.error.category) throw protocolError();
  throw new AdapterError(mapped);
}

function prepareRequest(input) {
  if (
    typeof input.runDirectory !== 'string'
    || !path.isAbsolute(input.runDirectory)
    || typeof input.capabilityToken !== 'string'
    || !input.capabilityToken
    || typeof input.identityRef !== 'string'
    || !/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(input.identityRef)
    || !PURPOSES.has(input.purpose)
  ) {
    throw inputError();
  }
  const deadline = Date.parse(input.deadline);
  if (!Number.isFinite(deadline) || deadline <= Date.now()) throw inputError();
  if (
    input.signal !== undefined
    && (!input.signal || typeof input.signal.addEventListener !== 'function')
  ) {
    throw inputError();
  }
  const socketPath = path.join(input.runDirectory, BROKER_SOCKET_RELATIVE);
  const relative = path.relative(input.runDirectory, socketPath);
  if (!relative || relative.startsWith('..') || path.isAbsolute(relative)) throw inputError();
  const request = {
    schemaVersion: 'v1',
    operation: 'mail.otp.poll',
    capabilityToken: input.capabilityToken,
    identityRef: input.identityRef,
    purpose: input.purpose,
  };
  const frame = Buffer.from(`${JSON.stringify(request)}\n`, 'utf8');
  if (frame.length - 1 > BROKER_MAX_FRAME_BYTES) throw inputError();
  return { deadline, frame, socketPath };
}

function exchange(prepared, input) {
  return new Promise((resolve, reject) => {
    let socket;
    let buffer = Buffer.alloc(0);
    let settled = false;
    const remaining = Math.min(BROKER_MAX_WAIT_MS, prepared.deadline - Date.now());
    if (remaining <= 0) {
      reject(timeoutError());
      return;
    }

    const finish = (error, value) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (input.signal) input.signal.removeEventListener('abort', onAbort);
      if (socket && typeof socket.destroy === 'function') {
        try {
          socket.destroy();
        } catch (_) {
          // The terminal protocol result is already fixed; cleanup is best effort.
        }
      }
      if (error) reject(error);
      else resolve(value);
    };
    const onAbort = () => finish(cancelledError());
    const timer = setTimeout(() => finish(timeoutError()), remaining);
    if (input.signal && input.signal.aborted) {
      finish(cancelledError());
      return;
    }
    if (input.signal) input.signal.addEventListener('abort', onAbort, { once: true });

    try {
      const connect = input.connect || ((socketPath) => net.createConnection({ path: socketPath }));
      socket = connect(prepared.socketPath);
      if (
        !socket
        || typeof socket.once !== 'function'
        || typeof socket.on !== 'function'
        || typeof socket.write !== 'function'
        || typeof socket.destroy !== 'function'
      ) {
        finish(transportError());
        return;
      }
    } catch (_) {
      finish(transportError());
      return;
    }
    socket.once('connect', () => {
      try {
        socket.write(prepared.frame);
      } catch (_) {
        finish(transportError());
      }
    });
    socket.on('data', (chunk) => {
      if (settled) return;
      buffer = Buffer.concat([buffer, chunk]);
      const newline = buffer.indexOf(0x0a);
      if (newline < 0) {
        if (buffer.length > BROKER_MAX_FRAME_BYTES) finish(protocolError());
        return;
      }
      if (newline > BROKER_MAX_FRAME_BYTES || buffer.length !== newline + 1) {
        finish(protocolError());
        return;
      }
      let document;
      try {
        const decoder = new TextDecoder('utf-8', { fatal: true });
        document = JSON.parse(decoder.decode(buffer.subarray(0, newline)));
      } catch (_) {
        finish(protocolError());
        return;
      }
      if (!validResponse(document)) {
        finish(protocolError());
        return;
      }
      finish(null, document);
    });
    socket.once('error', () => finish(transportError()));
    socket.once('end', () => {
      if (!settled) finish(buffer.length === 0 ? protocolError() : protocolError());
    });
    socket.once('close', () => {
      if (!settled) finish(buffer.length === 0 ? transportError() : protocolError());
    });
  });
}

function validResponse(value) {
  if (!plainObject(value) || value.schemaVersion !== 'v1' || typeof value.ok !== 'boolean') {
    return false;
  }
  if (value.ok) {
    return exactKeys(value, ['schemaVersion', 'ok', 'code'])
      && typeof value.code === 'string'
      && value.code.length > 0
      && value.code.length <= 256;
  }
  return exactKeys(value, ['schemaVersion', 'ok', 'error'])
    && plainObject(value.error)
    && exactKeys(value.error, ['category', 'reasonCode'])
    && typeof value.error.category === 'string'
    && typeof value.error.reasonCode === 'string';
}

function exactKeys(value, expected) {
  const actual = Object.keys(value).sort();
  const wanted = [...expected].sort();
  return actual.length === wanted.length && actual.every((key, index) => key === wanted[index]);
}

function plainObject(value) {
  return Boolean(value && typeof value === 'object' && !Array.isArray(value));
}

function inputError() {
  return new AdapterError({
    code: 'otp_broker_input',
    category: 'invalid_config',
    message: 'OTP broker input is invalid',
  });
}

function protocolError() {
  return new AdapterError({
    code: 'otp_broker_protocol',
    category: 'fatal',
    message: 'OTP broker returned an invalid response',
  });
}

function transportError() {
  return new AdapterError({
    code: 'otp_broker_transport',
    category: 'transient_network',
    message: 'OTP broker is temporarily unavailable',
    retryable: true,
  });
}

function timeoutError() {
  return new AdapterError({
    code: 'otp_broker_timeout',
    category: 'transient_network',
    message: 'OTP broker timed out',
    retryable: true,
  });
}

function cancelledError() {
  return new AdapterCancelledError();
}

module.exports = {
  BROKER_MAX_FRAME_BYTES,
  BROKER_SOCKET_RELATIVE,
  BROKER_TOKEN_INPUT,
  pollOTP,
};
