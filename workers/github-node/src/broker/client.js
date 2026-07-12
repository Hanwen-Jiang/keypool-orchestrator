'use strict';

const net = require('node:net');
const path = require('node:path');
const { TextDecoder } = require('node:util');

const { AdapterCancelledError, AdapterError } = require('../github/errors');

const BROKER_MAX_FRAME_BYTES = 16 * 1024;
const BROKER_MAX_WAIT_MS = 2 * 60 * 1000;
const BROKER_SOCKET_RELATIVE = 'broker/capability.sock';
const BROKER_TOKEN_INPUT = ['github', 'broker', 'token'].join('.');
const CHALLENGE_BROKER_TOKEN_INPUT = ['github', 'broker', 'challenge', 'token'].join('.');
const PURPOSES = new Set(['github-signup', 'github-device-verification']);
const MAX_CHALLENGE_URL_BYTES = 2048;
const MAX_CHALLENGE_SITE_KEY_BYTES = 1024;
const MAX_CHALLENGE_METADATA_ENTRIES = 16;
const MAX_CHALLENGE_METADATA_KEY_BYTES = 64;
const MAX_CHALLENGE_METADATA_VALUE_BYTES = 2048;
const MAX_CHALLENGE_METADATA_BYTES = 8 * 1024;
const MAX_CHALLENGE_SECRET_BYTES = 8 * 1024;
const MAX_CHALLENGE_FIELD_VALUE_BYTES = 4096;
const MAX_CHALLENGE_COORDINATES = 32;
const MAX_CHALLENGE_DIMENSION = 10_000;

const CHALLENGE_TYPES = new Map([
  ['turnstile', {
    solution: 'token', siteKey: true, bounds: false,
    metadata: new Set(['action', 'cData', 'chlPageData']),
  }],
  ['hcaptcha', {
    solution: 'token', siteKey: true, bounds: false,
    metadata: new Set(['rqdata']),
  }],
  ['funcaptcha', {
    solution: 'token', siteKey: true, bounds: false,
    metadata: new Set(['surl', 'blob']),
  }],
  ['tencent', {
    solution: 'fields', siteKey: true, bounds: false, metadata: new Set(),
  }],
  ['gocaptcha-coordinates', {
    solution: 'coordinates', siteKey: true, bounds: true,
    metadata: new Set(['imageRef', 'prompt']),
  }],
  ['slide', {
    solution: 'coordinates', siteKey: false, bounds: true,
    metadata: new Set(['imageRef', 'thumbRef', 'thumbY']),
  }],
]);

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

const CHALLENGE_PROVIDER_FAILURES = Object.freeze({
  provider_timeout: {
    category: 'transient_network',
    code: 'challenge_provider_timeout',
    message: 'Challenge provider is temporarily unavailable',
    retryable: true,
  },
  provider_unavailable: {
    category: 'transient_network',
    code: 'challenge_provider_unavailable',
    message: 'Challenge provider is temporarily unavailable',
    retryable: true,
  },
  stale_config: {
    category: 'stale_remote_config',
    code: 'challenge_provider_stale_config',
    message: 'Challenge provider configuration is stale',
  },
  invalid_request: {
    category: 'invalid_config',
    code: 'challenge_provider_invalid_request',
    message: 'Challenge provider rejected the request',
  },
  unsupported: {
    category: 'unsupported_capability',
    code: 'challenge_provider_unsupported',
    message: 'Challenge provider does not support the requested operation',
  },
  manual_action_required: {
    category: 'manual_required',
    code: 'challenge_provider_manual_required',
    message: 'Challenge provider requires manual action',
  },
  provider_failed: {
    category: 'fatal',
    code: 'challenge_provider_failed',
    message: 'Challenge provider failed',
  },
});

async function pollOTP(input = {}) {
  const prepared = prepareOTPRequest(input);
  const response = await exchange(prepared, input);
  if (response.ok) {
    if (typeof input.registerSecret === 'function') input.registerSecret(response.code);
    return response.code;
  }
  const mapped = PROVIDER_FAILURES[response.error.reasonCode];
  if (!mapped || mapped.category !== response.error.category) throw protocolError();
  throw new AdapterError(mapped);
}

async function solveChallenge(input = {}) {
  const prepared = prepareChallengeRequest(input);
  const response = await exchange(prepared, input);
  if (!response.ok) {
    const mapped = CHALLENGE_PROVIDER_FAILURES[response.error.reasonCode];
    if (!mapped || mapped.category !== response.error.category) throw protocolError('challenge');
    throw new AdapterError(mapped);
  }
  const solution = response.solution;
  if (typeof input.registerSecret === 'function') {
    if (solution.kind === 'token') input.registerSecret(solution.token);
    if (solution.kind === 'fields') {
      for (const value of Object.values(solution.fields)) input.registerSecret(value);
    }
  }
  if (solution.kind === 'fields') {
    return { kind: solution.kind, fields: { ...solution.fields } };
  }
  if (solution.kind === 'coordinates') {
    return {
      kind: solution.kind,
      coordinates: solution.coordinates.map(({ x, y }) => ({ x, y })),
    };
  }
  return { kind: solution.kind, token: solution.token };
}

function prepareOTPRequest(input) {
  return prepareRequest(input, {
    scope: 'otp',
    operation: 'mail.otp.poll',
    extra: {},
    validateResponse: validOTPResponse,
  });
}

function prepareChallengeRequest(input) {
  let challenge;
  try {
    challenge = normalizeChallenge(input.challenge);
  } catch (_) {
    throw inputError('challenge');
  }
  return prepareRequest(input, {
    scope: 'challenge',
    operation: 'challenge.solve',
    extra: { challenge },
    validateResponse: (value) => validChallengeResponse(value, challenge),
  });
}

function prepareRequest(input, options) {
  if (
    typeof input.runDirectory !== 'string'
    || !path.isAbsolute(input.runDirectory)
    || typeof input.capabilityToken !== 'string'
    || !input.capabilityToken
    || typeof input.identityRef !== 'string'
    || !/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(input.identityRef)
    || !PURPOSES.has(input.purpose)
  ) {
    throw inputError(options.scope);
  }
  const deadline = Date.parse(input.deadline);
  if (!Number.isFinite(deadline) || deadline <= Date.now()) throw inputError(options.scope);
  if (
    input.signal !== undefined
    && (!input.signal || typeof input.signal.addEventListener !== 'function')
  ) {
    throw inputError(options.scope);
  }
  const socketPath = path.join(input.runDirectory, BROKER_SOCKET_RELATIVE);
  const relative = path.relative(input.runDirectory, socketPath);
  if (!relative || relative.startsWith('..') || path.isAbsolute(relative)) {
    throw inputError(options.scope);
  }
  const request = {
    schemaVersion: 'v1',
    operation: options.operation,
    capabilityToken: input.capabilityToken,
    identityRef: input.identityRef,
    purpose: input.purpose,
    ...options.extra,
  };
  const frame = Buffer.from(`${JSON.stringify(request)}\n`, 'utf8');
  if (frame.length - 1 > BROKER_MAX_FRAME_BYTES) throw inputError(options.scope);
  return {
    deadline,
    frame,
    socketPath,
    scope: options.scope,
    validateResponse: options.validateResponse,
  };
}

function exchange(prepared, input) {
  return new Promise((resolve, reject) => {
    let socket;
    let buffer = Buffer.alloc(0);
    let settled = false;
    const remaining = Math.min(BROKER_MAX_WAIT_MS, prepared.deadline - Date.now());
    if (remaining <= 0) {
      reject(timeoutError(prepared.scope));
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
    const timer = setTimeout(() => finish(timeoutError(prepared.scope)), remaining);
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
        finish(transportError(prepared.scope));
        return;
      }
    } catch (_) {
      finish(transportError(prepared.scope));
      return;
    }
    socket.once('connect', () => {
      try {
        socket.write(prepared.frame);
      } catch (_) {
        finish(transportError(prepared.scope));
      }
    });
    socket.on('data', (chunk) => {
      if (settled) return;
      buffer = Buffer.concat([buffer, chunk]);
      const newline = buffer.indexOf(0x0a);
      if (newline < 0) {
        if (buffer.length > BROKER_MAX_FRAME_BYTES) finish(protocolError(prepared.scope));
        return;
      }
      if (newline > BROKER_MAX_FRAME_BYTES || buffer.length !== newline + 1) {
        finish(protocolError(prepared.scope));
        return;
      }
      let document;
      try {
        const decoder = new TextDecoder('utf-8', { fatal: true });
        document = parseStrictJSON(decoder.decode(buffer.subarray(0, newline)));
      } catch (_) {
        finish(protocolError(prepared.scope));
        return;
      }
      if (!prepared.validateResponse(document)) {
        finish(protocolError(prepared.scope));
        return;
      }
      finish(null, document);
    });
    socket.once('error', () => finish(transportError(prepared.scope)));
    socket.once('end', () => {
      if (!settled) finish(protocolError(prepared.scope));
    });
    socket.once('close', () => {
      if (!settled) {
        finish(buffer.length === 0
          ? transportError(prepared.scope)
          : protocolError(prepared.scope));
      }
    });
  });
}

function validOTPResponse(value) {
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
    && validFailureResponse(value.error);
}

function validChallengeResponse(value, challenge) {
  if (!plainObject(value) || value.schemaVersion !== 'v1' || typeof value.ok !== 'boolean') {
    return false;
  }
  if (!value.ok) {
    return exactKeys(value, ['schemaVersion', 'ok', 'error'])
      && validFailureResponse(value.error);
  }
  return exactKeys(value, ['schemaVersion', 'ok', 'solution'])
    && validChallengeSolution(value.solution, challenge);
}

function validFailureResponse(value) {
  return plainObject(value)
    && exactKeys(value, ['category', 'reasonCode'])
    && typeof value.category === 'string'
    && typeof value.reasonCode === 'string';
}

function normalizeChallenge(value) {
  if (!plainObject(value)) throw new Error('invalid challenge');
  const required = ['schemaVersion', 'type', 'websiteURL'];
  const allowed = [...required, 'siteKey', 'metadata', 'bounds'];
  if (!allowedKeys(value, required, allowed) || value.schemaVersion !== 'v1') {
    throw new Error('invalid challenge');
  }
  const type = CHALLENGE_TYPES.get(value.type);
  if (!type || !validURL(value.websiteURL)) throw new Error('invalid challenge');
  const hasSiteKey = Object.hasOwn(value, 'siteKey');
  if (type.siteKey !== hasSiteKey && type.siteKey) throw new Error('invalid challenge');
  if (
    hasSiteKey
    && !validBoundedText(value.siteKey, MAX_CHALLENGE_SITE_KEY_BYTES)
  ) {
    throw new Error('invalid challenge');
  }
  const hasBounds = Object.hasOwn(value, 'bounds');
  if (hasBounds !== type.bounds) throw new Error('invalid challenge');

  const challenge = {
    schemaVersion: 'v1',
    type: value.type,
    websiteURL: value.websiteURL,
  };
  if (hasSiteKey) challenge.siteKey = value.siteKey;
  if (Object.hasOwn(value, 'metadata')) {
    challenge.metadata = normalizeMetadata(value.metadata, type.metadata);
  }
  if (hasBounds) challenge.bounds = normalizeBounds(value.bounds);
  return challenge;
}

function normalizeMetadata(value, allowed) {
  if (!plainObject(value)) throw new Error('invalid metadata');
  const names = Object.keys(value);
  if (names.length === 0 || names.length > MAX_CHALLENGE_METADATA_ENTRIES) {
    throw new Error('invalid metadata');
  }
  const metadata = {};
  let totalBytes = 0;
  for (const name of names) {
    if (!allowed.has(name) || Buffer.byteLength(name, 'utf8') > MAX_CHALLENGE_METADATA_KEY_BYTES) {
      throw new Error('invalid metadata');
    }
    const fieldValue = value[name];
    if (!validBoundedText(fieldValue, MAX_CHALLENGE_METADATA_VALUE_BYTES)) {
      throw new Error('invalid metadata');
    }
    totalBytes += Buffer.byteLength(name, 'utf8') + Buffer.byteLength(fieldValue, 'utf8');
    if (totalBytes > MAX_CHALLENGE_METADATA_BYTES) throw new Error('invalid metadata');
    metadata[name] = fieldValue;
  }
  return metadata;
}

function normalizeBounds(value) {
  if (
    !plainObject(value)
    || !exactKeys(value, ['width', 'height'])
    || !Number.isInteger(value.width)
    || !Number.isInteger(value.height)
    || value.width <= 0
    || value.height <= 0
    || value.width > MAX_CHALLENGE_DIMENSION
    || value.height > MAX_CHALLENGE_DIMENSION
  ) {
    throw new Error('invalid bounds');
  }
  return { width: value.width, height: value.height };
}

function validURL(value) {
  if (!validBoundedText(value, MAX_CHALLENGE_URL_BYTES) || value.trim() !== value) return false;
  try {
    const parsed = new URL(value);
    return (parsed.protocol === 'https:' || parsed.protocol === 'http:')
      && Boolean(parsed.hostname)
      && !parsed.username
      && !parsed.password
      && !parsed.hash;
  } catch (_) {
    return false;
  }
}

function validBoundedText(value, maximum) {
  return typeof value === 'string'
    && value.length > 0
    && Buffer.byteLength(value, 'utf8') <= maximum
    && !/[\u0000-\u001f\u007f]/u.test(value);
}

function validChallengeSolution(value, challenge) {
  if (!plainObject(value)) return false;
  const expected = CHALLENGE_TYPES.get(challenge.type).solution;
  if (value.kind !== expected) return false;
  if (expected === 'token') {
    return exactKeys(value, ['kind', 'token'])
      && validBoundedText(value.token, MAX_CHALLENGE_SECRET_BYTES);
  }
  if (expected === 'fields') return validFieldSolution(value, challenge);
  if (expected === 'coordinates') return validCoordinateSolution(value, challenge.bounds);
  return false;
}

function validFieldSolution(value, challenge) {
  if (!exactKeys(value, ['kind', 'fields']) || !plainObject(value.fields)) return false;
  const names = [
    'tencent_captcha_ticket',
    'tencent_captcha_randstr',
    'tencent_captcha_app_id',
  ];
  if (!exactKeys(value.fields, names)) return false;
  for (const name of names) {
    if (!validBoundedText(value.fields[name], MAX_CHALLENGE_FIELD_VALUE_BYTES)) return false;
  }
  return value.fields.tencent_captcha_app_id === challenge.siteKey;
}

function validCoordinateSolution(value, bounds) {
  if (
    !exactKeys(value, ['kind', 'coordinates'])
    || !Array.isArray(value.coordinates)
    || value.coordinates.length === 0
    || value.coordinates.length > MAX_CHALLENGE_COORDINATES
  ) {
    return false;
  }
  const seen = new Set();
  for (const coordinate of value.coordinates) {
    if (
      !plainObject(coordinate)
      || !exactKeys(coordinate, ['x', 'y'])
      || !Number.isInteger(coordinate.x)
      || !Number.isInteger(coordinate.y)
      || coordinate.x < 0
      || coordinate.y < 0
      || coordinate.x >= bounds.width
      || coordinate.y >= bounds.height
    ) {
      return false;
    }
    const key = `${coordinate.x}:${coordinate.y}`;
    if (seen.has(key)) return false;
    seen.add(key);
  }
  return true;
}

function allowedKeys(value, required, allowed) {
  const names = Object.keys(value);
  const allowedSet = new Set(allowed);
  return names.every((name) => allowedSet.has(name))
    && required.every((name) => Object.hasOwn(value, name));
}

function parseStrictJSON(source) {
  rejectDuplicateJSONKeys(source);
  return JSON.parse(source);
}

function rejectDuplicateJSONKeys(source) {
  let index = 0;
  const maximumDepth = 64;

  const whitespace = () => {
    while (index < source.length && /[\u0009\u000a\u000d\u0020]/u.test(source[index])) index += 1;
  };
  const string = () => {
    const start = index;
    if (source[index] !== '"') throw new Error('invalid JSON string');
    index += 1;
    while (index < source.length) {
      const character = source[index];
      if (character === '"') {
        index += 1;
        return JSON.parse(source.slice(start, index));
      }
      if (character === '\\') {
        index += 1;
        if (source[index] === 'u') index += 4;
      }
      index += 1;
    }
    throw new Error('unterminated JSON string');
  };
  const value = (depth) => {
    if (depth > maximumDepth) throw new Error('JSON nesting exceeds limit');
    whitespace();
    if (source[index] === '{') {
      object(depth + 1);
      return;
    }
    if (source[index] === '[') {
      array(depth + 1);
      return;
    }
    if (source[index] === '"') {
      string();
      return;
    }
    const start = index;
    while (index < source.length && !/[\s,\]}]/u.test(source[index])) index += 1;
    if (start === index) throw new Error('invalid JSON value');
  };
  const object = (depth) => {
    index += 1;
    whitespace();
    const names = new Set();
    if (source[index] === '}') {
      index += 1;
      return;
    }
    while (index < source.length) {
      whitespace();
      const name = string();
      if (names.has(name)) throw new Error('duplicate JSON field');
      names.add(name);
      whitespace();
      if (source[index] !== ':') throw new Error('invalid JSON object');
      index += 1;
      value(depth);
      whitespace();
      if (source[index] === '}') {
        index += 1;
        return;
      }
      if (source[index] !== ',') throw new Error('invalid JSON object');
      index += 1;
    }
    throw new Error('unterminated JSON object');
  };
  const array = (depth) => {
    index += 1;
    whitespace();
    if (source[index] === ']') {
      index += 1;
      return;
    }
    while (index < source.length) {
      value(depth);
      whitespace();
      if (source[index] === ']') {
        index += 1;
        return;
      }
      if (source[index] !== ',') throw new Error('invalid JSON array');
      index += 1;
    }
    throw new Error('unterminated JSON array');
  };

  whitespace();
  value(0);
  whitespace();
  if (index !== source.length) throw new Error('trailing JSON value');
}

function exactKeys(value, expected) {
  const actual = Object.keys(value).sort();
  const wanted = [...expected].sort();
  return actual.length === wanted.length && actual.every((key, index) => key === wanted[index]);
}

function plainObject(value) {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function errorScope(scope) {
  if (scope === 'challenge') {
    return { code: 'challenge', label: 'Challenge' };
  }
  return { code: 'otp', label: 'OTP' };
}

function inputError(scope = 'otp') {
  const selected = errorScope(scope);
  return new AdapterError({
    code: `${selected.code}_broker_input`,
    category: 'invalid_config',
    message: `${selected.label} broker input is invalid`,
  });
}

function protocolError(scope = 'otp') {
  const selected = errorScope(scope);
  return new AdapterError({
    code: `${selected.code}_broker_protocol`,
    category: 'fatal',
    message: `${selected.label} broker returned an invalid response`,
  });
}

function transportError(scope = 'otp') {
  const selected = errorScope(scope);
  return new AdapterError({
    code: `${selected.code}_broker_transport`,
    category: 'transient_network',
    message: `${selected.label} broker is temporarily unavailable`,
    retryable: true,
  });
}

function timeoutError(scope = 'otp') {
  const selected = errorScope(scope);
  return new AdapterError({
    code: `${selected.code}_broker_timeout`,
    category: 'transient_network',
    message: `${selected.label} broker timed out`,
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
  CHALLENGE_BROKER_TOKEN_INPUT,
  pollOTP,
  solveChallenge,
};
