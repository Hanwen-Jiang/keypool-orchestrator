'use strict';

const { withEphemeralContext } = require('../browser/context');
const {
  AdapterCancelledError,
  AdapterError,
  isAdapterError,
  isCancellationError,
} = require('../github/errors');
const { normalizeStorageState } = require('../github/serialize');
const { extractCallbackURL } = require('./http-client');

const GITHUB_ORIGIN = 'https://github.com';
const GITHUB_PROFILE_URL = `${GITHUB_ORIGIN}/settings/profile`;
const GITHUB_AUTHORIZE_URL = `${GITHUB_ORIGIN}/login/oauth/authorize`;
const MAX_RESPONSE_BYTES = 1024 * 1024;
const MAX_JSON_DEPTH = 32;
const MAX_SESSION_MATERIAL_BYTES = 1024 * 1024;
const MAX_GROUPS = 32;
const MAX_KEYS = 100;
const SAFE_ID = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const SAFE_ENDPOINT = /^[A-Za-z][A-Za-z0-9._-]{0,63}$/;
const SAFE_CALLBACK_PREFIX = /^\/[A-Za-z0-9._~!$&'()*+,;=:@%-]+(?:\/[A-Za-z0-9._~!$&'()*+,;=:@%-]+)*$/;
const EXPECTED_ENDPOINTS = Object.freeze({
  signInEndpoint: 'GET',
  stateEndpoint: 'GET',
  callbackEndpoint: 'GET',
  currentUserEndpoint: 'GET',
  groupsEndpoint: 'GET',
  listKeysEndpoint: 'GET',
  createKeyEndpoint: 'POST',
  revealKeyEndpoint: 'POST',
});

async function consumeWithPlaywright(input, dependencies = {}) {
  const storageState = parseSessionMaterial(input && input.sessionMaterial);
  const run = dependencies.withEphemeralContext || withEphemeralContext;
  try {
    return await run({
      runDirectory: input.runDirectory,
      deadline: input.deadline,
      signal: input.signal,
      settings: input.browser,
      leases: input.leases,
      transientSecrets: input.transientSecrets,
      executablePath: input.executablePath,
    }, storageState, async ({ context }) => {
      if (!context || !context.request) throw invalidConfig('Playwright request context is unavailable');
      return consumeNewAPIOAuth({ ...input, request: context.request });
    }, dependencies);
  } catch (error) {
    if (isCancellationError(error) || input.signal?.aborted) throw new AdapterCancelledError();
    if (isAdapterError(error) || error?.code === 'github_login_required'
      || error?.code === 'github_suspended') throw error;
    throw transient('site_oauth_browser', 'Site OAuth browser operation failed');
  }
}

async function consumeNewAPIOAuth(input) {
  const projection = validateInput(input);
  assertActive(input.signal);
  await verifyGitHubSession(input);
  await expectStatus(input, 'GET', endpointURL(projection, 'signInEndpoint'), 200, {
    headers: { accept: 'text/html,application/xhtml+xml' },
  }, 'site_sign_in');
  const stateResponse = await expectStatus(
    input,
    'GET',
    endpointURL(projection, 'stateEndpoint'),
    200,
    { headers: { accept: 'application/json' } },
    'site_oauth_state',
  );
  const stateDocument = responseJSON(stateResponse, 'site_oauth_state');
  const state = stateDocument?.success === true && typeof stateDocument.data === 'string'
    ? stateDocument.data
    : '';
  if (!state || state.length > 4096 || hasControl(state)) {
    throw remoteShape('site_oauth_state', 'Site OAuth state response is invalid');
  }

  const callbackData = await authorizeGitHub(input, projection, state);
  const userID = validUserID(callbackData?.id)
    ? String(callbackData.id)
    : await fetchCurrentUserID(input, projection);
  const apiHeaders = {
    accept: 'application/json',
    'new-api-user': userID,
    origin: projection.siteOrigin,
    referer: `${projection.siteOrigin}/keys`,
  };
  const remoteGroups = await fetchGroups(input, projection, apiHeaders);
  for (const selected of projection.selectedGroups) {
    if (!remoteGroups.has(selected.id)) {
      throw new AdapterError({
        code: 'site_group_stale',
        category: 'stale_remote_config',
        message: 'selected site groups are stale',
        resumeCheckpoint: projection.checkpoint,
        details: { field: 'selectedGroups' },
      });
    }
  }

  let remoteKeys = await fetchKeys(input, projection, apiHeaders);
  const keys = [];
  for (const selected of projection.selectedGroups) {
    assertActive(input.signal);
    let target = matchingKey(remoteKeys, selected);
    if (!target) {
      let createError;
      try {
        const createResponse = await expectStatus(
          input,
          'POST',
          endpointURL(projection, 'createKeyEndpoint'),
          200,
          { headers: apiHeaders, data: createBody(selected) },
          'site_key_create',
        );
        const document = responseJSON(createResponse, 'site_key_create');
        if (document?.success !== true) {
          throw remoteShape('site_key_create', 'Site key create response is invalid');
        }
      } catch (error) {
        if (isCancellationError(error) || input.signal?.aborted) throw new AdapterCancelledError();
        createError = error;
      }
      try {
        remoteKeys = await fetchKeys(input, projection, apiHeaders);
        target = matchingKey(remoteKeys, selected);
      } catch (lookupError) {
        if (createError) throw createError;
        throw lookupError;
      }
      if (!target) {
        if (createError) throw createError;
        throw remoteShape('site_key_create', 'Site key was not observable after creation');
      }
    }
    const revealURL = endpointURL(projection, 'revealKeyEndpoint', target.id);
    const revealResponse = await expectStatus(
      input,
      'POST',
      revealURL,
      200,
      { headers: { ...apiHeaders, 'content-length': '0' } },
      'site_key_reveal',
    );
    const reveal = responseJSON(revealResponse, 'site_key_reveal');
    const rawKey = reveal?.success === true && typeof reveal?.data?.key === 'string'
      ? reveal.data.key
      : '';
    if (!validKeyMaterial(rawKey)) {
      throw remoteShape('site_key_reveal', 'Site key reveal response is invalid');
    }
    keys.push({
      groupId: selected.id,
      groupName: remoteGroups.get(selected.id),
      secretValue: rawKey.startsWith('sk-') ? rawKey : `sk-${rawKey}`,
    });
  }
  return { keys };
}

async function verifyGitHubSession(input) {
  const response = await request(input, 'GET', GITHUB_PROFILE_URL, {
    headers: { accept: 'text/html,application/xhtml+xml' },
  }, 'github_session_check');
  if (redirectStatus(response.status)) {
    const location = safeLocation(response.headers.location, GITHUB_PROFILE_URL);
    if (location && location.origin === GITHUB_ORIGIN && location.pathname === '/login') {
      throw lifecycleError('github_login_required', 'GitHub session requires login');
    }
    throw remoteShape('github_session_check', 'GitHub session response is invalid');
  }
  if (response.status !== 200) throw statusFailure('github_session_check', response.status);
  if (response.body.includes('Your account has been suspended')) {
    throw lifecycleError('github_suspended', 'GitHub account is suspended');
  }
}

async function authorizeGitHub(input, projection, state) {
  const authorization = new URL(GITHUB_AUTHORIZE_URL);
  authorization.searchParams.set('client_id', projection.oauth.clientId);
  authorization.searchParams.set('state', state);
  authorization.searchParams.set('scope', 'user:email');
  let response = await request(input, 'GET', authorization.toString(), {
    headers: {
      accept: 'text/html,application/xhtml+xml',
      referer: `${projection.siteOrigin}/sign-in`,
    },
  }, 'github_oauth_authorize');
  let submitted = false;
  for (let hop = 0; hop < 6; hop += 1) {
    assertActive(input.signal);
    if (redirectStatus(response.status)) {
      const location = safeLocation(response.headers.location, GITHUB_AUTHORIZE_URL);
      if (!location) throw remoteShape('github_oauth_redirect', 'OAuth redirect is invalid');
      if (location.origin === projection.siteOrigin) {
        return completeCallback(input, projection, location, state);
      }
      if (location.origin !== GITHUB_ORIGIN) {
        throw remoteShape('github_oauth_redirect', 'OAuth redirect origin is invalid');
      }
      if (location.pathname === '/login') {
        throw lifecycleError('github_login_required', 'GitHub session requires login');
      }
      response = await request(input, 'GET', location.toString(), {
        headers: { accept: 'text/html,application/xhtml+xml' },
      }, 'github_oauth_redirect');
      continue;
    }
    if (response.status !== 200) throw statusFailure('github_oauth_authorize', response.status);
    let callback;
    try {
      callback = extractCallbackURL(response.body, projection.siteOrigin);
    } catch (_) {
      throw remoteShape('github_oauth_authorize', 'GitHub OAuth response is invalid');
    }
    if (callback) return completeCallback(input, projection, new URL(callback), state);
    if (submitted) {
      throw new AdapterError({
        code: 'github_oauth_manual',
        category: 'manual_required',
        message: 'GitHub OAuth requires manual authorization',
        resumeCheckpoint: 'github-session.oauth',
      });
    }
    const form = extractOAuthForm(response.body);
    if (Object.keys(form).length === 0) {
      throw new AdapterError({
        code: 'github_oauth_manual',
        category: 'manual_required',
        message: 'GitHub OAuth requires manual authorization',
        resumeCheckpoint: 'github-session.oauth',
      });
    }
    form.client_id = projection.oauth.clientId;
    form.state = state;
    form.scope = 'user:email';
    form.authorize = '1';
    submitted = true;
    response = await request(input, 'POST', GITHUB_AUTHORIZE_URL, {
      headers: {
        accept: 'text/html,application/xhtml+xml',
        referer: authorization.toString(),
      },
      form,
    }, 'github_oauth_authorize');
  }
  throw remoteShape('github_oauth_redirect', 'OAuth redirect limit exceeded');
}

async function completeCallback(input, projection, callback, state) {
  if (callback.origin !== projection.siteOrigin
    || !callbackPathMatches(callback.pathname, projection.oauth.callbackPathPrefix)) {
    throw remoteShape('site_oauth_callback', 'Site OAuth callback is invalid');
  }
  const codes = callback.searchParams.getAll('code');
  const states = callback.searchParams.getAll('state');
  const code = codes.length === 1 ? codes[0] : '';
  const returnedState = states.length === 1 ? states[0] : '';
  if (!code || code.length > 8192 || hasControl(code) || returnedState !== state) {
    throw remoteShape('site_oauth_callback', 'Site OAuth callback is invalid');
  }
  const callbackURL = new URL(endpointURL(projection, 'callbackEndpoint'));
  callbackURL.searchParams.set('code', code);
  callbackURL.searchParams.set('state', state);
  const response = await expectStatus(input, 'GET', callbackURL.toString(), 200, {
    headers: {
      accept: 'application/json',
      referer: `${projection.siteOrigin}${projection.oauth.callbackPathPrefix}`,
    },
  }, 'site_oauth_callback');
  const document = responseJSON(response, 'site_oauth_callback');
  if (document?.success !== true || (document.data !== null && !plainObject(document.data))) {
    throw remoteShape('site_oauth_callback', 'Site OAuth callback response is invalid');
  }
  return document.data || {};
}

function callbackPathMatches(pathname, prefix) {
  return pathname === prefix || pathname.startsWith(prefix.endsWith('/') ? prefix : `${prefix}/`);
}

async function fetchCurrentUserID(input, projection) {
  const response = await expectStatus(
    input,
    'GET',
    endpointURL(projection, 'currentUserEndpoint'),
    200,
    { headers: { accept: 'application/json' } },
    'site_current_user',
  );
  const document = responseJSON(response, 'site_current_user');
  if (document?.success !== true || !validUserID(document?.data?.id)) {
    throw remoteShape('site_current_user', 'Site current-user response is invalid');
  }
  return String(document.data.id);
}

async function fetchGroups(input, projection, headers) {
  const response = await expectStatus(
    input,
    'GET',
    endpointURL(projection, 'groupsEndpoint'),
    200,
    { headers },
    'site_group_list',
  );
  const document = responseJSON(response, 'site_group_list');
  if (document?.success !== true) {
    throw remoteShape('site_group_list', 'Site group response is invalid');
  }
  return normalizeGroups(document.data);
}

async function fetchKeys(input, projection, headers) {
  const response = await expectStatus(
    input,
    'GET',
    endpointURL(projection, 'listKeysEndpoint'),
    200,
    { headers },
    'site_key_list',
  );
  const document = responseJSON(response, 'site_key_list');
  const items = document?.success === true && Array.isArray(document?.data?.items)
    ? document.data.items
    : null;
  if (!items || items.length > MAX_KEYS) {
    throw remoteShape('site_key_list', 'Site key list response is invalid');
  }
  return items.map((item) => {
    if (!plainObject(item)
      || !validRemoteKeyID(item.id)
      || typeof item.name !== 'string'
      || !item.name
      || item.name.length > 256
      || typeof item.group !== 'string'
      || !SAFE_ID.test(item.group)) {
      throw remoteShape('site_key_list', 'Site key list response is invalid');
    }
    return { id: item.id, name: item.name, group: item.group };
  });
}

function matchingKey(items, selected) {
  const matches = items.filter(({ name }) => name === selected.keyName);
  if (matches.length > 1 || (matches.length === 1 && matches[0].group !== selected.id)) {
    throw new AdapterError({
      code: 'site_key_identity_conflict',
      category: 'fatal',
      message: 'Deterministic site key identity conflicts with remote state',
    });
  }
  return matches[0] || null;
}

function createBody(selected) {
  const body = { name: selected.keyName, group: selected.id };
  const options = selected.keyOptions;
  if (Object.prototype.hasOwnProperty.call(options, 'unlimited')) {
    body.unlimited_quota = options.unlimited;
  }
  if (Object.prototype.hasOwnProperty.call(options, 'quota')) {
    body.remain_quota = options.quota;
  }
  if (Object.prototype.hasOwnProperty.call(options, 'expiresAt')) {
    body.expired_time = options.expiresAt;
  }
  if (Object.prototype.hasOwnProperty.call(options, 'models')) {
    body.model_limits_enabled = true;
    body.model_limits = options.models.join(',');
  }
  return body;
}

function validateInput(input) {
  if (!plainObject(input) || !input.request
    || typeof input.request.get !== 'function' || typeof input.request.post !== 'function'
    || !input.signal || typeof input.signal.aborted !== 'boolean') {
    throw invalidConfig('Site OAuth input is invalid');
  }
  const site = input.site;
  const oauth = site?.oauthConsumption;
  if (!plainObject(site) || !SAFE_ID.test(String(site.siteId || ''))
    || !plainObject(site.origins) || !plainObject(site.endpoints)
    || !plainObject(oauth) || oauth.adapter !== 'new-api-github-v1'
    || !/^[A-Za-z0-9][A-Za-z0-9._-]{0,255}$/.test(String(oauth.clientId || ''))) {
    throw invalidConfig('Site OAuth manifest projection is invalid');
  }
  const siteURL = canonicalSiteOrigin(site.origins.site);
  validateAPIBaseURL(site.origins.api);
  if (!siteURL) throw invalidConfig('Site OAuth manifest origin is invalid');
  const references = new Set();
  for (const [field, method] of Object.entries(EXPECTED_ENDPOINTS)) {
    const reference = oauth[field];
    const endpoint = site.endpoints[reference];
    if (!SAFE_ENDPOINT.test(String(reference || '')) || references.has(reference)
      || !plainObject(endpoint) || endpoint.method !== method
      || typeof endpoint.path !== 'string' || !validEndpointPath(endpoint.path)) {
      throw invalidConfig('Site OAuth endpoint projection is invalid');
    }
    if (field === 'revealKeyEndpoint') {
      if ((endpoint.path.match(/\{id\}/g) || []).length !== 1) {
        throw invalidConfig('Site OAuth reveal endpoint is invalid');
      }
    } else if (endpoint.path.includes('{') || endpoint.path.includes('}')) {
      throw invalidConfig('Site OAuth endpoint template is invalid');
    }
    references.add(reference);
  }
  if (typeof oauth.callbackPathPrefix !== 'string'
    || !SAFE_CALLBACK_PREFIX.test(oauth.callbackPathPrefix)
    || oauth.callbackPathPrefix.length > 256) {
    throw invalidConfig('Site OAuth callback projection is invalid');
  }
  if (!Array.isArray(input.selectedGroups)
    || input.selectedGroups.length === 0 || input.selectedGroups.length > MAX_GROUPS) {
    throw invalidConfig('Selected site groups are invalid');
  }
  const selectedIDs = new Set();
  const selectedGroups = input.selectedGroups.map((raw) => {
    if (!plainObject(raw) || !SAFE_ID.test(String(raw.id || '')) || selectedIDs.has(raw.id)
      || typeof raw.keyName !== 'string' || !raw.keyName || raw.keyName.length > 128
      || hasControl(raw.keyName) || !plainObject(raw.keyOptions)) {
      throw invalidConfig('Selected site group projection is invalid');
    }
    selectedIDs.add(raw.id);
    return {
      id: raw.id,
      keyName: raw.keyName,
      keyOptions: validateKeyOptions(raw.keyOptions),
    };
  });
  const checkpoint = String(input.checkpoint || `sites.${site.siteId}.selected_groups`);
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,255}$/.test(checkpoint)) {
    throw invalidConfig('Site OAuth checkpoint is invalid');
  }
  return {
    site,
    oauth,
    siteOrigin: siteURL,
    selectedGroups,
    checkpoint,
  };
}

function validateKeyOptions(raw) {
  const allowed = new Set(['unlimited', 'quota', 'expiresAt', 'models']);
  for (const field of Object.keys(raw)) {
    if (!allowed.has(field)) throw invalidConfig('Site key options are invalid');
  }
  const result = {};
  if (Object.prototype.hasOwnProperty.call(raw, 'unlimited')) {
    if (typeof raw.unlimited !== 'boolean') throw invalidConfig('Site key options are invalid');
    result.unlimited = raw.unlimited;
  }
  if (Object.prototype.hasOwnProperty.call(raw, 'quota')) {
    if (typeof raw.quota !== 'number' || !Number.isFinite(raw.quota) || raw.quota < 0) {
      throw invalidConfig('Site key options are invalid');
    }
    result.quota = raw.quota;
  }
  if (Object.prototype.hasOwnProperty.call(raw, 'expiresAt')) {
    if (!Number.isSafeInteger(raw.expiresAt) || raw.expiresAt < -1) {
      throw invalidConfig('Site key options are invalid');
    }
    result.expiresAt = raw.expiresAt;
  }
  if (Object.prototype.hasOwnProperty.call(raw, 'models')) {
    if (!Array.isArray(raw.models) || raw.models.length === 0 || raw.models.length > 256) {
      throw invalidConfig('Site key options are invalid');
    }
    const seen = new Set();
    result.models = raw.models.map((model) => {
      if (typeof model !== 'string' || !model || model.length > 256 || hasControl(model)
        || model.includes(',') || seen.has(model)) {
        throw invalidConfig('Site key options are invalid');
      }
      seen.add(model);
      return model;
    });
  }
  return result;
}

function endpointURL(projection, field, identifier = null) {
  const endpoint = projection.site.endpoints[projection.oauth[field]];
  let endpointPath = endpoint.path;
  if (field === 'revealKeyEndpoint') {
    endpointPath = endpointPath.replace('{id}', encodeURIComponent(String(identifier)));
  }
  const result = new URL(endpointPath, `${projection.siteOrigin}/`);
  if (result.origin !== projection.siteOrigin) throw invalidConfig('Site OAuth endpoint escaped its origin');
  return result.toString();
}

async function expectStatus(input, method, url, expected, options, operation) {
  const response = await request(input, method, url, options, operation);
  if (response.status !== expected) throw statusFailure(operation, response.status);
  return response;
}

async function request(input, method, url, options, operation) {
  assertActive(input.signal);
  const deadline = Date.parse(input.deadline);
  if (!Number.isFinite(deadline) || deadline <= Date.now()) throw new AdapterCancelledError();
  const timeout = Math.max(1, Math.min(30_000, deadline - Date.now()));
  let raw;
  try {
    const requestOptions = {
      ...options,
      failOnStatusCode: false,
      maxRedirects: 0,
      timeout,
    };
    raw = method === 'GET'
      ? await input.request.get(url, requestOptions)
      : await input.request.post(url, requestOptions);
  } catch (error) {
    if (input.signal.aborted || isCancellationError(error)) throw new AdapterCancelledError();
    throw transient(`${operation}_transport`, 'Site OAuth transport failed');
  }
  try {
    const status = raw.status();
    const headers = raw.headers();
    const body = await raw.text();
    if (!Number.isInteger(status) || status < 100 || status > 599
      || !plainObject(headers) || typeof body !== 'string') {
      throw new Error('invalid response');
    }
    if (Buffer.byteLength(body, 'utf8') > MAX_RESPONSE_BYTES) {
      throw remoteShape(operation, 'Site OAuth response is too large');
    }
    return { status, headers: normalizeHeaders(headers), body };
  } catch (error) {
    if (isAdapterError(error)) throw error;
    throw transient(`${operation}_response`, 'Site OAuth response could not be read');
  }
}

function responseJSON(response, operation) {
  try {
    return parseBoundedJSON(response.body);
  } catch (error) {
    throw remoteShape(operation, error.message === 'response is too large'
      ? 'Site OAuth response is too large'
      : 'Site OAuth JSON response is invalid');
  }
}

function parseBoundedJSON(text) {
  if (typeof text !== 'string' || Buffer.byteLength(text, 'utf8') > MAX_RESPONSE_BYTES) {
    throw new Error('response is too large');
  }
  try {
    const end = scanJSONValue(text, skipWhitespace(text, 0), 0);
    if (skipWhitespace(text, end) !== text.length) throw new Error('trailing JSON');
    return JSON.parse(text);
  } catch (_) {
    throw new Error('invalid JSON response');
  }
}

function scanJSONValue(text, index, depth) {
  if (depth > MAX_JSON_DEPTH || index >= text.length) throw new Error('depth');
  const character = text[index];
  if (character === '{') return scanJSONObject(text, index + 1, depth + 1);
  if (character === '[') return scanJSONArray(text, index + 1, depth + 1);
  if (character === '"') return scanJSONString(text, index).end;
  const primitive = /^(?:-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?|true|false|null)/
    .exec(text.slice(index));
  if (!primitive) throw new Error('primitive');
  return index + primitive[0].length;
}

function scanJSONObject(text, index, depth) {
  const keys = new Set();
  index = skipWhitespace(text, index);
  if (text[index] === '}') return index + 1;
  for (;;) {
    if (text[index] !== '"') throw new Error('key');
    const key = scanJSONString(text, index);
    const decoded = JSON.parse(text.slice(index, key.end));
    if (keys.has(decoded)) throw new Error('duplicate');
    keys.add(decoded);
    index = skipWhitespace(text, key.end);
    if (text[index] !== ':') throw new Error('colon');
    index = scanJSONValue(text, skipWhitespace(text, index + 1), depth);
    index = skipWhitespace(text, index);
    if (text[index] === '}') return index + 1;
    if (text[index] !== ',') throw new Error('comma');
    index = skipWhitespace(text, index + 1);
  }
}

function scanJSONArray(text, index, depth) {
  index = skipWhitespace(text, index);
  if (text[index] === ']') return index + 1;
  for (;;) {
    index = scanJSONValue(text, index, depth);
    index = skipWhitespace(text, index);
    if (text[index] === ']') return index + 1;
    if (text[index] !== ',') throw new Error('comma');
    index = skipWhitespace(text, index + 1);
  }
}

function scanJSONString(text, index) {
  for (let cursor = index + 1; cursor < text.length; cursor += 1) {
    const character = text[cursor];
    if (character === '"') return { end: cursor + 1 };
    if (character === '\\') {
      cursor += 1;
      if (cursor >= text.length) throw new Error('escape');
      if (text[cursor] === 'u') {
        if (!/^[0-9a-fA-F]{4}$/.test(text.slice(cursor + 1, cursor + 5))) throw new Error('unicode');
        cursor += 4;
      } else if (!/^["\\/bfnrt]$/.test(text[cursor])) {
        throw new Error('escape');
      }
    } else if (character.charCodeAt(0) < 0x20) {
      throw new Error('control');
    }
  }
  throw new Error('string');
}

function skipWhitespace(text, index) {
  while (index < text.length && /\s/.test(text[index])) index += 1;
  return index;
}

function extractOAuthForm(html) {
  const result = {};
  const inputs = String(html || '').match(/<input\b[^>]*>/gi) || [];
  if (inputs.length > 64) return {};
  for (const input of inputs) {
    const attributes = {};
    const expression = /([:\w-]+)(?:\s*=\s*("[^"]*"|'[^']*'|[^\s"'>]+))?/g;
    let match;
    while ((match = expression.exec(input)) !== null) {
      let value = match[2] || '';
      if ((value.startsWith('"') && value.endsWith('"'))
        || (value.startsWith("'") && value.endsWith("'"))) value = value.slice(1, -1);
      attributes[match[1].toLowerCase()] = decodeHTML(value);
    }
    if (!attributes.name || attributes.name.length > 128 || attributes.value?.length > 4096
      || Object.prototype.hasOwnProperty.call(result, attributes.name)) return {};
    result[attributes.name] = attributes.value || '';
  }
  return result;
}

function normalizeGroups(data) {
  const result = new Map();
  const append = (id, name) => {
    const normalizedID = String(id || '');
    const normalizedName = String(name || normalizedID);
    if (!SAFE_ID.test(normalizedID) || !normalizedName || normalizedName.length > 256
      || hasControl(normalizedName) || result.has(normalizedID)) {
      throw remoteShape('site_group_list', 'Site group response is invalid');
    }
    result.set(normalizedID, normalizedName);
  };
  if (plainObject(data)) {
    for (const [id, value] of Object.entries(data)) {
      if (typeof value === 'string') append(id, value);
      else if (plainObject(value)) append(value.id || id, value.name || value.label || id);
      else throw remoteShape('site_group_list', 'Site group response is invalid');
    }
  } else if (Array.isArray(data)) {
    for (const value of data) {
      if (typeof value === 'string') append(value, value);
      else if (plainObject(value)) append(value.id || value.value, value.name || value.label || value.id);
      else throw remoteShape('site_group_list', 'Site group response is invalid');
    }
  } else {
    throw remoteShape('site_group_list', 'Site group response is invalid');
  }
  if (result.size === 0 || result.size > 256) {
    throw remoteShape('site_group_list', 'Site group response is invalid');
  }
  return result;
}

function statusFailure(operation, status) {
  if ([408, 425, 429].includes(status) || (status >= 500 && status <= 599)) {
    return transient(`${operation}_status`, 'Site OAuth service is temporarily unavailable');
  }
  return remoteShape(operation, 'Site OAuth service returned an unexpected status');
}

function transient(code, message) {
  return new AdapterError({ code, category: 'transient_network', message, retryable: true });
}

function remoteShape(code, message) {
  return new AdapterError({ code, category: 'fatal', message });
}

function invalidConfig(message) {
  return new AdapterError({ code: 'site_oauth_config', category: 'invalid_config', message });
}

function lifecycleError(code, message) {
  const error = new Error(message);
  error.code = code;
  return error;
}

function parseSessionMaterial(raw) {
  if (typeof raw !== 'string' || !raw
    || Buffer.byteLength(raw, 'utf8') > MAX_SESSION_MATERIAL_BYTES) {
    throw invalidConfig('GitHub session material is invalid');
  }
  try {
    return normalizeStorageState(parseBoundedJSON(raw));
  } catch (error) {
    if (isAdapterError(error)) throw error;
    throw invalidConfig('GitHub session material is invalid');
  }
}

function canonicalSiteOrigin(value) {
  try {
    const parsed = new URL(value);
    if (parsed.protocol !== 'https:' || parsed.username || parsed.password
      || parsed.search || parsed.hash || (parsed.pathname !== '' && parsed.pathname !== '/')) return '';
    return parsed.origin;
  } catch (_) {
    return '';
  }
}

function validateAPIBaseURL(value) {
  try {
    const parsed = new URL(value);
    if (!['http:', 'https:'].includes(parsed.protocol) || !parsed.hostname
      || parsed.username || parsed.password || parsed.search || parsed.hash) throw new Error('invalid');
  } catch (_) {
    throw invalidConfig('Site API base URL is invalid');
  }
}

function validEndpointPath(value) {
  if (!value.startsWith('/') || value.length > 1024 || hasControl(value) || value.startsWith('//')) return false;
  try {
    const parsed = new URL(value.replace('{id}', 'fixture-id'), 'https://endpoint.invalid');
    return parsed.origin === 'https://endpoint.invalid';
  } catch (_) {
    return false;
  }
}

function safeLocation(value, base) {
  if (typeof value !== 'string' || !value || value.length > 8192 || hasControl(value)) return null;
  try {
    const parsed = new URL(value, base);
    return parsed.protocol === 'https:' && !parsed.username && !parsed.password ? parsed : null;
  } catch (_) {
    return null;
  }
}

function normalizeHeaders(headers) {
  const result = {};
  for (const [key, value] of Object.entries(headers)) {
    const normalized = String(key).toLowerCase();
    if (typeof value === 'string' && value.length <= 8192 && !hasControl(value)) result[normalized] = value;
  }
  return result;
}

function decodeHTML(value) {
  return String(value || '')
    .replace(/&amp;/g, '&')
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>');
}

function validUserID(value) {
  return (typeof value === 'number' && Number.isSafeInteger(value) && value > 0)
    || (typeof value === 'string' && /^[1-9][0-9]{0,19}$/.test(value));
}

function validRemoteKeyID(value) {
  return (typeof value === 'number' && Number.isSafeInteger(value) && value > 0)
    || (typeof value === 'string' && SAFE_ID.test(value));
}

function validKeyMaterial(value) {
  return typeof value === 'string' && value.length > 0 && value.length <= 16384 && !hasControl(value);
}

function hasControl(value) {
  return /[\u0000-\u001f\u007f]/.test(String(value));
}

function redirectStatus(status) {
  return status >= 300 && status <= 399;
}

function plainObject(value) {
  return Boolean(value && typeof value === 'object' && !Array.isArray(value));
}

function assertActive(signal) {
  if (signal?.aborted) throw new AdapterCancelledError();
}

module.exports = {
  consumeNewAPIOAuth,
  consumeWithPlaywright,
  parseBoundedJSON,
};
