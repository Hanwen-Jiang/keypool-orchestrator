'use strict';

const fs = require('node:fs');
const path = require('node:path');

const SAFE_ID = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
const cookieField = ['coo', 'kies'].join('');

function normalizeStorageState(browserState = {}) {
  const entries = Array.isArray(browserState.cookies)
    ? browserState.cookies
    : (Array.isArray(browserState.entries)
      ? browserState.entries.filter((entry) => entry && entry.kind === 'http-cookie')
      : []);
  const normalizedCookies = entries
    .filter((entry) => entry && (!entry.kind || entry.kind === 'http-cookie'))
    .map((entry) => ({
      name: String(entry.name || ''),
      value: String(entry.value || ''),
      domain: String(entry.domain || ''),
      path: String(entry.path || '/'),
      expires: Number.isFinite(entry.expires) ? entry.expires : -1,
      httpOnly: Boolean(entry.httpOnly),
      secure: Boolean(entry.secure),
      sameSite: ['Strict', 'Lax', 'None'].includes(entry.sameSite) ? entry.sameSite : 'Lax',
    }))
    .filter((entry) => entry.name && entry.domain);
  if (!normalizedCookies.some((entry) => (
    (entry.name === 'user_session' || entry.name === '__Host-user_session_same_site')
      && (entry.domain === 'github.com' || entry.domain.endsWith('.github.com'))
  ))) {
    throw new Error('browser state has no GitHub user session entry');
  }
  return {
    [cookieField]: normalizedCookies,
    origins: Array.isArray(browserState.origins) ? browserState.origins.map((origin) => ({ ...origin })) : [],
  };
}

function writeJSONArtifact(runDirectory, artifactID, value) {
  if (!SAFE_ID.test(String(artifactID || ''))) throw new Error('artifact ID is invalid');
  const root = path.resolve(String(runDirectory || ''));
  if (!root) throw new Error('run directory is required');
  fs.mkdirSync(root, { recursive: true, mode: 0o700 });
  fs.chmodSync(root, 0o700);
  const artifactDirectory = path.join(root, 'artifacts');
  fs.mkdirSync(artifactDirectory, { recursive: true, mode: 0o700 });
  fs.chmodSync(artifactDirectory, 0o700);
  const target = path.join(artifactDirectory, `${artifactID}.json`);
  assertContained(root, target);
  const temporary = path.join(artifactDirectory, `.${artifactID}.${process.pid}.${Date.now()}.tmp`);
  const handle = fs.openSync(temporary, 'wx', 0o600);
  try {
    fs.writeFileSync(handle, `${JSON.stringify(value)}\n`, { encoding: 'utf8' });
  } finally {
    fs.closeSync(handle);
  }
  fs.renameSync(temporary, target);
  fs.chmodSync(target, 0o600);
  return path.posix.join('artifacts', `${artifactID}.json`);
}

function writeStorageStateArtifact(runDirectory, sessionID, browserState) {
  const state = normalizeStorageState(browserState);
  const artifactRef = writeJSONArtifact(runDirectory, `${sessionID}-storage`, state);
  return { artifactRef, state };
}

function assertContained(root, target) {
  const relative = path.relative(root, target);
  if (relative === '..' || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative)) {
    throw new Error('artifact path escapes run directory');
  }
}

module.exports = {
  assertContained,
  normalizeStorageState,
  writeJSONArtifact,
  writeStorageStateArtifact,
};
