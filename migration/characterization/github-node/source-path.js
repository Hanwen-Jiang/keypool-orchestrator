'use strict';

const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');

const EXPECTED_HASHES = Object.freeze({
  'index.js': '46ded42186d64a31cedf7155b7366305dfa4d8389247b3639267d4b37eb14897',
  'register-github.js': '7367fb8de471313a173cc520f43f582912dcc501ae2b4e3099e1203592cf6045',
  'oauth-site.js': 'c3008d84a90bcf2abac70e856f35fdfdccffad19087e50a51d86b3e00723f756',
  'lib/hybrid-oauth.js': 'f5ea673310af53c46046dafd1f542e76290d8a48949e7d5b245483ed3c0d780a',
  'lib/session-store.js': 'c271b192d8eeb3437ba87866506cde44ccfafb4f86e4d882800035f8b19231c4',
  'refresh-github-sessions.js': '72c3e4f51ab61b83d32185007f721e830617d06a513ec2a3cbd41fa72e58632c',
  'lib/github-session-rescreener.js': 'c8515ba26fa76782e3a6b5cc4f3b940ab5e35fc9ab0a0b479056766379dfb9e8',
  'lib/pool-watcher.js': '5d430fe23f6fc86df875c09d945c9ac1d03f0cab2427ace7aa88df49450396c1',
});

const LOAD_ALLOWLIST = new Set([
  'index.js',
  'oauth-site.js',
  'lib/github-session-rescreener.js',
  'lib/hybrid-oauth.js',
  'lib/identity.js',
  'lib/session-store.js',
  'lib/site-groups.js',
  'lib/pool-watcher.js',
  'refresh-github-sessions.js',
]);

function resolveSourceRoot() {
  const configured = String(process.env.GITHUB_REGISTER_SOURCE || '').trim();
  if (!configured) {
    throw new Error('GITHUB_REGISTER_SOURCE is required for optional source characterization');
  }
  const root = fs.realpathSync(path.resolve(configured));
  if (!fs.statSync(root).isDirectory()) {
    throw new Error(`GITHUB_REGISTER_SOURCE is not a directory: ${root}`);
  }
  return root;
}

function containedSourcePath(root, relativePath) {
  if (!relativePath || path.isAbsolute(relativePath)) {
    throw new Error(`source path must be a non-empty relative path: ${relativePath}`);
  }
  const candidate = fs.realpathSync(path.join(root, relativePath));
  if (candidate !== root && !candidate.startsWith(`${root}${path.sep}`)) {
    throw new Error(`source path escapes GITHUB_REGISTER_SOURCE: ${relativePath}`);
  }
  return candidate;
}

function verifySourceSnapshot(root = resolveSourceRoot()) {
  const verified = {};
  for (const [relativePath, expected] of Object.entries(EXPECTED_HASHES)) {
    const file = containedSourcePath(root, relativePath);
    const digest = crypto.createHash('sha256').update(fs.readFileSync(file)).digest('hex');
    if (digest !== expected) {
      throw new Error(`source hash mismatch for ${relativePath}: expected=${expected} actual=${digest}`);
    }
    verified[relativePath] = digest;
  }
  return verified;
}

function loadSourceModule(relativePath, options = {}) {
  if (!LOAD_ALLOWLIST.has(relativePath)) {
    throw new Error(`source module is not approved for characterization: ${relativePath}`);
  }
  const root = resolveSourceRoot();
  verifySourceSnapshot(root);
  const file = containedSourcePath(root, relativePath);
  if (!options.blockSourceEnv) return require(file);

  const sourceEnv = path.join(root, '.env');
  const originalExistsSync = fs.existsSync;
  fs.existsSync = (candidate) => (
    path.resolve(String(candidate)) === sourceEnv ? false : originalExistsSync(candidate)
  );
  try {
    return require(file);
  } finally {
    fs.existsSync = originalExistsSync;
  }
}

module.exports = {
  EXPECTED_HASHES,
  loadSourceModule,
  resolveSourceRoot,
  verifySourceSnapshot,
};
