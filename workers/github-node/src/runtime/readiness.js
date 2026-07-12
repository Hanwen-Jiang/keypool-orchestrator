'use strict';

const fs = require('node:fs');

const EXPECTED_PLAYWRIGHT_VERSION = '1.61.1';

function evaluateLiveReadiness(options = {}) {
  const env = options.env || process.env;
  if (env.KEYPOOL_ENABLE_LIVE_WORKERS !== '1') {
    return readiness(false, 'disabled');
  }

  let version;
  try {
    const readVersion = options.readPlaywrightVersion || defaultPlaywrightVersion;
    version = readVersion();
  } catch (_) {
    return readiness(false, 'playwright_unavailable');
  }
  if (version !== EXPECTED_PLAYWRIGHT_VERSION) {
    return readiness(false, 'playwright_version_mismatch');
  }

  let executable;
  try {
    const resolveExecutable = options.resolveChromiumExecutable || defaultChromiumExecutable;
    executable = resolveExecutable(env);
    if (typeof executable !== 'string' || !executable) {
      return readiness(false, 'chromium_unavailable');
    }
    const stat = (options.stat || fs.statSync)(executable);
    if (!stat.isFile() || (stat.mode & 0o111) === 0) {
      return readiness(false, 'chromium_not_executable');
    }
  } catch (_) {
    return readiness(false, 'chromium_unavailable');
  }

  return readiness(true, 'ready', executable);
}

function defaultPlaywrightVersion() {
  return require('playwright/package.json').version;
}

function defaultChromiumExecutable(env) {
  if (typeof env.KEYPOOL_CHROMIUM_EXECUTABLE === 'string' && env.KEYPOOL_CHROMIUM_EXECUTABLE) {
    return env.KEYPOOL_CHROMIUM_EXECUTABLE;
  }
  return require('playwright').chromium.executablePath();
}

function readiness(liveReady, reason, chromiumExecutable = '') {
  const enabledModes = Object.freeze(liveReady ? ['fixture', 'live'] : ['fixture']);
  return Object.freeze({ liveReady, reason, enabledModes, chromiumExecutable });
}

module.exports = { EXPECTED_PLAYWRIGHT_VERSION, evaluateLiveReadiness };
