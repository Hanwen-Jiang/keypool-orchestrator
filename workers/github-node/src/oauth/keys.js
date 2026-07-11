'use strict';

const fs = require('node:fs');
const path = require('node:path');

const SAFE_ID = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

function writeKeyCandidate(runDirectory, input) {
  if (!SAFE_ID.test(String(input.candidateId || ''))) throw new Error('key candidate ID is invalid');
  if (!SAFE_ID.test(String(input.groupId || ''))) throw new Error('key candidate group ID is invalid');
  if (typeof input.secretValue !== 'string' || !input.secretValue) throw new Error('key candidate has no secret material');
  const root = path.resolve(String(runDirectory || ''));
  fs.mkdirSync(root, { recursive: true, mode: 0o700 });
  fs.chmodSync(root, 0o700);
  const directory = path.join(root, 'artifacts');
  fs.mkdirSync(directory, { recursive: true, mode: 0o700 });
  fs.chmodSync(directory, 0o700);
  const artifactRef = path.posix.join('artifacts', `${input.candidateId}.key-ref`);
  const target = path.join(root, ...artifactRef.split('/'));
  const relative = path.relative(root, target);
  if (relative === '..' || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative)) {
    throw new Error('key artifact escapes run directory');
  }
  const temporary = path.join(directory, `.${input.candidateId}.${process.pid}.${Date.now()}.tmp`);
  const handle = fs.openSync(temporary, 'wx', 0o600);
  try {
    fs.writeFileSync(handle, `${input.secretValue}\n`, { encoding: 'utf8' });
  } finally {
    fs.closeSync(handle);
  }
  fs.renameSync(temporary, target);
  fs.chmodSync(target, 0o600);
  return {
    candidateId: input.candidateId,
    siteId: input.siteId,
    groupId: input.groupId,
    groupName: input.groupName,
    platform: input.platform,
    apiBaseURL: input.apiBaseURL,
    secretRef: `file://${target}`,
    secretArtifactRef: artifactRef,
  };
}

module.exports = { writeKeyCandidate };
