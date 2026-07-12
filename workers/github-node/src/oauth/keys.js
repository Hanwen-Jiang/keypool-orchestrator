'use strict';

const fs = require('node:fs');
const path = require('node:path');

const SAFE_CANDIDATE_ID = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
const SAFE_GROUP_ID = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;

function writeKeyCandidate(runDirectory, input) {
  if (!SAFE_CANDIDATE_ID.test(String(input.candidateId || ''))) throw new Error('key candidate ID is invalid');
  if (!SAFE_GROUP_ID.test(String(input.groupId || ''))) throw new Error('key candidate group ID is invalid');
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
  let closed = false;
  let published = false;
  try {
    fs.writeFileSync(handle, `${input.secretValue}\n`, { encoding: 'utf8' });
    fs.closeSync(handle);
    closed = true;
    fs.renameSync(temporary, target);
    published = true;
    fs.chmodSync(target, 0o600);
  } catch (error) {
    if (!closed) {
      try { fs.closeSync(handle); } catch (_) { /* best-effort close */ }
    }
    try { fs.unlinkSync(published ? target : temporary); } catch (_) { /* best-effort cleanup */ }
    throw error;
  }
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

function removeKeyCandidateArtifacts(runDirectory, artifactRefs) {
  const root = path.resolve(String(runDirectory || ''));
  for (const artifactRef of artifactRefs) {
    const match = /^artifacts\/([A-Za-z0-9][A-Za-z0-9._-]{0,127})\.key-ref$/.exec(
      String(artifactRef || ''),
    );
    if (!match || !SAFE_CANDIDATE_ID.test(match[1])) continue;
    const target = path.join(root, 'artifacts', `${match[1]}.key-ref`);
    const relative = path.relative(root, target);
    if (relative === '..' || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative)) continue;
    try { fs.unlinkSync(target); } catch (_) { /* best-effort cleanup */ }
  }
}

module.exports = { removeKeyCandidateArtifacts, writeKeyCandidate };
