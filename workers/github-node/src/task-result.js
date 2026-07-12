'use strict';

function succeeded(request, values = {}) {
  return {
    schemaVersion: 'v1',
    jobId: request.jobId,
    attemptId: request.attemptId,
    status: 'succeeded',
    outputs: values.outputs || [],
    resourceUpdates: values.resourceUpdates || [],
    diagnostics: {
      summary: values.summary || 'task completed',
      artifactRefs: values.artifactRefs || [],
      ...(values.fields ? { fields: values.fields } : {}),
    },
    retry: { recommended: false },
  };
}

function failed(request, category, message, details = {}, retry = {}, values = {}) {
  return {
    schemaVersion: 'v1',
    jobId: request.jobId,
    attemptId: request.attemptId,
    status: 'failed',
    outputs: values.outputs || [],
    resourceUpdates: values.resourceUpdates || [],
    diagnostics: {
      summary: message,
      artifactRefs: values.artifactRefs || [],
      ...(values.fields ? { fields: values.fields } : {}),
    },
    retry: {
      recommended: Boolean(retry.recommended),
      ...(retry.category ? { category: retry.category } : {}),
      ...(Number.isInteger(retry.delayMs) ? { delayMs: retry.delayMs } : {}),
      ...(retry.resumeCheckpoint ? { resumeCheckpoint: retry.resumeCheckpoint } : {}),
    },
    error: {
      category,
      message,
      retryable: Boolean(retry.recommended),
      details: { ...details },
    },
  };
}

function cancelled(request) {
  return {
    schemaVersion: 'v1',
    jobId: request.jobId,
    attemptId: request.attemptId,
    status: 'cancelled',
    outputs: [],
    resourceUpdates: [],
    diagnostics: { summary: 'task cancelled', artifactRefs: [] },
    retry: { recommended: false },
  };
}

function timestamp(dependencies = {}) {
  const value = typeof dependencies.now === 'function' ? dependencies.now() : new Date();
  const date = value instanceof Date ? value : new Date(value);
  if (!Number.isFinite(date.getTime())) throw new Error('task clock returned an invalid time');
  return date.toISOString();
}

module.exports = { cancelled, failed, succeeded, timestamp };
