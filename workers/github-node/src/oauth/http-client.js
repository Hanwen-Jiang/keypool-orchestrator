'use strict';

function sanitizeURLForTrace(value) {
  if (!value) return '';
  try {
    const parsed = new URL(value);
    if (parsed.searchParams.has('code')) parsed.searchParams.set('code', '<redacted>');
    return parsed.toString().replace(/code=%3Credacted%3E/g, 'code=<redacted>');
  } catch (_) {
    return String(value).replace(/code=[^&\s]+/gi, 'code=<redacted>');
  }
}

function extractCallbackURL(html, baseURL) {
  const text = String(html || '');
  const patterns = [
    /href=["']([^"']*\/oauth\/[^"']*code=[^"']*)["']/i,
    /window\.location(?:\.href)?\s*=\s*["']([^"']+)["']/i,
  ];
  for (const pattern of patterns) {
    const match = text.match(pattern);
    if (match && match[1]) return new URL(decodeHTMLAttribute(match[1]), baseURL).toString();
  }
  return '';
}

function traceRedirects(hops = []) {
  return hops.map((hop) => ({
    status: Number(hop.status),
    url: sanitizeURLForTrace(hop.url),
    ...(hop.location ? { location: sanitizeURLForTrace(new URL(hop.location, hop.url).toString()) } : {}),
  }));
}

function decodeHTMLAttribute(value) {
  return String(value || '')
    .replace(/&amp;/g, '&')
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>');
}

module.exports = { extractCallbackURL, sanitizeURLForTrace, traceRedirects };
