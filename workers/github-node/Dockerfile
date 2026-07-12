# syntax=docker/dockerfile:1.7

FROM node:22-bookworm-slim AS node-dependencies
WORKDIR /build/worker
ENV PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD=1
COPY workers/github-node/package.json workers/github-node/package-lock.json ./
RUN npm ci --omit=dev --ignore-scripts

FROM mcr.microsoft.com/playwright:v1.61.1-noble AS runtime
WORKDIR /app
ENV NODE_ENV=production \
    KEYPOOL_ENABLE_LIVE_WORKERS=0 \
    KEYPOOL_APP_ROOT=/app
COPY --from=node-dependencies /build/worker/node_modules /app/workers/github-node/node_modules
COPY workers/github-node/package.json workers/github-node/package-lock.json /app/workers/github-node/
COPY workers/github-node/src /app/workers/github-node/src
COPY scripts/worker-entrypoint-github.sh /usr/local/bin/worker-entrypoint-github
RUN chown -R root:root /app /usr/local/bin/worker-entrypoint-github \
    && chmod -R go-w /app \
    && chmod 0555 /usr/local/bin/worker-entrypoint-github
USER pwuser
HEALTHCHECK --interval=30s --timeout=10s --retries=3 CMD worker-entrypoint-github health
ENTRYPOINT ["/usr/local/bin/worker-entrypoint-github"]
