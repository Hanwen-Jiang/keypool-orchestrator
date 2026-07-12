# syntax=docker/dockerfile:1.7

FROM golang:1.26.5-bookworm AS go-build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY catalog ./catalog
COPY cmd ./cmd
COPY contracts ./contracts
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/poold ./cmd/poold \
    && CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/poolctl ./cmd/poolctl \
    && CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/poolmcp ./cmd/poolmcp \
    && CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/contracttest ./cmd/contracttest \
    && CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/secretscan ./cmd/secretscan \
    && CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/worker-hello-go ./cmd/worker-hello-go

FROM node:22-bookworm-slim AS node-build
WORKDIR /build/worker
ENV PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD=1
COPY workers/github-node/package.json workers/github-node/package-lock.json ./
RUN npm ci --omit=dev --ignore-scripts

FROM python:3.12-slim-bookworm AS python-build
WORKDIR /build/worker
COPY workers/compatibility-python/pyproject.toml ./
COPY workers/compatibility-python/src ./src
RUN python -m pip install --no-cache-dir --upgrade 'pip==26.1.2' \
    && python -m pip wheel --no-cache-dir --wheel-dir /wheelhouse 'pip==26.1.2' '.[compatibility]'

FROM mcr.microsoft.com/playwright:v1.61.1-noble AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates make python3 python3-pip \
    && rm -rf /var/lib/apt/lists/*
COPY --from=go-build /usr/local/go /usr/local/go
COPY --from=go-build /go/pkg/mod /go/pkg/mod
COPY --from=go-build /out /app/bin
COPY --from=python-build /wheelhouse /wheelhouse
RUN python3 -m pip install --break-system-packages --no-cache-dir --no-index --find-links /wheelhouse --ignore-installed 'pip==26.1.2' \
    && python3 -m pip install --break-system-packages --no-cache-dir --no-index --find-links /wheelhouse keypool-compatibility-worker \
    && python3 -m pip --version | grep -F 'pip 26.1.2 ' \
    && rm -rf /wheelhouse
COPY --from=node-build /build/worker/node_modules /app/repository/workers/github-node/node_modules
COPY go.mod go.sum Makefile /app/repository/
COPY catalog /app/repository/catalog
COPY cmd /app/repository/cmd
COPY contracts /app/repository/contracts
COPY internal /app/repository/internal
COPY testdata/fixtures /app/repository/testdata/fixtures
COPY workers/github-node/package.json workers/github-node/package-lock.json /app/repository/workers/github-node/
COPY workers/github-node/src /app/repository/workers/github-node/src
COPY workers/compatibility-python/pyproject.toml /app/repository/workers/compatibility-python/
COPY workers/compatibility-python/src /app/repository/workers/compatibility-python/src
COPY workers/compatibility-python/tests /app/repository/workers/compatibility-python/tests
COPY docs/prompt-packs /app/repository/docs/prompt-packs
COPY scripts/container-entrypoint.sh /app/bin/container-entrypoint
COPY scripts/worker-entrypoint-github.sh /usr/local/bin/worker-entrypoint-github
COPY scripts/worker-entrypoint-compatibility.sh /usr/local/bin/worker-entrypoint-compatibility
RUN install -d -o 1000 -g 1000 -m 0700 /var/lib/keypool /var/run/keypool \
    && chown -R root:root /app /go /usr/local/bin/worker-entrypoint-github /usr/local/bin/worker-entrypoint-compatibility \
    && chmod -R go-w /app /go \
    && chmod 0555 /app/bin/* /usr/local/bin/worker-entrypoint-github /usr/local/bin/worker-entrypoint-compatibility
ENV PATH=/app/bin:/usr/local/go/bin:/usr/local/bin:/usr/bin:/bin \
    GOPATH=/go \
    GOCACHE=/tmp/go-build \
    NODE_ENV=production \
    KEYPOOL_ENABLE_LIVE_WORKERS=0 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    KEYPOOL_APP_ROOT=/app/repository \
    KEYPOOL_DATA_DIR=/var/lib/keypool \
    KEYPOOL_RUN_DIR=/var/run/keypool \
    KEYPOOL_REPOSITORY_ROOT=/app/repository \
    KEYPOOL_GITHUB_WORKER_COMMAND=/usr/local/bin/worker-entrypoint-github \
    KEYPOOL_COMPATIBILITY_WORKER_COMMAND=/usr/local/bin/worker-entrypoint-compatibility
USER 1000:1000
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=5 CMD poolctl health --url http://127.0.0.1:8080
ENTRYPOINT ["/app/bin/container-entrypoint"]
