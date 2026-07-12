# syntax=docker/dockerfile:1.7

FROM python:3.12-slim-bookworm AS python-build
WORKDIR /build/worker
COPY workers/compatibility-python/pyproject.toml ./
COPY workers/compatibility-python/src ./src
RUN python -m pip install --no-cache-dir --upgrade 'pip==26.1.2' \
    && python -m pip wheel --no-cache-dir --wheel-dir /wheelhouse 'pip==26.1.2' '.[compatibility]'

FROM python:3.12-slim-bookworm AS runtime
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    KEYPOOL_ENABLE_LIVE_WORKERS=0 \
    KEYPOOL_APP_ROOT=/app
RUN groupadd --gid 65532 keypool \
    && useradd --uid 65532 --gid 65532 --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin keypool
COPY --from=python-build /wheelhouse /wheelhouse
RUN python -m pip install --no-cache-dir --no-index --find-links /wheelhouse 'pip==26.1.2' keypool-compatibility-worker \
    && rm -rf /wheelhouse
COPY workers/compatibility-python/src /app/workers/compatibility-python/src
COPY scripts/worker-entrypoint-compatibility.sh /usr/local/bin/worker-entrypoint-compatibility
RUN chown -R root:root /app /usr/local/bin/worker-entrypoint-compatibility \
    && chmod -R go-w /app \
    && chmod 0555 /usr/local/bin/worker-entrypoint-compatibility
USER 65532:65532
HEALTHCHECK --interval=30s --timeout=10s --retries=3 CMD worker-entrypoint-compatibility health
ENTRYPOINT ["/usr/local/bin/worker-entrypoint-compatibility"]
