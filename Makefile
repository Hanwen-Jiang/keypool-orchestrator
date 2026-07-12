SHELL := /bin/sh

GO_FILES := $(shell find . -name '*.go' -not -path './.worktrees/*')
NODE_FILES := $(shell find workers/github-node -name '*.js' -not -path '*/node_modules/*' 2>/dev/null)
GITHUB_WORKER_IMAGE ?= keypool-orchestrator/github-worker:local
COMPATIBILITY_WORKER_IMAGE ?= keypool-orchestrator/compatibility-worker:local

.PHONY: fmt fmt-check lint lint-go lint-node lint-python test test-go test-node test-python test-race test-contract schema secret-scan build audit-go audit-node audit-python dependency-audit container-config container-build release-scan test-live verify clean

fmt:
	gofmt -w $(GO_FILES)

fmt-check:
	@test -z "$$(gofmt -l $(GO_FILES))" || (gofmt -l $(GO_FILES) && exit 1)

lint: lint-go lint-node lint-python

lint-go:
	go vet ./...

lint-node:
	@if test -n "$(NODE_FILES)"; then for file in $(NODE_FILES); do node --check "$$file"; done; else echo "node worker not created yet"; fi

lint-python:
	@if test -x .venv/bin/ruff; then .venv/bin/ruff check workers/compatibility-python && .venv/bin/mypy workers/compatibility-python/src; elif test -d workers/compatibility-python/src; then python3 -m compileall -q workers/compatibility-python/src; else echo "python worker not created yet"; fi

test: test-go test-node test-python

test-go:
	go test ./...

test-race:
	go test ./... -race -count=1

test-node:
	@if test -f workers/github-node/package.json; then npm --prefix workers/github-node test; else echo "node worker not created yet"; fi

test-python:
	@if test -x .venv/bin/pytest; then .venv/bin/pytest workers/compatibility-python/tests -q; elif test -d workers/compatibility-python/tests; then python3 -m unittest discover -s workers/compatibility-python/tests -v; else echo "python worker not created yet"; fi

test-contract:
	go test ./internal/contracts -v
	go run ./cmd/contracttest --worker "go run ./cmd/worker-hello-go"
	go run ./cmd/contracttest --worker "node workers/github-node/src/worker.js"
	go run ./cmd/contracttest --worker "python3 -m keypool_compat.worker" --env PYTHONPATH=workers/compatibility-python/src

schema:
	go test ./internal/contracts -v

secret-scan:
	go run ./cmd/secretscan --path .

build:
	go build ./...

audit-go:
	go mod verify
	@command -v govulncheck >/dev/null 2>&1 || (echo "govulncheck is required for audit-go" >&2; exit 1)
	govulncheck ./...

audit-node:
	npm --prefix workers/github-node audit --omit=dev

audit-python:
	@test -x .venv/bin/pip-audit || (echo ".venv/bin/pip-audit is required for audit-python" >&2; exit 1)
	.venv/bin/pip-audit

dependency-audit: audit-go audit-node audit-python

container-config:
	docker compose config --quiet

container-build: container-config
	docker compose build --no-cache
	docker build --no-cache \
		--file workers/github-node/Dockerfile \
		--tag "$(GITHUB_WORKER_IMAGE)" \
		.
	docker build --no-cache \
		--file workers/compatibility-python/Dockerfile \
		--tag "$(COMPATIBILITY_WORKER_IMAGE)" \
		.

release-scan:
	go run ./cmd/secretscan --git-history
	go run ./cmd/secretscan --path . --include-untracked
	git diff --check

test-live:
	@test "$$KEYPOOL_ENABLE_LIVE_TESTS" = "1" || (echo "set KEYPOOL_ENABLE_LIVE_TESTS=1 explicitly" >&2; exit 1)
	@test -n "$$KEYPOOL_LIVE_TEST_RESOURCES" || (echo "KEYPOOL_LIVE_TEST_RESOURCES must name approved disposable resources" >&2; exit 1)
	go test ./... -tags=live -run '^TestLive' -count=1

verify: fmt-check lint test test-contract schema secret-scan build

clean:
	rm -rf coverage dist build .pytest_cache .mypy_cache .ruff_cache
