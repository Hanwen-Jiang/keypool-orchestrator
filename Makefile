SHELL := /bin/sh

GO_FILES := $(shell find . -name '*.go' -not -path './.worktrees/*')
NODE_FILES := $(shell find workers/github-node -name '*.js' -not -path '*/node_modules/*' 2>/dev/null)

.PHONY: fmt fmt-check lint lint-go lint-node lint-python test test-go test-node test-python test-contract schema secret-scan build container-build verify clean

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

container-build:
	docker compose build

verify: fmt-check lint test schema secret-scan

clean:
	rm -rf coverage dist build .pytest_cache .mypy_cache .ruff_cache
