SHELL := /bin/sh

GO_FILES := $(shell find . -name '*.go' -not -path './.worktrees/*')

.PHONY: fmt fmt-check lint test test-go test-node test-python test-contract schema secret-scan build container-build verify clean

fmt:
	gofmt -w $(GO_FILES)

fmt-check:
	@test -z "$$(gofmt -l $(GO_FILES))" || (gofmt -l $(GO_FILES) && exit 1)

lint:
	go vet ./...

test: test-go test-node test-python

test-go:
	go test ./...

test-node:
	@if test -f workers/github-node/package.json; then npm --prefix workers/github-node test; else echo "node worker not created yet"; fi

test-python:
	@if test -d workers/compatibility-python/tests; then python3 -m pytest workers/compatibility-python/tests -q; else echo "python worker not created yet"; fi

test-contract:
	go test ./internal/contracts -v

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
