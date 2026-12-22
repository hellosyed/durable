.DEFAULT_GOAL := help
.PHONY: help setup lint fmt test torture vuln

# Fetch the author's modules from GitHub itself, not through the public proxy.
export GOPRIVATE ?= github.com/syedshariq-a/*


help: ## List the targets
	@awk -F ':.*## ' '/^[a-z]+:.*## / { printf "%-8s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

setup: ## Download Go modules and install the git hooks
	go mod download
	pre-commit install

lint: ## Check formatting, vet and lint, with and without failpoints
	golangci-lint fmt --diff
	go vet ./...
	go vet -tags failpoints ./...
	golangci-lint run
	golangci-lint run --build-tags failpoints

fmt: ## Format the code
	golangci-lint fmt

# -count=1 turns off the test cache. The crash tests build a worker in a process of
# their own, so the cache does not notice when only the worker has changed.
test: ## Run every test with the race detector, the crash tests included
	go test -race -count=1 ./...

torture: ## Put 10,000 agent runs through random crashes, with a random seed
	go test -count=1 -timeout=0 -v -run=TestTortureCI ./internal/torture -iterations=10000 -seed=0

vuln: ## Look for known vulnerabilities in the code and the Go release
	go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
