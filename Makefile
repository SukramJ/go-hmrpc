# SPDX-License-Identifier: MIT
# Copyright (C) 2026 The go-hmrpc Authors.
#
# go-hmrpc — developer Makefile
#
# Tabs are required by GNU make. The shell settings below pin sane
# behaviour so a failing recipe step actually aborts the target
# instead of silently moving on.

SHELL := /usr/bin/env bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := help

GO            ?= go
GOFUMPT       ?= gofumpt
GOIMPORTS     ?= goimports
GOLANGCI_LINT ?= golangci-lint
GOVULNCHECK   ?= govulncheck

MODULE := sukramj.dev/go-hmrpc

.PHONY: help
help: ## show this help
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# Tool versions, pinned to match .github/workflows/ci.yml. A local gate is
# only usable if it reports what CI reports, so the two lists must be bumped
# together — raise both, run `make check`, and fix or justify whatever the
# new release finds in the same change.
#
# gofumpt is the sharpest case: it is a formatter, so an upstream release
# rewraps untouched code. On @latest that turns CI red on a diff that did
# not cause it, and leaves a developer's clean local run meaningless.
#
# govulncheck is pinned for the same reason: pinning the binary does not
# freeze the answer it gives — the vulnerability database is resolved at run
# time, so a new advisory still turns the gate red without a commit here.
#
# The goimports command serves `make fmt` only; the import order is checked
# by golangci-lint, which has goimports built in (.golangci.yaml). It is
# pinned like the rest.
GOFUMPT_VERSION       ?= v0.12.0
GOLANGCI_LINT_VERSION ?= v2.16.0
GOVULNCHECK_VERSION   ?= v1.11.0
GOIMPORTS_VERSION     ?= v0.39.0

.PHONY: setup
setup: hooks ## install developer tooling (gofumpt, goimports, golangci-lint, govulncheck) + git hooks
	$(GO) install mvdan.cc/gofumpt@$(GOFUMPT_VERSION)
	$(GO) install golang.org/x/tools/cmd/goimports@$(GOIMPORTS_VERSION)
	$(GO) install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
	$(GO) install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)

.PHONY: hooks
hooks: ## point git at the tracked hooks in .githooks/ (blocks direct commits on main)
	@git config core.hooksPath .githooks
	@echo "git core.hooksPath -> .githooks (direct commits on main/master are now blocked)"

.PHONY: test
test: ## run the full test suite with race detector
	CGO_ENABLED=1 $(GO) test -race -count=1 -timeout=120s ./...

.PHONY: test-cover
test-cover: ## run tests + coverage report
	CGO_ENABLED=1 $(GO) test -race -count=1 -covermode=atomic -coverprofile=coverage.out ./...
	$(GO) tool cover -func=coverage.out | tail -20

.PHONY: vet
vet: ## run go vet
	$(GO) vet ./...

.PHONY: fmt
fmt: ## format with gofumpt + goimports (writes in place)
	$(GOFUMPT) -w .
	$(GOIMPORTS) -w -local $(MODULE) .

.PHONY: fmt-check
fmt-check: ## fail when sources are not gofumpt-clean
	@diff=$$($(GOFUMPT) -l .); \
	if [ -n "$$diff" ]; then \
	  echo "gofumpt would rewrite:"; echo "$$diff"; exit 1; \
	fi

.PHONY: lint
lint: ## run golangci-lint
	$(GOLANGCI_LINT) run ./...

.PHONY: vuln
vuln: ## scan dependencies + reachable code for known vulnerabilities (govulncheck)
	$(GOVULNCHECK) ./...

.PHONY: tidy
tidy: ## sync go.mod / go.sum
	$(GO) mod tidy

.PHONY: check
check: vet fmt-check lint test ## the pre-commit / pre-push gate

FUZZTIME ?= 5m
COVER_MIN ?= 90

# fuzz_each runs every Fuzz target of every package for $(1). `go test
# -fuzz` takes one package and one target per call, so the loop is explicit.
define fuzz_each
	@for pkg in $$($(GO) list ./...); do \
	  for fn in $$($(GO) test "$$pkg" -list '^Fuzz' | grep '^Fuzz' || true); do \
	    echo "== fuzz: $$pkg $$fn ($(1)) =="; \
	    $(GO) test "$$pkg" -run '^$$' -fuzz "^$$fn$$" -fuzztime=$(1); \
	  done; \
	done
endef

.PHONY: fuzz-smoke
fuzz-smoke: ## run every Fuzz target for 10s each (CI smoke gate)
	$(call fuzz_each,10s)

.PHONY: fuzz
fuzz: ## run every Fuzz target for FUZZTIME (default 5m)
	$(call fuzz_each,$(FUZZTIME))

.PHONY: cover-check
# cmd/ holds the live capture tool: its calls need a CCU, so its offline
# tests cover the safety parts (allowlist, pseudonymisation, leak refusal)
# rather than a percentage.
cover-check: ## per-package coverage gate (COVER_MIN percent, default 90); packages without statements pass; cmd/ and script/ are exempt
	@status=0; \
	for pkg in $$($(GO) list ./... | grep -vE '/(cmd|script)/'); do \
	  profile=$$(mktemp); \
	  log=$$(mktemp); \
	  if ! CGO_ENABLED=1 $(GO) test -race -covermode=atomic -coverprofile="$$profile" "$$pkg" >"$$log" 2>&1; then \
	    echo "FAIL $$pkg (test failure)"; cat "$$log"; status=1; rm -f "$$profile" "$$log"; continue; \
	  fi; \
	  blocks=$$(grep -vc '^mode:' "$$profile" || true); \
	  total=$$($(GO) tool cover -func="$$profile" 2>/dev/null | awk '/^total:/ {gsub("%","",$$3); print $$3}'); \
	  rm -f "$$profile" "$$log"; \
	  if [ "$$blocks" = "0" ]; then \
	    echo "ok   $$pkg (no statements)"; continue; \
	  fi; \
	  if awk -v t="$$total" -v m="$(COVER_MIN)" 'BEGIN{exit !(t+0>=m+0)}'; then \
	    echo "ok   $$pkg ($$total% >= $(COVER_MIN)%)"; \
	  else \
	    echo "FAIL $$pkg ($$total% < $(COVER_MIN)%)"; status=1; \
	  fi; \
	done; \
	exit $$status

.PHONY: conformance-live
conformance-live: ## read-only conformance run against a live CCU: HMRPC_LIVE_CCU=<host> HMRPC_LIVE_CRED=<file with CCU_USER=/CCU_PASS=>
	@test -n "$(HMRPC_LIVE_CCU)" || { echo "set HMRPC_LIVE_CCU (and HMRPC_LIVE_CRED)"; exit 2; }
	HMRPC_LIVE_CCU="$(HMRPC_LIVE_CCU)" HMRPC_LIVE_CRED="$(HMRPC_LIVE_CRED)" $(GO) test -count=1 -v -run TestConformanceLive ./hmrpctest

.PHONY: ccu-live
ccu-live: ## induced-failure run of ccu.Connection against a TEST CCU (changes its state!): HMRPC_LIVE_CCU=<host> HMRPC_LIVE_SSH=root@<host> [HMRPC_LIVE_CRED=<file>] [HMRPC_LIVE_HANG=10m]
	@test -n "$(HMRPC_LIVE_CCU)" -a -n "$(HMRPC_LIVE_SSH)" || { echo "set HMRPC_LIVE_CCU and HMRPC_LIVE_SSH"; exit 2; }
	HMRPC_LIVE_CCU="$(HMRPC_LIVE_CCU)" HMRPC_LIVE_SSH="$(HMRPC_LIVE_SSH)" HMRPC_LIVE_CRED="$(HMRPC_LIVE_CRED)" HMRPC_LIVE_HANG="$(HMRPC_LIVE_HANG)" $(GO) test -count=1 -v -timeout 120m -run 'TestConnectionLive' ./ccu

.PHONY: homegear-live
homegear-live: ## ccu.Connection against a Homegear instance (registers a callback only): HMRPC_LIVE_HOMEGEAR=<host>
	@test -n "$(HMRPC_LIVE_HOMEGEAR)" || { echo "set HMRPC_LIVE_HOMEGEAR"; exit 2; }
	HMRPC_LIVE_HOMEGEAR="$(HMRPC_LIVE_HOMEGEAR)" $(GO) test -count=1 -v -timeout 20m -run 'TestConnectionLiveHomegear' ./ccu

.PHONY: lite-live
lite-live: ## ccu.Connection against a TEST openccu-lite box (presses a virtual key, restarts services): HMRPC_LIVE_LITE=<base URL> HMRPC_LIVE_LITE_TOKEN=<file> [HMRPC_LIVE_SSH=root@<host>]
	@test -n "$(HMRPC_LIVE_LITE)" -a -n "$(HMRPC_LIVE_LITE_TOKEN)" || { echo "set HMRPC_LIVE_LITE and HMRPC_LIVE_LITE_TOKEN"; exit 2; }
	HMRPC_LIVE_LITE="$(HMRPC_LIVE_LITE)" HMRPC_LIVE_LITE_TOKEN="$(HMRPC_LIVE_LITE_TOKEN)" HMRPC_LIVE_SSH="$(HMRPC_LIVE_SSH)" $(GO) test -count=1 -v -timeout 30m -run 'TestConnectionLiveLite' ./ccu

.PHONY: clean
clean: ## remove coverage profiles
	rm -f coverage.out coverage.* *.coverprofile profile.cov
