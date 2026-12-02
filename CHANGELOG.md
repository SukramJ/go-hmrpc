# Changelog

All notable changes to go-hmrpc are recorded in this file.
The project follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Root package `hmrpc`: the error model (sentinels including `ErrReplyLost`
  and `ErrMalformed`, `Fault` with the catalogue's `FaultCode`s and
  `FaultCode.Transient`, `ContextError` with the call's `Context`), `Redact`
  for log-safe messages, and the `Observer` hook for metrics and tracing.
- Package `value`: the protocol-neutral value model of XML-RPC and BIN-RPC
  (a closed set of types, ordered structs), typed extractors, `Field`, and
  `Of` / `Go` to convert from and to plain Go data.
- `docs/errors.md`: every sentinel and fault code.
- Repository set up: module `sukramj.dev/go-hmrpc`, MIT licence, CI (lint,
  test matrix with `-race`, fuzz smoke, per-package coverage gate,
  govulncheck, CodeQL), release-on-tag, Dependabot, pre-commit hook.
- Repository guards in `internal/guards`: comment hygiene, closed-firmware
  citations in comments and Markdown, resolvable Markdown links and
  references.
- Developer documentation: architecture, provenance rule, test strategy.
