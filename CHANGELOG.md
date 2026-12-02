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
- Package `hmrpctest`: the embedded golden corpus, 87 exchanges captured
  from a live CCU (BidCoS-RF, HmIP-RF and VirtualDevices over
  XML-RPC, the JSON-RPC API, and an openccu-lite box's HTTP API and XML-RPC
  proxy). All of them are reads except one
  `setValue` on and off on a switch channel sanctioned for live tests.
  Identifying strings are pseudonymised without changing byte length or
  character classes.
- `cmd/hmrpc-capture`: the tool that writes that corpus. It sends only
  methods from a read allowlist, plus, on request, that single guarded
  write, which always ends with an explicit off. It refuses to write a
  fixture in which an original survives.
- `hmrpc.MulticallFlat`: reads `system.multicall` answers in the form the
  HmIP-RF and VirtualDevices processes send, with bare results.

### Fixed

- `system.multicall` is sent with each `methodName` untyped. The HmIP-RF
  and VirtualDevices processes never answer a batch whose method names are
  typed `<string>` values.
