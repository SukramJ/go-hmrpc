# CLAUDE.md — AI Assistant Guide for go-hmrpc

## Project Overview

**go-hmrpc** is a pure-Go, dependency-free implementation of the
**Homematic RPC interfaces**: XML-RPC, BIN-RPC and the CCU's JSON-RPC API,
the callback protocol a CCU pushes events through, and the HTTP API of an
openccu-lite box (occulited). It is a **library module**, not a daemon: no
`main` package except the fixture capture tool, nothing to deploy.

The goal is a **complete** implementation of these interfaces, not the
subset one consumer calls: every method of every interface process
(HmIP-RF, BidCos-RF, BidCos-Wired, HmIP-Wired, VirtualDevices, CUxD), the
CCU's JSON-RPC API, Homegear, and openccu-lite, each method backed by a
source and a wire fixture.

The code is extracted from openccu-loom (its `internal/client/transport/*`
and the protocol part of `internal/central/rpcserver`). The decision, the
package layout and the slice plan are openccu-loom
[ADR 0093](https://github.com/SukramJ/openccu-loom/blob/main/docs/adr/0093-homematic-rpc-shared-module.md).
Consumers: openccu-loom, godevccu (the CCU simulator), and third-party Go
programs.

## Key Characteristics

- **Language**: Go 1.27+ (see `go.mod`). **Module**: `sukramj.dev/go-hmrpc`.
- **License**: MIT. Header on every Go file:
  `// SPDX-License-Identifier: MIT` + `// Copyright (C) 2026 The go-hmrpc Authors.`
  ([`AUTHORS`](./AUTHORS)); a file with a portion of another project names it
  on the second line ([`docs/provenance.md`](./docs/provenance.md)).
  Contributions under the DCO (`git commit -s`).
- **Standard library only.** A third-party dependency is a decision, not a
  convenience — stop and discuss.
- **No CGo** in the library (the race detector in tests is the exception).
- **Exact pins in consumers**: every release is consumed by an exact
  version bump; breaking changes are allowed before v1.0.0 and recorded in
  `CHANGELOG.md`.

## Repository Structure

The target layout (ADR 0093); packages appear slice by slice.

```
go-hmrpc/
├── doc.go, errors.go, observer.go, catalog*.go  — package hmrpc (root)
├── value/        — the shared value model of XML-RPC and BIN-RPC
├── xmlrpc/       — codec, client, server handler and mux
├── binrpc/       — codec, client, server
├── jsonrpc/      — CCU JSON-RPC client, session lifecycle, method table
├── callback/     — typed callback interface, served over XML-RPC and BIN-RPC
├── occulited/    — openccu-lite HTTP API client and streams
├── proc/ rega/  — typed interface-process methods; ReGa scripts
├── reliability/ — breaker, retry, throttle, coalescing around a Caller
├── receiver/    — callback listeners shared by every connection
├── ccu/         — ccu.Connection: readiness, registration, supervision,
│                  recovery of one CCU
├── hmrpctest/    — test doubles, fixture loader, conformance suite;
│                   golden/ is the anonymised golden corpus (embedded,
│                   hmrpctest.Exchanges())
├── cmd/hmrpc-capture/ — capture proxy for golden wire fixtures
├── internal/guards/ — repository guards (doc purity, citations, links)
└── docs/         — developer documentation (see docs/README.md)
```

## Critical Rules

### Provenance: every fact has a witness

Read [`docs/provenance.md`](./docs/provenance.md) before writing a comment
or a doc line that states what a CCU component does.

- Open firmware parts (rfd, hs485d, libhsscomm, the WebUI's JSON-RPC API in
  OpenCCU-Base) are cited as `path:line`.
- A fact about a closed component is stated as **behaviour**, together with
  a **witness** a reader can rerun: a golden wire fixture, an observed wire
  fault, a log line, or a live-CCU test. "HMIPServer" as the service's name
  is fine.
- No internal class or method names, package paths, offsets or tool output
  of a closed component — in code, comments, docs, tests, issues, pull
  requests or commit messages. How a behaviour was first understood is not
  part of the repository; the witness is.
- Firmware binaries and anything extracted from them never enter the
  working tree. `.gitignore` and the pre-commit hook block the artefact
  types. Guards: `internal/guards` (`TestNoClosedFirmwareInternalsInGoComments`,
  `TestNoClosedFirmwareInternalsInMarkdown`).

### Golden fixtures are the oracle, not round trips

A round trip through this module's own encoder and decoder cannot see a
symmetric defect. Every decoder is tested against captured bytes from a
real system; every encoder must reproduce them. A fixture is anonymised
(serials, addresses, names, credentials) before it is committed to
`hmrpctest/golden/`, where it is embedded and read through
`hmrpctest.Exchanges()`; raw captures stay in `/captures/` (gitignored).

### Live-CCU writes need explicit approval — including the device

Reads against a live CCU are free (fixture capture, the conformance run).
A write (`setValue`, `putParamset`, anything that switches a device)
needs the owner's explicit approval **and** the owner naming the target
device and channel. Never pick a device yourself.

### The module does not decide for its consumers

The module owns the CCU connection (docs/connection-design.md, openccu-loom
ADR 0094): supervision, recovery, callback routing by a consumer-chosen
name, and retry / breaker / throttle with the consumer's numbers. What it
never does is read the consumer's model, choose its boot order, or present
state to a person: those come in through hooks and go out as typed state.
TLS and proxy construction stay the consumer's (`*http.Client`, dialer), and
so does anything that interprets paramset metadata beyond the wire type of a
value (which an openccu-lite connection rebuilds from `TYPE`).

## Development Commands

```sh
make setup        # tooling + git hooks (blocks direct commits on main)
make check        # vet, fmt-check, lint, test (race) — the gate
make cover-check  # per-package coverage gate, COVER_MIN=90
make fuzz-smoke   # 10 s per Fuzz target (CI); `make fuzz` for long runs
make vuln         # govulncheck
```

## Test Approach

Full strategy in [`docs/testing.md`](./docs/testing.md). In short: codec
unit tests and table tests per fault code; golden fixtures as the oracle;
a fuzz target for every decoder with a checked-in corpus; failure
injection (truncation, resets, slow peers, size and nesting limits,
cancellation in every phase); `-race` and goroutine-leak checks around
every lifecycle; a conformance suite run against this module's server,
godevccu (in godevccu's CI) and, opt-in and read-only, a live CCU. Every
regression guard comes with its bite proof. Test names describe what is
tested, never a coverage push.

This module's CI never depends on godevccu: godevccu consumes this module,
and a test-time dependency back would close a cycle.

## Code Conventions

- `ctx context.Context` first on every I/O method; honour `ctx.Done()`.
- Errors: sentinels in the root package, wrapped with `%w`, matched with
  `errors.Is` / `errors.As`; every transport error carries the context
  (protocol, method, host, interface).
- Every goroutine has a documented lifecycle and a way to stop. No
  package-level mutable state.
- `any` needs a justifying comment (wire-decoded values before type
  dispatch are the usual one).
- Comments carry durable *why*, never tracking tags, audit IDs, wave or
  phase numbers, date stamps or German words (`TestDocPurity`). Published
  text is English.

## Non-Goals

- Reading or holding a consumer's domain model; presenting connection
  state to a person (health pages, incidents, MQTT availability).
- Interpreting paramset descriptions or device semantics — that is the
  consumer's model (openccu-loom) and `go-openccu-data`.
- A generic XML-RPC library for non-Homematic peers.

## References

| Reference | Role |
| --- | --- |
| OpenCCU-Base (`../OpenCCU-Base/`) | open firmware parts: authority, cited as `path:line` |
| a live CCU, Homegear, CUxD, an openccu-lite box | authority for observable behaviour, via fixtures |
| openccu-loom (`../openccu-loom/`) | origin of the code and its tests; first consumer |
| godevccu (`../godevccu/`) | simulator and consumer; never the authority on the protocol |
| aiohomematic (`../aiohomematic/`) | witness, not authority |

Quote the file and function when you use one.

---

## Which model does which work

As openccu-loom's and go-fabric's rule (owner, 2026-10-10; re-cut
2026-11-15: "Wichtig ist, dass die Qualität hoch ist, aber Fable gezielt
für die Dinge eingesetzt wird, die es wirklich besser kann"). A statement
about CCU behaviour that lands in this repo is cited later as fact, so it
comes from the strongest model; that model does only the reading and
judging. Implementation defaults to Opus.

| Work | Model |
| --- | --- |
| **Coordination** of a slice: agents, integration, guards, pull requests, status; every live-CCU write is the coordinating session's own call | **Opus**, in a fresh session per slice |
| **Planning and decisions:** the slice plan, decision briefs, *which* guard gets built and its bite line, the verdict where firmware, a live capture, Homegear, openccu-lite and a reference implementation contradict each other | **Fable**, as a targeted agent |
| **Reading the reference and judging:** what the firmware, a capture or a reference implementation shows, for every comment, doc line, catalogue row or `CHANGELOG.md` line that states CCU behaviour; the adversarial read of `hunt` | **Fable** gives the verdict as a short fact note with the lines; **Opus** writes the text; **Fable** reads it once against the note |
| **Implementation**: codecs, clients, servers, the public API, fixtures, tests, docs, CHANGELOG | **Opus** (the `impl` default) |
| **Review** of a slice's pull request | **Opus** code review; **Fable** on top for behaviour against the sources and every high or medium finding |
| Work a test or generator checks immediately; first reads whose result a stronger model reads again | **Sonnet** (the `guard` default) |
| Mechanical inventories the caller can re-grep | **Haiku** (`sweep` default) |

Sonnet never writes a claim about CCU behaviour into the repo. Opus writes
what Fable's fact note states. Haiku returns lists, never verdicts.

## Sub-Agent Delegation

**Delegate what a gate can prove; keep what only a reader can accept.**
Delegate freely: table cases, fakes, scaffolding, fixture anonymisation,
doc and link cleanups, inventories. Never delegate: the public API, wire
encoding decisions, credential and session handling, live-CCU access.

| Agent | Default model | Use for |
|---|---|---|
| `impl` | Opus | scoped implementation with a stated acceptance command |
| `guard` | Sonnet | tests from a caller-written guard spec, plus the bite proof |
| `sweep` | Haiku | read-only inventories and grep sweeps |
| `hunt` | Fable | adversarial read-only defect hunt, ranked candidates |

Size CPU-bound fan-out from the host (`agents = (nproc - 1) / share`, at
most eight) and pin the share in the command (`GOMAXPROCS=<share> go test
-p <share> …`). No sub-agent runs the full gate or a repo-wide lint; no two
writing agents in the same package. Every brief carries the files, the
acceptance command, the invariants, the stop conditions (new dependency,
API or wire change, credentials, live-CCU access, an ADR-shaped decision)
and a report of at most 250 words. **A report is a claim**: read the diff
and run the gate yourself; for `guard`, the acceptance artefact is the
bite proof.

## Token use

As openccu-loom's rule (owner, 2026-10-14): read slices, not files;
delegate first reads of a source tree to a map with `file:line`; read gate
and CI logs by their summary and `grep` on failure; send independent calls
in one turn; keep briefs and reports short; skip what cannot have changed
and say so; edit several files by one script with asserted anchors. The
assistant proposes a fresh session when a slice is merged, with the
hand-over written into memory first. Push, pull request and tag are the
coordinating session's own calls; the owner merges.

## When in Doubt

Intent and layout → ADR 0093 (link above) · protocol behaviour →
`docs/` of this repo, then OpenCCU-Base, then a fixture · how a consumer
uses the module → openccu-loom's `internal/central/adapter` · then ask the
owner.
