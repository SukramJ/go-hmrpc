# Testing

The target: a defect in a wire protocol is found by this module's own
suite, never first through a symptom in a consumer.

## Layers

| Layer | What it proves | Where |
| --- | --- | --- |
| Codec unit tests | every value type, both directions, limits | each protocol package |
| Fault and status tables | every fault code and HTTP status maps to its sentinel | each client package |
| Golden fixtures | the codecs agree with bytes a real system produced | `hmrpctest/golden/` (embedded; `hmrpctest.Exchanges()`), every codec |
| Fuzzing | no decoder panics, hangs or over-allocates on hostile input | a `Fuzz*` target per decoder |
| Failure injection | truncation, resets, slow peers, size and nesting limits, cancellation in every phase, lost replies | client and server packages |
| Concurrency | no data race, no leaked goroutine after a lifecycle ends | `-race` on the whole suite, leak checks |
| Conformance | a server or a live system answers the catalogue as recorded | `hmrpctest/conformance` |
| Repository guards | provenance, comment hygiene, resolvable links | `internal/guards` |

## Why golden fixtures, not round trips

A test that encodes a value and decodes it again with the same module
passes whenever encoder and decoder are wrong in the same way. The
authority is therefore a corpus of captured request and response bytes
from real systems: a CCU, Homegear, CUxD and an openccu-lite box. Decoders
are tested against it byte for byte, and encoders must reproduce it.

Fixtures are recorded with `cmd/hmrpc-capture` (a proxy between a client
and the system) into `/captures/`, which is gitignored. Before a fixture is
committed to `hmrpctest/golden/` it is anonymised: serial numbers,
addresses, names, credentials and session IDs are replaced consistently
across the whole capture. The corpus is embedded in package `hmrpctest`
and read through `hmrpctest.Exchanges()`.

Reads are free to capture. A capture that contains a write needs the
owner's approval and a named target device.

## Conformance suite

`hmrpctest/conformance` is one suite with three targets:

- this module's own server (in this repository's CI),
- godevccu (in godevccu's CI; this module never imports godevccu),
- a live CCU, opt-in through environment variables, read calls only.

## Gates

| Command | Runs |
| --- | --- |
| `make check` | vet, gofumpt, golangci-lint, `go test -race ./...` |
| `make cover-check` | per-package coverage, at least 90 % |
| `make fuzz-smoke` | every fuzz target for 10 s (`make fuzz` for long runs) |
| `make vuln` | govulncheck |

CI runs the same commands (`.github/workflows/ci.yml`).

## Guards bite

Every regression guard comes with a bite proof: the production line it
protects removed, the test observed red with its message, the line
restored and green again. A guard that cannot be shown red guards nothing.
