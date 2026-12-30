# Testing

The target: a defect in a wire protocol is found by this module's own
suite, never first through a symptom in a consumer.

## Layers

| Layer | What it checks | Where |
| --- | --- | --- |
| Codec unit tests | the value types in both directions, limits | each protocol package |
| Fault and status tables | fault codes and HTTP statuses map to their sentinels | each client package |
| Golden fixtures | the codecs agree with bytes a real system produced | `hmrpctest/golden/` (embedded; `hmrpctest.Exchanges()`), every codec |
| Fuzzing | decoders do not panic, hang or over-allocate on hostile input | the `Fuzz*` targets of `xmlrpc`, `binrpc`, `jsonrpc` and `occulited` |
| Failure injection | truncation, resets, slow peers, size and nesting limits, cancellation in every phase, lost replies | client and server packages |
| Concurrency | no data race, no leaked goroutine after a lifecycle ends | `-race` on the whole suite, leak checks |
| Conformance | a server or a live system answers the catalogue as recorded | `hmrpctest/conformance.go` |
| Repository guards | provenance, comment hygiene, resolvable links | `internal/guards` |

## Why golden fixtures, not round trips

A test that encodes a value and decodes it again with the same module
passes whenever encoder and decoder are wrong in the same way. The
authority is therefore a corpus of captured request and response bytes
from real systems. Decoders are tested against it byte for byte, and
encoders must reproduce it. The corpus holds a CCU (XML-RPC on BidCoS-RF,
HmIP-RF, VirtualDevices and ReGaHss, and the JSON-RPC API), an openccu-lite box
(its HTTP API and XML-RPC proxy), CUxD over BIN-RPC, and the callbacks the
interface processes and CUxD send to a registered client over XML-RPC and
BIN-RPC, and script runs through ReGaHss's `/tclrega.exe`. Homegear has no captures yet.

Fixtures are recorded with `cmd/hmrpc-capture`, which calls the system
itself and records each exchange. By default it sends only methods from a
read allowlist; on request (`-only write`) it sends one guarded `setValue`
on and off on the switch channel sanctioned for live tests, always ending
with off. The callback part (`-only callback`) registers local receivers with
`init`, records what the processes send, asks for a PONG with `ping`, and
deregisters; it changes the processes' callback tables and so runs only
against a CCU set aside for testing. With `cuxdwrite` added it switches
CUxD's virtual test devices and back while registered. The callback probes (`-only cbprobe`)
do the same with three timed rounds per XML-RPC process: a receiver that
claims half of the inventory, two receivers under one interface id, and a
ping and a deinit for an id and a URL never registered; each exchange
carries `at_ms`, its time since the round's first `init`. `-only noauth`
sends `system.listMethods` without credentials, `-only tls` sends it to the
TLS ports, `-only rega` runs reading scripts through `/tclrega.exe`, and
`-only lite` reads an openccu-lite box. The tool speaks HTTPS only with `-ca`, a PEM file holding the CCU's own
certificate, which it then trusts and nothing else. Before an exchange is written to `hmrpctest/golden/` it is
anonymised: serial numbers, addresses, names and session IDs get stable pseudonyms
of the same length and character classes (a channel address keeps its
number), and credentials are replaced outright. A string is found however the
body writes it: UTF-8 or ISO-8859-1, plain or with JSON or XML escapes. The tool
refuses to write a fixture in which a replaced original survives, in the bytes or
in the strings decoded from them; strings
below three characters, numbers and protocol words are kept, and it prints the names
of the members whose other strings it kept, to be read before a commit. The corpus is
embedded in package `hmrpctest` and read through `hmrpctest.Exchanges()`.

Reads are free to capture. A capture that contains a write needs the
owner's approval and a named target device.

## Conformance suite

`hmrpctest.Check` returns every violation of the interface-process
contract it finds through an `hmrpc.Caller`, sending reads only;
`hmrpctest.Conformance` reports them as test errors. It runs against:

- `hmrpctest.NewFixtureServer`, which replays the captured answers and
  answers HTTP 404 to any request it has no capture for (in this
  repository's CI),
- a live CCU through `make conformance-live` (`HMRPC_LIVE_CCU`,
  `HMRPC_LIVE_CRED`),
- simulators such as godevccu, in their own CI; this module never imports
  them.

## Induced failures

`make ccu-live` (`HMRPC_LIVE_CCU`, `HMRPC_LIVE_SSH`, optional
`HMRPC_LIVE_CRED`) runs `ccu.Connection` against a **test** CCU and breaks
it over SSH: firewall rules that reject the CCU's XML-RPC and CUxD's
BIN-RPC callbacks, rfd stopped and started, HMIPServer restarted, ReGaHss
and the CUxD add-on stopped and started. Each phase asserts the expected
loss, the recovery, and three quiet check intervals with every PONG
answered afterwards. Its negative controls run the same firewall rules with
the PONG check off and must not notice them. The run changes the CCU's
state and is never pointed at a CCU in use; see [ccu.md](./ccu.md).

`make lite-live` (`HMRPC_LIVE_LITE`, `HMRPC_LIVE_LITE_TOKEN`, optional
`HMRPC_LIVE_SSH`) runs a lite connection against a **test** openccu-lite
box: it presses the BidCos-RF central's virtual key 1, compares event kinds
with `getValue`, and restarts rfd and occulited.

`make homegear-live` (`HMRPC_LIVE_HOMEGEAR`) registers with a Homegear
instance, holds the registration on its PONGs and registers again on
request; it switches nothing.

## Gates

| Command | Runs |
| --- | --- |
| `make check` | vet, gofumpt, golangci-lint, `go test -race ./...` |
| `make cover-check` | per-package coverage, at least 90 % |
| `make fuzz-smoke` | every fuzz target for 10 s (`make fuzz` for long runs) |
| `make vuln` | govulncheck |

CI runs the same checks (`.github/workflows/ci.yml`).

## Guards bite

Every regression guard comes with a bite proof: the production line it
protects removed, the test observed red with its message, the line
restored and green again. A guard that cannot be shown red guards nothing.
