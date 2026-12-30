# Security audit profile

What a security audit of this library starts from. It is the input of the
owner's `security-audit` method, which several repositories share and which is
kept outside this one. The page describes structure, assumptions and decisions.
It never names an open finding.

go-hmrpc is a library. "Entry points" are the functions that take bytes from
the network, and an "attacker" is whoever can send them through a consumer
(openccu-loom, godevccu, third-party programs).

## What is worth protecting

1. **Truth of the events.** A forged or suppressed callback changes what the
   consumer believes about locks, alarms and heating.
2. **Credentials handed to a client.** CCU user and password, JSON-RPC session
   IDs, the openccu-lite API token, pairing secrets.
3. **Control of the devices.** Calls and ReGa scripts reach the CCU with the
   consumer's rights.
4. **Availability of the consumer process.** A panic or unbounded memory in this
   library ends the whole daemon.

## Attackers

| Attacker | Has | In scope |
| --- | --- | --- |
| Peer on the LAN | can connect to the callback listeners; the protocols have no authentication | yes, the reference attacker |
| Web page in a user's browser | can send requests to the XML-RPC listener, DNS rebinding included | yes |
| Compromised or imitated CCU or openccu-lite box | answers every call, sends every stream | yes, for the process and for credentials of other systems |
| Someone on the path of a plain HTTP connection | reads and changes it | credentials that leave their connection; not the plain transport itself |
| Text from outside | device names, addresses, values used in scripts, URLs and logs | yes |
| The program that uses the library | configuration, handlers, scripts | no, but a trap in the interface is a result |

## Entry points

| Entry point | Default | Protection | Code |
| --- | --- | --- | --- |
| XML-RPC callback listener | bound when configured; an empty host binds all interfaces | peer allow-list before the first byte, connection cap, HTTP timeouts, request limit | `Receiver`, `xmlrpcRouter` in `receiver/`; `Server` in `xmlrpc/server.go` |
| BIN-RPC callback listener | the same | the same allow-list and cap, I/O deadline | `binrpcRouter` in `receiver/binrpc.go`; `Server` in `binrpc/server.go` |
| `Config.Fallback` handler | nil | the consumer's | `xmlrpcRouter` in `receiver/xmlrpc.go` |
| Callback dispatch, `system.multicall` | on | typed arguments; a fault per sub-call | `callback/`, `Mux` in `rpc.go` |
| XML-RPC decoder | on | `MaxDecodeDepth`, body limit | `xmlrpc/decode.go`, `xmlrpc/message.go` |
| BIN-RPC decoder | on | `MaxMessageSize`, `MaxDecodeDepth`, count against the remaining bytes | `binrpc/decode.go` |
| Answers of the interface processes | on | response limits | `xmlrpc/client.go`, `binrpc/client.go`, `proc/decode.go` |
| JSON-RPC answers | on | `DefaultResponseLimit` | `jsonrpc/client.go`, `jsonrpc/methods.go`, `jsonrpc/valuechange.go` |
| Backup download | on call | no size limit; the writer given to `DownloadBackupTo` sets one | `DownloadBackup`, `DownloadBackupTo` in `jsonrpc/methods.go` |
| ReGa answers | on | response limit, marker variable | `rega/rega.go`, `jsonrpc/rega.go` |
| openccu-lite answers, event streams, UPnP description | on | `answerBodyLimit`, `errorBodyLimit`, line limit, watchdog | `occulited/` |
| Capture tool | run by a developer only | method allow-list, pseudonyms, leak check | `cmd/hmrpc-capture/`, `internal/anon/` |

## Outbound connections

| To | Trust | Code |
| --- | --- | --- |
| Interface processes, JSON-RPC and ReGa of a CCU | plain HTTP or TLS as the consumer configures; Basic authentication or a session | `ccu/connection.go`, `xmlrpc/client.go`, `jsonrpc/client.go`, `rega/rega.go` |
| openccu-lite box | bearer token; certificate pin, CA, or no verification on request | `New`, `NewTransport`, `tlsConfig` in `occulited/client.go` |
| Detection probe | sent without the token | `Detect` in `occulited/version.go` |

The HTTP clients the module builds take no proxy from the environment.

## Expected from libraries

| Module | Expectation |
| --- | --- |
| Go standard library only | `encoding/xml` ends on a malformed document and expands no external entity; `net/http` limits headers and recovers a panicking handler |

## Expected by consumers

From the profile of openccu-loom; an audit here confirms or rejects each.

- Every message is limited in size and nesting before memory is allocated.
- A slow or broken peer costs one connection, not the listener.
- A malformed message never panics.
- `PeerAllowlist` acts before the first byte is parsed; `MaxConnections` holds
  per listener; an empty prefix list admits every peer.

## Checks that already run

| Check | Covers | Does not cover |
| --- | --- | --- |
| Fuzzing in CI (`make fuzz-smoke`) | XML-RPC and BIN-RPC decoders, JSON-RPC envelope and error, event-stream parser | allocation per input byte; ReGa answers, UPnP, multicall dispatch, `proc/decode.go` |
| gosec through golangci-lint | all packages, `cmd/` included | `_test.go`; G104 |
| CodeQL, govulncheck | data flow in Go; the standard library's advisories | protocol logic |
| Coverage gate, race detector | every package except `cmd/` and `script/` | |
| `internal/guards` | citations, links, wording about closed firmware | security properties |

## Accepted by decision

| Decision | Where it is recorded |
| --- | --- |
| The callback protocols carry no authentication; who may call is the allow-list, and without one everybody | `Config.PeerAllowlist` in `receiver/receiver.go` |
| `MaxConnections` and the allow-list are off unless the consumer sets them | `Config` in `receiver/receiver.go` |
| A refused peer is reported once per connection, without a rate limit | `Config.OnPeerRefused` |
| Certificate verification can be turned off for an openccu-lite box | `Config.InsecureSkipVerify` in `occulited/client.go` |
| `Redact` is a best effort, not a guarantee | `redact.go` |
| With TLS set, an `http://` interface URL still gets the credentials and is logged as a warning, because the consumer wrote that URL itself | `Config.Credentials` in `ccu/config.go` |
| Many empty XML elements take a multiple of the message's size in memory; the body limit bounds it, and a second scanner in front of the decoder would gain about a factor of 1.5 | here |
| A device description without `ADDRESS` in a list is handed on, not refused | here |
| The text of a script template is not checked for characters outside ISO-8859-1, only the values put into it: the template is the author's own | `Substitute` in `jsonrpc/rega.go` |

## Slices

The topic letters are those of the method's catalogue: D network position, E
parsers, F injection, H outbound, I secrets, J concurrency, K supply chain.

| # | Slice | Files | Topics | Last audit |
| --- | --- | --- | --- | --- |
| 1 | Callback listeners and wire decoders | `receiver/`, `callback/`, `binrpc/`, `xmlrpc/`, `value/`, `internal/latin1/`, `rpc.go`, `fault.go`, `receipt.go` | C, D, E, J | 2026-12-30, `dd06f04` |
| 2 | Clients of a CCU: calls, sessions, scripts | `jsonrpc/`, `rega/`, `proc/`, `redact.go`, `internal/httpx/`, `internal/sendtrack/` | E, F, H, I, J | 2026-12-30, `dd06f04` |
| 3 | Client of an openccu-lite box | `occulited/`, `internal/pairingcode/` | A, E, H, I, J | 2026-12-30, `dd06f04` |
| 4 | Connection life cycle | `ccu/`, `reliability/` | D, I, J | 2026-12-30, `dd06f04` |
| 5 | Delivery and the capture tool | `.github/`, `.githooks/`, `cmd/`, `internal/anon/`, `internal/gen/`, `hmrpctest/` | I, K | 2026-12-30, `dd06f04` |
