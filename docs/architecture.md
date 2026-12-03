# Architecture

go-hmrpc implements the wire side of the Homematic RPC interfaces and
nothing above it. This page is the package map and the line between the
module and its consumers. The decision behind it is openccu-loom
[ADR 0093](https://github.com/SukramJ/openccu-loom/blob/main/docs/adr/0093-homematic-rpc-shared-module.md).

> Status: the module is being built slice by slice. Packages marked
> *planned* do not exist yet; [`CHANGELOG.md`](../CHANGELOG.md) records
> what each release adds.

## Package map

| Package | Content | Status |
| --- | --- | --- |
| `hmrpc` (root) | error model (sentinels, `Fault`, transport context), `Observer`, the method catalogue | present: errors, faults, observer, the XML-RPC method catalogue |
| `value` | the value model shared by XML-RPC and BIN-RPC | present |
| `xmlrpc` | XML-RPC codec, client, server handler and mux | present ([xmlrpc.md](./xmlrpc.md)) |
| `binrpc` | BIN-RPC codec, client, server | present ([binrpc.md](./binrpc.md)) |
| `jsonrpc` | CCU JSON-RPC client: login, renewal, logout, method table | present ([jsonrpc.md](./jsonrpc.md)) |
| `proc` | typed client for the interface-process methods (`listDevices`, `getParamsetDescription`, `setValue`, `getLinks`, …) on top of `hmrpc.Caller`, over XML-RPC and BIN-RPC | present ([proc.md](./proc.md)) |
| `callback` | the callback interface a CCU calls (`event`, `newDevices`, `deleteDevices`, `updateDevice`, `replaceDevice`, `readdedDevice`, `listDevices`, `error`, `system.listMethods`, `system.multicall`), served over XML-RPC and BIN-RPC | present ([callback.md](./callback.md)) |
| `rega` | ReGa scripts over `/tclrega.exe` (port 8181, TLS 48181) with completion detection | present ([rega.md](./rega.md)) |
| `occulited` | openccu-lite HTTP API client, event and metadata streams, pairing code | present ([occulited.md](./occulited.md)) |
| `hmrpctest` | test doubles, the golden-fixture loader, the conformance suite | present: the golden corpus (`Exchanges`, `Golden`), `NewFixtureServer`, `Check` / `Conformance` |
| `cmd/hmrpc-capture` | capture proxy that records golden fixtures | present |
| `internal/guards` | repository guards | present |

## Layering

```
consumer (openccu-loom, godevccu, …)
   │  routing, retry policy, TLS construction, domain model
   ▼
callback ── xmlrpc ── binrpc ── jsonrpc ── occulited
   │           │         │
   └───────────┴── value ┘
               │
             hmrpc (errors, observer, catalogue)
```

- `value` and `hmrpc` import nothing else of the module.
- `binrpc` and `xmlrpc` share `value`; neither imports the other.
- `callback` depends on the two server sides; `occulited` uses the
  `xmlrpc` client for the box's RPC proxy.
- `proc` imports only `hmrpc` and `value` and works through any
  `hmrpc.Caller`; it decodes the wire shape of descriptions and leaves their
  interpretation to the consumer.
- Nothing imports a consumer, and nothing outside the standard library.

## What the module leaves to its consumers

| Concern | Why it stays outside |
| --- | --- |
| Routing a callback to one of several centrals | a multi-CCU daemon decides this by its own naming; a single-CCU program has nothing to route |
| Retry, circuit breaker, reconnect | policy; the module publishes the protocol fact (which methods are idempotent after a lost reply) in the catalogue |
| TLS, proxies, timeouts | the module takes an `*http.Client` or a dialer |
| Paramset interpretation, device semantics | the consumer's model and `go-openccu-data` |

## Errors

Every error a transport returns wraps a sentinel of the root package and
carries the transport context (protocol, method, host, interface), so a
consumer matches with `errors.Is` / `errors.As` and still sees where the
call went. [errors.md](./errors.md) lists every sentinel and fault code.
