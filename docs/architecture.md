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
| `reliability` | circuit breaker, retrier, priority throttle and read coalescer, composed around any `hmrpc.Caller`; decisions rest on the catalogue (`ResendSafe`, `Effect`) and on `FaultCode.Transient` | present ([reliability.md](./reliability.md)) |
| `receiver` | the callback listeners shared by every connection of a process: XML-RPC routed by `/RPC2/<name>`, BIN-RPC routed by interface id (inside `system.multicall` too), port or port-range binding with the effective port reported, peer allow-list, connection cap, callback URLs | present ([receiver.md](./receiver.md)) |
| `ccu` | `ccu.Connection`: one CCU from configuration to supervised operation (readiness gate, `init` registration on the shared receiver, PONG and freshness supervision, staged recovery with backoff, `BeforeRegister` / `AfterReconnect` hooks, typed events to a `Watcher`) | present for CCUs with XML-RPC processes ([ccu.md](./ccu.md)); CUxD, Homegear and openccu-lite follow |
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
- `reliability` imports only `hmrpc` and `value` and wraps any
  `hmrpc.Caller`.
- `receiver` composes `callback`, `xmlrpc` and `binrpc` into the shared
  listeners and routes between registrations; it calls nothing.
- `ccu` composes `receiver`, `reliability`, `proc`, `xmlrpc`, `jsonrpc`
  and `rega` into a supervised connection; nothing below it imports it.
- Nothing imports a consumer, and nothing outside the standard library.

## The line between the module and its consumers

The module owns the CCU connection: readiness, registration, supervision,
recovery, the shared callback listeners, and call reliability (retry,
breaker, throttle, coalescing). [connection-design.md](./connection-design.md)
is the design, accepted with openccu-loom ADR 0094; the packages `ccu`,
`receiver` and `reliability` are built slice by slice.

| Concern | Where it lives |
| --- | --- |
| Which central a callback belongs to | the module routes by a name the consumer chooses; it never reads the consumer's model |
| Retry, breaker, throttle, reconnect | the module, with the consumer's numbers; defaults are openccu-loom's operating values. Retry, breaker, throttle and coalescing are in `reliability`; readiness, supervision and reconnect are in `ccu` |
| TLS, proxies, timeouts | the consumer passes an `*http.Client`, a `*tls.Config` or a dialer |
| Boot order, value reseed after a reconnect | the consumer, through the `BeforeRegister` and `AfterReconnect` hooks |
| Presenting connection state to a person | the consumer, from the typed state the module reports |
| Paramset interpretation, device semantics | the consumer's model and `go-openccu-data` |

## Errors

Every error a transport returns wraps a sentinel of the root package and
carries the transport context (protocol, method, host, interface), so a
consumer matches with `errors.Is` / `errors.As` and still sees where the
call went. [errors.md](./errors.md) lists every sentinel and fault code.
