# go-hmrpc developer documentation

| Document | Content |
| --- | --- |
| [architecture.md](./architecture.md) | package map, layering, what the module leaves to its consumers |
| [provenance.md](./provenance.md) | where a fact about the CCU comes from, and how it is cited |
| [testing.md](./testing.md) | test layers, golden fixtures, conformance suite, gates |
| [errors.md](./errors.md) | sentinels, fault codes, what "transient" means |
| [methods.md](./methods.md) | every XML-RPC / BIN-RPC method of the interface processes: processes, effect, resend safety, Homegear, arguments (generated) |
| [xmlrpc.md](./xmlrpc.md) | XML-RPC client, server and codec; multicall forms; error mapping |
| [binrpc.md](./binrpc.md) | BIN-RPC framing, value tags, client and server; error mapping |
| [jsonrpc.md](./jsonrpc.md) | the CCU's JSON-RPC API: session, dispatcher codes, ReGa scripts; error mapping |
| [rega.md](./rega.md) | ReGa scripts over `/tclrega.exe`: how a run is judged, the answer format |
| [proc.md](./proc.md) | typed client for the interface-process methods: method table with sources, decoding tolerances |
| [reliability.md](./reliability.md) | circuit breaker, retrier, throttle and coalescer around any `hmrpc.Caller`; policy defaults |
| [callback.md](./callback.md) | the callback method set a CCU calls, served over XML-RPC and BIN-RPC |
| [receiver.md](./receiver.md) | the callback listeners a process shares: routing by `/RPC2/<name>` and by interface id, port and range binding, peer allow-list, callback URLs |
| [ccu.md](./ccu.md) | `ccu.Connection`: readiness, registration, PONG supervision, staged recovery, hooks and typed events |
| [occulited.md](./occulited.md) | the openccu-lite HTTP API: proxy, event streams, metadata and system APIs; error mapping |
| [MIGRATION.md](../MIGRATION.md) | openccu-loom's transports and callback server, mapped onto this module |

