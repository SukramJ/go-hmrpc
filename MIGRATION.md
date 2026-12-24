# Migrating openccu-loom to go-hmrpc

This module's code comes from openccu-loom's `internal/client/transport/*`,
`internal/client/reliability`, `pkg/hmreliability` and the protocol part of
`internal/central/rpcserver`
([ADR 0093](https://github.com/SukramJ/openccu-loom/blob/main/docs/adr/0093-homematic-rpc-shared-module.md)).
The tables map each Loom symbol to its counterpart here. "Stays in Loom"
marks what the module leaves to its consumer: configuration, TLS
construction, metrics, ReGa scripts. Callback routing, port binding, retry
and connection supervision are in the module, with values the consumer sets.

Two changes run through every table:

- **Options instead of `Config` structs.** Clients take the endpoint as the
  first argument and functional options after it.
- **Variadic parameters.** `Call(ctx, method, params []Value)` becomes
  `Call(ctx, method, params ...value.Value)`; every client implements
  `hmrpc.Caller`.

## Shared types (`pkg/hmerr`, `pkg/interfaces`)

| Loom | go-hmrpc |
| --- | --- |
| `hmerr.ErrAuthFailure`, `ErrPermissionDenied`, `ErrNoConnection`, `ErrReplyLost`, `ErrClientException`, `ErrInternalBackendException`, `ErrUnsupported`, `ErrUnencodableString` | the same names in `hmrpc` ([docs/errors.md](./docs/errors.md)) |
| — | `hmrpc.ErrMalformed` (new; wraps `ErrClientException`) |
| `hmerr.ErrCircuitBreakerOpen` | `reliability.ErrCircuitOpen` ([docs/reliability.md](./docs/reliability.md)) |
| `hmerr.ErrScopeMissing`, `hmerr.ScopeMissingError` | `hmrpc.ErrScopeMissing`, `hmrpc.ScopeMissingError`; `occulited` aliases both |
| `hmerr.Context`, `hmerr.ContextualError` | `hmrpc.Context`, `hmrpc.ContextError`; read with `hmrpc.ErrorContext` |
| `hmerr.XMLRPCFault`, `hmerr.XMLRPCFaultCode` | `hmrpc.Fault`, `hmrpc.FaultCode` |
| `hmerr.FaultFromError` | `hmrpc.FaultFrom` |
| `interfaces.TransportObserver` (`OnRequestStart` / `OnRequestEnd`) | `hmrpc.Observer` (`Start` / `End`) |

## `internal/client/transport/xmlrpc`

| Loom | go-hmrpc |
| --- | --- |
| `value.go`: `Value`, `Kind`, `NilValue`, `IntValue`, `BoolValue`, `StringValue`, `DoubleValue`, `DateTimeValue`, `Base64Value`, `ArrayValue`, `StructValue` | package `value`: `Value`, `Kind`, `Nil`, `Int`, `Bool`, `String`, `Double`, `DateTime`, `Base64`, `Array`, `Struct` |
| `extract.go`: `AsInt`, `AsBool`, `AsString`, `AsDouble`, `AsTime`, `AsBytes`, `AsStruct`, `AsArray`, `AsStrings`, `StructField[T]` | `value.AsInt`, …, `value.AsStrings`, `value.Field[T]` |
| `extract.go`: `AsInt32` | `value.AsInt` (no 32-bit variant) |
| `message.go`: `MethodCall`, `MethodResponse`, `EncodeCall`, `EncodeResponse`, `DecodeCall`, `DecodeResponse`, `MarshalBytes`, `DefaultResponseLimit` | the same names in `xmlrpc`; `MethodResponse.Fault` is an `*hmrpc.Fault` |
| `decode.go`: `DecodeValue`, `MaxDecodeDepth` | `xmlrpc.DecodeValue`, `xmlrpc.MaxDecodeDepth` |
| `value.go`: `ISO8601CompactLayout` | `xmlrpc.ISO8601CompactLayout` |
| `client.go`: `NewClient(Config)` | `xmlrpc.NewClient(rawURL, ...Option)` |
| `Config.URL` | first argument of `NewClient` |
| `Config.Username`, `Config.Password` | `WithBasicAuth` |
| `Config.HTTPClient` | `WithHTTPClient` |
| `Config.InsecureSkipVerify` | stays in Loom: build the `*http.Client` and pass it with `WithHTTPClient` |
| `Config.ResponseLimit` | `WithResponseLimit` |
| `Config.Interface` | `WithInterface` |
| `Config.Observer` | `WithObserver` |
| `Config.Host` | none: the host is taken from the URL |
| `Config.Logger` | none: the client does not log |
| `DefaultTimeout` (30 s) | `xmlrpc.DefaultTimeout` (60 s); a context deadline still applies |
| `mux.go`: `Mux`, `NewMux`, `Handle`, `Methods` | `hmrpc.Mux`, `hmrpc.NewMux`, `Mux.Handle`, `Mux.Methods` |
| `mux.go`: `MethodHandler` | `hmrpc.MethodFunc` |
| `mux.go`: `HandleFallback(MethodHandler)` | `Mux.HandleFallback(hmrpc.Handler)` |
| `mux.go`: `Dispatch` | `Mux.ServeRPC` |
| `mux.go`: `RegisterSystemMethods` | registered by `hmrpc.NewMux` itself |
| `handler.go`: `Handler`, `NewHandler`, `RequestLimit`, `DefaultRequestLimit` | `xmlrpc.NewServer(h, ...ServerOption)`, `WithRequestLimit`, `xmlrpc.DefaultRequestLimit` |
| `handler.go`: `Handler.Logger` | `xmlrpc.WithLogger` |
| — | `hmrpc.Multicall`, `hmrpc.MulticallFlat` (new) |

## `internal/client/transport/binrpc`

| Loom | go-hmrpc |
| --- | --- |
| `client.go`: `NewClient(Config)` | `binrpc.NewClient(addr, ...Option)` |
| `Config.Addr` | first argument of `NewClient` |
| `Config.Dialer` (`*net.Dialer`) | `WithDialer(binrpc.Dialer)`; `net.Dialer.DialContext` has that shape |
| `Config.DialTimeout`, `Config.IOTimeout` | `WithDialTimeout`, `WithIOTimeout` |
| `Config.Interface`, `Config.Observer` | `WithInterface`, `WithObserver` |
| `Config.Logger` | none: the client does not log |
| — | `WithResponseLimit` (new) |
| `DefaultDialTimeout`, `DefaultIOTimeout` | the same names in `binrpc` |
| `encode.go`: `WriteRequest`, `WriteResponse`, `WriteFault(*hmerr.XMLRPCFault)` | `binrpc.WriteRequest`, `WriteResponse`, `WriteFault(*hmrpc.Fault)` |
| `decode.go`: `Request`, `Response`, `ReadRequest`, `ReadResponse` | the same names in `binrpc`; `Response.Value` / `Response.Fault` |
| `server.go`: `NewServer(ServerConfig)` binding `Addr` | `binrpc.NewServer(h, ...ServerOption)` and `Server.Serve(ln)` on a listener the caller opens |
| `ServerConfig.Mux`, `Server.Mux()` | the `hmrpc.Handler` passed to `NewServer`, usually `callback.NewMux(h)` |
| `ServerConfig.Logger`, `ServerConfig.IOTimeout` | `WithLogger`, `WithServerIOTimeout` |
| `Server.Addr()` | `ln.Addr()` of the caller's listener |
| `Server.Serve(ctx)`, `Server.Close()` | `Server.Serve(ln)`, `Server.Shutdown(ctx)`, `Server.Close()` |
| one request per connection | any number of requests per connection, in sequence (`binrpc.Server`; OpenCCU-Base `src/libXmlRpc/src/XmlRpcClient.cpp:81`, `:552`) |

## `internal/client/transport/jsonrpc`

| Loom | go-hmrpc |
| --- | --- |
| `client.go`: `New(Config)` | `jsonrpc.NewClient(endpoint, ...Option)` |
| `Config.Endpoint` | first argument of `NewClient` |
| `Config.Username`, `Config.Password` | `WithCredentials` |
| `Config.HTTPClient`, `MaxConcurrent`, `Logger`, `Observer`, `Host`, `ResponseLimit` | `WithHTTPClient`, `WithMaxConcurrent`, `WithLogger`, `WithObserver`, `WithHost`, `WithResponseLimit` |
| `DefaultMaxConcurrent`, `DefaultTimeout`, `DefaultResponseLimit` | the same names and values in `jsonrpc` |
| `Call(ctx, method, map[string]any, out, ...CallOption)`, `CallOption`, `RepeatAfterLostReply` | `Client.Call(ctx, method, jsonrpc.Params, out, ...CallOption)`, the same option |
| `Login`, `Logout`, `Renew`, `EnsureSession`, `SessionID`, `IsActivated`, `CheckSupportedMethods`, `IsMethodSupported` | the same methods |
| `methods.go`: the typed methods (`GetDeviceDetails`, `GetAllRoomsRaw`, `SetLinkInfo`, `SetSystemVariable`, …), `DeviceDetail`, `RoomEntry`, `SubsectionEntry` | the same names in `jsonrpc` |
| — | `jsonrpc.Error` with `CodeAccessDenied`, `CodeMethodNotFound`, `CodeMissingArgument`, `CodeInternalError`; `Methods`, `Lookup` (the CCU's method table); `RunScript`, `RunScriptJSON`, `Substitute` (new) |
| `internal/client/rega`: the embedded scripts and their runner | stays in Loom; it can run its scripts through `jsonrpc.RunScript` |

## `internal/client/transport/occulited`

| Loom | go-hmrpc |
| --- | --- |
| every file (`auth`, `client`, `events`, `faults`, `meta`, `metastream`, `notices`, `pairing`, `paramsets`, `sse`, `supervisor`, `system`, `upnp`, `version`) | package `occulited`, the same file set ([docs/occulited.md](./docs/occulited.md)) |

## `internal/central/rpcserver`

| Loom | go-hmrpc |
| --- | --- |
| `handlers.go`: `Handlers` | `callback.Handler`; `NewDevices` takes and `ListDevices` returns `[]value.Value`, `Error` returns nothing, `FirmwareUpdateStatusChanged` unchanged |
| `handlers.go`: `asFault` | `hmrpc.FaultFrom` |
| `handlers.go`: `ErrNoHandlers` | `receiver.ErrNoRoute` |
| `errorcode.go`: `decodeErrorCode` | inside `callback.NewMux` |
| the callback method table both listeners register; `BINRPCSupportedMethods` | `callback.NewMux(h)`; `Mux.Methods()` |
| `xmlrpc_server.go`: `NewXMLRPCServer`, `XMLRPCConfig.Addr`, `Serve`, `Addr` | `receiver.New(Config{XMLRPC: &Listen{…}})`, `Receiver.Start` / `Close`, `Receiver.XMLRPCAddr` |
| `xmlrpc_server.go`: routing by `/RPC2/<central_name>`, the bare-root fallback, `Register`, `Deregister` | `Receiver.Register` / `Deregister`; a duplicate name is refused (`receiver.ErrRouteExists`) |
| `xmlrpc_server.go`: `NoCentralAssigned`, the `/health` counters | `Receiver.Stats` |
| `xmlrpc_server.go`: `GET /health` JSON page | stays in Loom, served through `receiver.Config.Fallback` |
| `xmlrpc_server.go`: protocol handling | `xmlrpc.NewServer(callback.NewMux(h))`, inside the receiver |
| `binrpc_server.go`: `NewBINRPCServer`, `Serve`, `Close`, `Addr`, `ActiveTasksCount` | `receiver.New(Config{BINRPC: &Listen{…}})`, `Receiver.Start` / `Close`, `Receiver.BINRPCAddr`, `Stats().BINRPCConnections` |
| `binrpc_server.go`: routing by interface id, `system.multicall` unwrapping, `Register`, `Deregister` | `Receiver.RegisterBINRPC` / `DeregisterBINRPC` |
| `binrpc_server.go`: protocol handling | `binrpc.NewServer`, inside the receiver |
| `BINRPCConfig.IOTimeout`, `Logger` | `receiver.Config.BINRPCIOTimeout`, `Logger` |
| `XMLRPCConfig` / `BINRPCConfig` `MaxConnections`, `PeerAllowlist`, `ShutdownTimeout` | `receiver.Config.MaxConnections`, `PeerAllowlist`, `ShutdownTimeout` |
| `listener.go`: accept-retry backoff | built into `binrpc.Server.Serve`; `http.Server` for XML-RPC |
| `listener.go`: `PeerAllowlist`, `peerFilterListener`, `limitListener` | `receiver.Config.PeerAllowlist` (the source of the prefixes stays in Loom), `MaxConnections` |
| `portbind.go`: `PortRange`, `NewPortRange`, `ErrNoPortInRange` | `receiver.PortRange` in `Listen`, `receiver.ErrNoPortInRange`; the range now works for BIN-RPC too |
| `metrics.go`: `CallbackObserver` | `receiver.Observer` per route (`WithObserver`); mapping it onto Loom's metrics stays in Loom |
| `adapter/ccu_wiring.go` and `cuxd_wiring.go`: callback URL `http://<host>:<port>/RPC2/<name>`, `xmlrpc_bin://<host>:<port>` | `Receiver.XMLRPCURL`, `Receiver.BINRPCURL` |
| `cmd/openccu-loom`: `callbackHostFor` (public host, else the egress address toward the CCU) | `Receiver.AdvertisedHost` |

## What stays in Loom

Choosing the connection name and the interface id format, translating the
`callback.*`, `reliability.*` and `centrals[].*` configuration into
`ccu.Config`, TLS construction, the ReGa script library
(`internal/client/rega`), callback metrics and the `/health` page, the
command and in-flight trackers that wait for a written value's echo, and
everything above the wire: typed backend operations and the domain model
([docs/connection-design.md](./docs/connection-design.md)).

## `internal/client/reliability` and `pkg/hmreliability`

| Loom | go-hmrpc |
| --- | --- |
| `CircuitBreaker`, `NewCircuit`, `IsWireFailure` | `reliability.Breaker`, `NewBreaker`, `IsWireFailure`; a fault never counts as a wire failure |
| `Retrier`, `RecoveryWaiter` | `reliability.Retrier`, `RecoveryWaiter` |
| `CommandThrottle` | `reliability.Throttle` |
| `Coalescer`, `MakeCoalesceKey` | `reliability.Coalescer`, `CoalesceKey`; only methods the catalogue marks as reads |
| `classifier.go`: `ClassifyMethod`, `RepeatableAfterLostReply` | removed: the catalogue's `Effect` and `ResendSafe` answer both |
| the call chain in `interface_client.go` `Call` | `reliability.Wrap` |
| `hmreliability` defaults | `reliability.DefaultPolicy()` with the values Loom runs with; the burst guard is off |

## Connection supervision (`internal/client`, `internal/central/adapter`, `internal/central/coordinators`)

| Loom | go-hmrpc |
| --- | --- |
| `adapter/ccu_readiness.go`: `waitReady`, `probeCCUReady`, `newReconnectReadinessGate` | `ccu.Connection` boot gate (`Policy.Readiness.BootTimeout`) and the recovery stage `readiness` (`Readiness.RecoveryTimeout`) |
| `adapter/ccu_wiring.go`: `gatedCentralBringUp` (readiness, then hub names, then devices) | readiness, then `Hooks.BeforeRegister`, then registration |
| `adapter/ccu_wiring.go`: activation `Deinit` → `Init`, `ensure*ClientState`; `adapter/xmlrpc_announcer.go` | `ccu` registration: `deinit`, then `init(url, id)`; state `Registering` → `Connected` |
| `adapter/interface_id.go`: `InitInterfaceID` | `ccu.Config.InterfaceID` (Loom passes its `loom-…` format; the default is `ccu.DefaultInterfaceID`) |
| `adapter/shutdown_deinit.go` | `Connection.Close` (`Policy.DeinitTimeout`) |
| `interface_client.go`: `RecordPing` / `RecordPong`, `missedPongThreshold`, `NotifyCallback`, `IsCallbackAlive`, `callbackFreshness`; `FormatPingCallerID` / `ParsePingCallerID` | `ccu` supervision: ping with the interface id, only the own PONG counts (`Supervision.MissedPongs`, `CallbackFreshness`); no token in the caller id |
| `adapter/callback_handlers.go`: `noteCallbackAndRoutePong`, `noteAlive` | the connection's callback dispatch; PONGs never reach `Config.Handler` |
| `adapter/connectivity_probe.go` (membership in `Interface.listInterfaces`) | `ccu` interface-list probe (`Supervision.DisableInterfaceListProbe`) |
| `adapter/rega_liveness.go` probe | `ccu.ReGaLivenessChanged` (`Supervision.ReGaLivenessInterval`); publishing hub availability stays in Loom |
| `jobs.go` `central.check_connection` | the connection's own check loop (`Supervision.CheckInterval`) |
| `coordinators/connection_recovery.go`, `recovery_stages.go`: attempts, backoff, heartbeat, stages | `ccu` recovery: stages `readiness`, `probe`, `cooldown`, `register`, `after_reconnect`; `Policy.Recovery` |
| `adapter/recovery_load_data.go` (hub refresh, value reseed) | stays in Loom, run from `Hooks.AfterReconnect` |
| `state_machine.go`: `ClientState` | `ccu.State` per interface, reported as `ccu.StateChanged` |
| `adapter/reconnector.go` (REST reconnect) | `Connection.Reconnect` |
| `ClientStateChangedEvent`, `ConnectionLostEvent`, `PingPongMismatchEvent`, `Recovery*Event`, `CircuitBreakerStateChangedEvent`, `RequestCoalescedEvent`, `CentralReadinessChangedEvent` | `ccu.StateChanged`, `ConnectionLost`, `PongMissed`, `Recovery*`, `CircuitChanged`, `CallCoalesced`, `ReadinessChanged`; Loom maps each onto its `hmevent` type in a thin `ccu.Watcher` |
