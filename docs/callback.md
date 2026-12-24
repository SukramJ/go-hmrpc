# Callback

Package `callback` is the method set a CCU interface process calls on a
client that registered with `init`: value events, device announcements and
the device-list request. `NewMux` turns a typed `Handler` into an
`hmrpc.Mux`, which the XML-RPC server (package `xmlrpc`) or the BIN-RPC
server (package `binrpc`) serves.

The first argument of every callback is the interface id the client passed
to `init`, so one endpoint can serve several registrations. The package does
not route between them, does not call `init`, and does not pick or bind a
port: routing, registration and the listener are the embedding
application's.

## API

| Item | Purpose |
| --- | --- |
| `NewMux(h Handler) *hmrpc.Mux` | registers every callback of `Handler`, `setReadyConfig`, and the system methods of `hmrpc.NewMux` (`system.listMethods`, `system.methodHelp`, `system.methodSignature`, `system.multicall`) |
| `Handler` | `Event`, `NewDevices`, `DeleteDevices`, `UpdateDevice`, `ReplaceDevice`, `ReaddedDevice`, `FirmwareUpdateStatusChanged`, `ListDevices`, `Error` |
| `Unimplemented` | a `Handler` that accepts every callback and knows no devices; embed it to implement only the callbacks of interest |

## Method set

| Method | Parameters | Answer |
| --- | --- | --- |
| `event` | interface id, address, parameter, value | nil |
| `newDevices` | interface id, array of device and channel descriptions | nil |
| `deleteDevices` | interface id, array of addresses | nil |
| `updateDevice` | interface id, address, hint (int) | nil |
| `replaceDevice` | interface id, old address, new address | nil |
| `readdedDevice` | interface id, array of addresses | nil |
| `firmwareUpdateStatusChanged` | interface id, address, status (int) | nil |
| `listDevices` | interface id | array of `{ADDRESS, VERSION}` structs, empty when none |
| `error` | interface id, code (int, or an int as a string), message | nil, always |
| `setReadyConfig` | interface id, address | `true` |

A call with the wrong number of parameters is answered with fault -1.

## Receive time and batch

A handler reads when the request carrying its call arrived and which
request it was from the call's context: `hmrpc.ReceivedAt(ctx)` and
`hmrpc.Batch(ctx)`. rfd and hs485d send the events queued for a client as
one `system.multicall` (OpenCCU-Base
`src/libhsscomm/HSSXmlRpcEventDispatcher.cpp:39-70`,
`src/libelvutils/Actor.cpp:62-76`), which reaches the handler as one call
per sub-call; every sub-call of one request carries the same time and
batch id, so a consumer can stamp the values that came together with one
time.

| Path | Receive time | Batch |
| --- | --- | --- |
| `receiver` (XML-RPC and BIN-RPC) | when the request was taken, before it is unrolled | per receiver, counting up from 1 |
| `hmrpc.Mux` served directly, without a receipt on the context | when `ServeRPC` was entered for the request | per `Mux` |
| openccu-lite (`ccu` with `SystemLite`) | the event's `TS`, the box's receive time, also for events replayed after a reconnect | the event's `Batch` |
| anywhere else | `ok == false` | `ok == false` |

A zero time or batch reads as absent (`ok == false`); a context stamped so is not stamped again. `hmrpc.WithReceipt` stamps one, for a
test or another receive path.

## ReGaHss as a callback receiver

ReGaHss, the CCU's own logic layer, serves the callback interface on its
XML-RPC port 1999 (TLS 41999). Its `system.listMethods` lists
`reportValueUsage`, which this package does not serve; this package also
serves `readdedDevice`, `error` and `firmwareUpdateStatusChanged`, which
ReGaHss does not list. Witness: `hmrpctest/golden/xmlrpc/ReGaHss/system.listMethods.response`,
pinned by `TestGoldenReGaHssCallbackMethods`. No capture shows an
interface process calling `reportValueUsage` on a client registered with
`init`.

## Wire facts

| Fact | Witness |
| --- | --- |
| `replaceDevice` must stay registered and listed: in the exchange after `init`, rfd and hs485d ask the client for `system.listMethods` and send a recorded replacement as `replaceDevice` only when the name is listed, otherwise as `deleteDevices` plus `newDevices`. rfd and hs485d send a replacement made while the client is registered as `replaceDevice` without that check. | OpenCCU-Base `src/libhsscomm/HSSManager.cpp:256-266`, `:325`; `src/rfd/RFManager.cpp:788-794`, `:1400`; `src/hs485d/HS485Manager.cpp:107`, `:160-165` |
| rfd and hs485d answer a `listDevices` result by announcing with `newDevices` every device whose address is missing or whose `VERSION` differs, and addresses the client lists that the process lacks with `deleteDevices` (or, for a device recorded as replaced, `replaceDevice` on the device address, when `system.listMethods` showed it). They do so only when the `listDevices` call succeeded: a transport error or a fault skips both. hs485d skips the call when `init` gets a true third argument. | OpenCCU-Base `src/libhsscomm/HSSManager.cpp:282-308`, `:310-341`, `:325-327`, `:132-146`; `src/hs485d/XmlRpcMethods.cpp:504-505`. Measured for rfd: after an answer that left out two of four devices, `newDevices` carried exactly those two with their channels; after a complete answer, none (`callback-xmlrpc/BidCoS-RF/half_newDevices`, `twourls_a_*`; `callback.TestGoldenProbeNewDevicesAfterAKnownList`) |
| rfd's and hs485d's HTTP client drops an answer without a `Content-length` header, so a callback answer must carry one; the XML-RPC server always sends it. Before it did, a `listDevices` answer of more than about 2 KiB went out chunked and so, by the source, counted as a failed call after which rfd announces nothing (`src/libhsscomm/HSSManager.cpp:132-146`, `:282`); an earlier probe run showed rfd announcing nothing, but is not kept. | OpenCCU-Base `src/libXmlRpc/src/XmlRpcClient.cpp:484`, `:507-510`; `xmlrpc.TestServerSendsContentLengthOnALargeAnswer` |
| VirtualDevices calls `setReadyConfig(interface_id, device address)` once per device at every registration, after `newDevices` and before it answers `init`, whatever `listDevices` returned; `callback.NewMux` answers `true`. HmIP-RF sent none in three registrations. That the result is ignored, that a fault ends the loop, and that a nil answer would not be read are not witnessed. | `callback-xmlrpc/VirtualDevices/half_setReadyConfig`, `twourls_*_setReadyConfig*` |
| `firmwareUpdateStatusChanged` is served so that a process sending it does not get an unknown-method fault; no capture holds the call. | not witnessed |
| `error` never returns a fault. No capture holds the call. | not witnessed |
| The `error` code is read as an integer or as an integer in a string; anything else reads as 0. Which of the two a process sends is not known. | not witnessed; `errorCode` in package callback |
| rfd and hs485d count only transport failures against a callback client: a fault answer neither counts nor resets the count. For HmIP-RF and VirtualDevices the counting is not witnessed (what they do with a client that accepts and never answers is in [ccu.md](./ccu.md), "Wire facts"), so a `Handler` should still fail only on a call it cannot accept. | OpenCCU-Base `src/libhsscomm/HSSXmlRpcEventDispatcher.cpp:73-93` |
| rfd and hs485d do not branch on the code of an unknown-method fault (`hmrpc.FaultMethodNotFound`, -32601); they only test whether the answer is a fault. | OpenCCU-Base `src/libhsscomm/HSSManager.cpp:132-139` |
| Inside `system.multicall`, a void sub-call is answered with `true`, not nil: on OpenCCU 3.89.14 HmIP-RF failed a batch answered `[[nil],[nil]]` with "Unknown type: data" and stopped calling back after three such failures. | openccu-loom `3d820384`; no capture here |
| rfd (BidCoS-RF) and CUxD call back over BIN-RPC when the client registered with an `xmlrpc_bin://` URL. HmIP-RF and VirtualDevices accept such a URL in `init` but then call back with XML-RPC over HTTP on that port. | `hmrpctest/golden/callback-binrpc/` (`not_binrpc` holds the first bytes, `POST / H`) |
| CUxD sends no callbacks to a client registered with an `http://` URL. Registered with `xmlrpc_bin://`, it neither asks for `listDevices` nor announces devices. | `callback.TestGoldenCUxDCallsBackOnlyOverBINRPC` |
| CUxD reports each `setValue` as one `system.multicall` batch. For a dimmer or blind actuator, the batch holds `SET_STATE` beside `LEVEL`, both with the new level. | `callback-binrpc/CUxD/system.multicall_2` … `_7`, `callback.TestGoldenBINRPCCallbacksReplay` |
| After `init`, rfd asks for `system.listMethods` and `listDevices` before it answers `init`. HmIP-RF answers `init` first and asks for `listDevices` and announces its devices afterwards. VirtualDevices asks, announces and calls `setReadyConfig` before it answers. | the timed probe rounds (`at_ms` in `hmrpctest/golden/index.json`, `half_*` and `twourls_*`); `callback.TestGoldenProbeInitAnswerOrder` |
| HmIP-RF and VirtualDevices announce their whole inventory with `newDevices` whatever the `listDevices` answer holds: after an answer with half of it and after one with all of it alike. rfd announces only what the answer lacks (above). | `callback-xmlrpc/HmIP-RF/half_newDevices`, `twourls_*_newDevices`, the same under `VirtualDevices/`; `callback.TestGoldenProbeNewDevicesAfterAKnownList` |
| A second `init` under an interface id already registered with another URL: rfd keeps both URLs, the PONG of a ping reaches both, and removing the first leaves the second. HmIP-RF and VirtualDevices keep only the latest URL: the first gets no further callbacks, and `init(first URL)` afterwards does not remove the second. | `callback-xmlrpc/*/twourls_*`, `xmlrpc/*/twourls_*`; `callback.TestGoldenProbeSameIDOnTwoURLs`; for rfd also OpenCCU-Base `src/libhsscomm/HSSManager.cpp:271-275`, `:346-353` |
| `ping` with an id that was never registered and `init(url)` for a URL that was never registered succeed on rfd, HmIP-RF and VirtualDevices and call nothing back: rfd answers `ping` with `[true]`, an array, HmIP-RF and VirtualDevices with `true`; `init` answers `""`. | `xmlrpc/*/unregistered_ping`, `unregistered_deinit`; `callback.TestGoldenProbeUnregisteredPingAndDeinit`; for rfd also OpenCCU-Base `src/rfd/XmlRpcMethods.cpp:1236-1237`, `src/libhsscomm/HSSManager.cpp:346-354` |
| `ping` is answered with a `PONG` event whose address is `CENTRAL`, or `CENTRAL:0` on HmIP-RF, and whose value is the pinging client's interface id. The process sends every client's PONG to all registered clients, so a client must compare the value with its own id. | `callback-xmlrpc/HmIP-RF/event` (this client's PONG) and `half_event` (another client's), `callback-xmlrpc/VirtualDevices/event` |

## Errors

A `Handler` error is answered as a fault through `hmrpc.FaultFrom`: a
`*hmrpc.Fault` passes through, anything else becomes fault -1 with the
error's text. The result of `Error` is never sent back. String arguments the
mux reads leniently (the interface id of most callbacks, addresses of
`updateDevice`, `replaceDevice`, `firmwareUpdateStatusChanged`) arrive empty
rather than faulting when the sender used another kind; `event` and
`newDevices` fault on a wrong kind.

## Example

```go
type sink struct{ callback.Unimplemented }

func (sink) Event(ctx context.Context, iface, addr, param string, v value.Value) error {
	log.Printf("%s %s %s = %s", iface, addr, param, value.Format(v))
	return nil
}

mux := callback.NewMux(sink{})
http.Handle("/RPC2", xmlrpc.NewServer(mux))           // XML-RPC callbacks
go func() { _ = binrpc.NewServer(mux).Serve(binLn) }() // BIN-RPC callbacks
```
