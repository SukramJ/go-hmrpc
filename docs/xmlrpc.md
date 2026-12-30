# XML-RPC

Package `xmlrpc` speaks XML-RPC as the CCU's interface processes do: the
codec, a `Client` for calls into an interface process (HmIP-RF, BidCos-RF,
BidCos-Wired, VirtualDevices) and a `Server` for the calls a CCU sends back.
Values are the protocol-neutral model of package `value`.

The package does not route, retry or build TLS. A `Server` serves one
`hmrpc.Handler`; mounting it under several paths and telling registrations
apart is the embedding application's. Retry and circuit breaking are the
caller's; the method catalogue (`hmrpc.LookupMethod`, [methods.md](./methods.md))
says which methods are safe to resend. TLS, proxies and timeouts come with
the `*http.Client` passed to `WithHTTPClient`.

## API

| Item | Purpose |
| --- | --- |
| `NewClient(rawURL, ...Option)` | client for one endpoint, e.g. `http://ccu:2010/` for HmIP-RF; implements `hmrpc.Caller`, safe for concurrent use |
| `Client.Call(ctx, method, params...)` | one call; returns the first result parameter, `value.Nil{}` for an empty `<params/>` |
| `WithHTTPClient`, `WithBasicAuth`, `WithInterface`, `WithObserver`, `WithResponseLimit` | client options; defaults `DefaultTimeout` (60 s) and `DefaultResponseLimit` (10 MiB) |
| `NewServer(h, ...ServerOption)` | `http.Handler` that decodes a call and dispatches it to `h`, usually an `hmrpc.Mux` |
| `WithLogger`, `WithRequestLimit`, `WithAnswerLimit` | server options; default request limit `DefaultRequestLimit` (10 MiB), above it HTTP 400; default answer limit `DefaultResponseLimit` (10 MiB), above it a fault |
| `hmrpc.Mux.SetBatchAnswerLimit` | bound on the answer of one `system.multicall`, checked while it is built; default `hmrpc.DefaultBatchAnswerLimit` (10 MiB, counted as BIN-RPC) |
| `EncodeCall`, `DecodeCall`, `EncodeResponse`, `DecodeResponse`, `DecodeValue`, `MarshalBytes` | the codec on its own |
| `hmrpc.Multicall`, `hmrpc.MulticallFlat` | `system.multicall` over any `hmrpc.Caller` (root package, `rpc.go`) |

## Wire facts

| Fact | Witness |
| --- | --- |
| Requests and responses are written in ISO-8859-1, the character set the interface processes store strings in; the request carries `Content-Type: text/xml; charset=ISO-8859-1`. A string with a rune outside it fails with `hmrpc.ErrUnencodableString` before anything is sent. | package doc of xmlrpc, `xmlrpc.Client.Call`; every request under `hmrpctest/golden/xmlrpc` |
| The decoder accepts ISO-8859-1 and UTF-8 documents, an untyped `<value>text</value>` as a string, `<i4>` and `<int>`, the `<nil/>` extension and an empty `<param/>` as nil. | package doc of xmlrpc |
| Integers are 32-bit. `dateTime.iso8601` is written in the compact form without a zone (`20060102T15:04:05`); RFC 3339 is accepted on decode, unless the time has no JSON form as sent or in UTC (an offset of 24 hours, a year outside 0 to 9999). | package doc of xmlrpc, `xmlrpc.ISO8601CompactLayout` |
| Nesting deeper than `MaxDecodeDepth` (64) is refused. | package doc of xmlrpc, `xmlrpc.MaxDecodeDepth` |
| The `methodName` of a `system.multicall` entry goes out untyped, `<value>name</value>`. On a live CCU HmIP-RF and VirtualDevices left a batch whose `methodName` was a typed `<string>` without an answer and answered the same batch with the name untyped at once. Typed strings elsewhere, sub-call parameters included, are read. | the unanswered form measured by hand; the answered one in `hmrpctest/golden/xmlrpc/HmIP-RF/system.multicall_valid.request` |
| HmIP-RF and VirtualDevices answer `system.multicall` with bare results, without the one-element array the standard form wraps each result in; only `hmrpc.MulticallFlat` reads them. The BidCos processes answer in the standard form (`hmrpc.Multicall`). The two forms cannot be told apart from the answer alone, so the caller chooses. | `hmrpc.Multicall`, `hmrpc.MulticallFlat`; `TestGoldenMulticallAnswersReadFlat` in `xmlrpc/golden_test.go` |
| HmIP-RF answers a batch in which one sub-call fails with one fault for the whole batch. | `hmrpc.MulticallFlat`; `hmrpctest/golden/xmlrpc/HmIP-RF/system.multicall.response` (fault -2) |
| A `Mux` answers a void sub-call of `system.multicall` with `true`, never nil: on OpenCCU 3.89.14 HmIP-RF failed a batch answered `[[nil],[nil]]` with "Unknown type: data" ([callback.md](./callback.md)). | `hmrpc.Mux` (system.multicall); openccu-loom `3d820384` |
| An unknown method: BidCos-RF answers fault -1; HmIP-RF and VirtualDevices answer HTTP 200 with an empty body, which the client reports as `hmrpc.ErrMalformed`. | `hmrpctest/golden/xmlrpc/*/fault_unknown_method.response` and their `error` in `hmrpctest/golden/index.json` |
| lighttpd also offers the interface processes over TLS: BidCoS-RF on 42001, HmIP-RF on 42010, VirtualDevices on 49292, BidCos-Wired on 42000, ReGaHss on 41999; it forwards each to the same process as the plain port and presents the CCU's own certificate. Pass an `*http.Client` that trusts that certificate. | `TestGoldenTLSPortsServeTheSameMethods`; `hmrpctest/golden/xmlrpc/*/system.listMethods_tls.response`; OpenCCU `buildroot-external/overlay/base/etc/lighttpd/conf.d/webui_remoteapi.conf` (BidCos-Wired: the configuration only, the corpus has no BidCos-Wired capture) |
| A CCU with authentication enabled answers a call without credentials with HTTP 401 (`ErrAuthFailure`), on the interface ports (with a short `text/html` page) and on ReGaHss's 1999. A test CCU with authentication disabled accepted wrong credentials. | `hmrpctest/golden/xmlrpc/{BidCoS-RF,HmIP-RF,VirtualDevices}/noauth_system.listMethods.response` (ports 2001, 2010, 9292); 1999 and the wrong credentials measured by hand |
| An unknown device address: BidCos-RF and HmIP-RF answer fault -2. | `hmrpctest/golden/xmlrpc/{BidCoS-RF,HmIP-RF}/fault_unknown_device.response` |

Every captured request is this encoder's bytes (`TestGoldenRequestsAreThisEncodersBytes`),
and every captured answer replays through the client to the outcome recorded
at capture time (`TestGoldenResponsesReplayThroughTheClient`), both in
`xmlrpc/golden_test.go`.

## Errors

Every error of `Client.Call` is a `*hmrpc.ContextError` with protocol
`hmrpc.XMLRPC`, the method, the host and the `WithInterface` name.

| Condition | Error |
| --- | --- |
| fault answer | `*hmrpc.Fault` (matches `ErrClientException`) |
| HTTP 401 or 403 | `ErrAuthFailure` |
| HTTP 5xx | `ErrInternalBackendException` |
| any other non-2xx status | `ErrClientException` |
| response above the limit | `ErrClientException` |
| answer that does not decode | `ErrMalformed` |
| transport failure before the request was written | `ErrNoConnection` |
| transport failure after the request was written | `ErrReplyLost` |
| string outside ISO-8859-1 | `ErrUnencodableString`, nothing sent |

On the server side a handler error is answered through `hmrpc.FaultFrom`: a
`*hmrpc.Fault` passes through, anything else becomes fault -1 with the
error's text. A nil result is answered as `<nil/>`.

A request that carries an `Origin` or a `Sec-Fetch-Site` header comes from a
browser and is answered with HTTP 403 before its body is read, so a web page
open in the local network makes no calls. rfd and hs485d send neither header
(OpenCCU-Base `src/libXmlRpc/src/XmlRpcClient.cpp:402-422`); of HmIP-RF and
VirtualDevices the corpus records only that they send no `Content-Type`,
which is why that header is no criterion. A refusal is logged at warn. A
program that means to serve browsers, a simulator for one, removes both
headers in a handler in front of the server.

A request that cannot be read or decoded is answered with HTTP 400 and a
fixed text. The reason goes to the debug log; it and every decode error quote
at most 64 bytes of a value or an element name.

## Example

```go
c, err := xmlrpc.NewClient("http://ccu:2010/", xmlrpc.WithInterface("HmIP-RF"))
if err != nil {
	return err
}
v, err := c.Call(ctx, "getValue", value.String("0001D3C99C3C93:1"), value.String("STATE"))
var f *hmrpc.Fault
if errors.As(err, &f) && f.Code == hmrpc.FaultUnknownDevice {
	// unknown address
}

res, err := hmrpc.MulticallFlat(ctx, c, []hmrpc.MulticallCall{
	{Method: "getValue", Params: []value.Value{value.String("0001D3C99C3C93:1"), value.String("STATE")}},
})
```
