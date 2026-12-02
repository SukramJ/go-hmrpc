# BIN-RPC

Package `binrpc` implements BIN-RPC: the codec, a `Client` and a `Server`.
BIN-RPC carries the same calls as XML-RPC (method name, parameter list, one
result or a fault) in a compact binary envelope over raw TCP. CUxD speaks it,
and a CCU interface process accepts it for callbacks registered with an
`xmlrpc_bin://` URL. Values are the model of package `value`, shared with
`xmlrpc`.

The package does not route, retry or pick ports. A `Server` serves one
`hmrpc.Handler`; telling registrations apart by interface id is the
embedding application's (package `callback` passes the id to every
callback). The dialer, the listener and the peer policy come from the
caller.

## API

| Item | Purpose |
| --- | --- |
| `NewClient(addr, ...Option)` | client for `host:port`; implements `hmrpc.Caller`, safe for concurrent use |
| `Client.Call(ctx, method, params...)` | one call; every call opens a fresh TCP connection and closes it after the response |
| `WithDialer`, `WithDialTimeout`, `WithIOTimeout`, `WithInterface`, `WithObserver`, `WithResponseLimit` | client options; defaults `DefaultDialTimeout` (5 s), `DefaultIOTimeout` (15 s, when the context has no deadline), `MaxMessageSize` (10 MiB) |
| `NewServer(h, ...ServerOption)`, `Server.Serve(ln)` | serves every accepted connection on its own goroutine; closes `ln` in every case |
| `Server.Shutdown(ctx)`, `Server.Close()`, `Server.ActiveConnections()` | graceful and immediate stop; `Serve` then returns `ErrServerClosed` |
| `WithLogger`, `WithMaxConnections`, `WithPeerFilter`, `WithRequestLimit`, `WithServerIOTimeout` | server options; default `DefaultServerIOTimeout` (15 s), no connection cap, every peer admitted |
| `WriteRequest`, `WriteResponse`, `WriteFault`, `ReadRequest`, `ReadResponse` | the codec on its own |

`system.multicall` and the introspection methods are the handler's to serve;
`hmrpc.Mux` serves them.

## Wire facts

| Fact | Witness |
| --- | --- |
| Big-endian. Every message starts with the 8-byte header `'B' 'i' 'n' <type:u8> <payloadSize:u32>`; the type byte is 0x00 for a request, 0x01 for a response, 0xFF for a fault. | OpenCCU-Base `src/libXmlRpc/src/XmlRpcServerConnection.cpp:35` (signature), `src/libXmlRpc/src/XmlRpcClient.cpp:477-479` (fault byte, length); cited in `binrpc/doc.go:17-21` |
| A request payload is the method name as a length-prefixed string without a type tag, a u32 parameter count, the parameters. A response payload is one value; a fault payload is a struct with `faultCode` (int) first and `faultString` (string) second. | `binrpc/doc.go:21-24` |
| Value tags: 0x001 int (i32), 0x002 bool (u8, non-zero is true), 0x003 string (u32 length, ISO-8859-1 bytes), 0x004 double, 0x100 array, 0x101 struct. | OpenCCU-Base `src/libXmlRpc/src/XmlRpcValue.cpp:84-91`; cited in `binrpc/doc.go:26-34` |
| A double is an i32 mantissa and an i32 exponent, `mantissa * 2^exponent / 2^30`, with the firmware's truncation toward zero, not a floor. | OpenCCU-Base `src/libXmlRpc/src/XmlRpcValue.cpp:670` (encode), `:657` (decode); cited in `binrpc/encode.go:222-241` |
| BIN-RPC has no nil tag: `value.Nil` and a nil result are sent as an empty string and decode as an empty `value.String`. | `binrpc/doc.go:39-41` |
| `value.DateTime` and `value.Base64` are refused on encode with `hmrpc.ErrUnsupported` and their tags rejected on decode; the firmware defines tags 0x005 and 0x006 for them, which this package does not carry yet. Non-finite doubles are refused both ways. | `binrpc/doc.go:41-46`; OpenCCU-Base `XmlRpcValue.cpp:88-89` |
| Strings are ISO-8859-1; a character outside it is refused with `hmrpc.ErrUnencodableString`. | `binrpc/doc.go:48-50` |
| CUxD closes its end after one request/response cycle, so the client dials per call. | `binrpc/client.go:87-89` |
| The CCU's own BIN-RPC client keeps its socket open across calls, so the server answers any number of requests per connection until the peer closes or the I/O timeout lapses. A server that closes after the first request turns every later call on that socket into a failed write and a reconnect, or a lost event. | OpenCCU-Base `src/libXmlRpc/src/XmlRpcClient.cpp:81`, `:552`; cited in `binrpc/server.go:104-111` |
| Nesting deeper than `MaxDecodeDepth` (64) and a payload above `MaxMessageSize` (10 MiB) are refused. | `binrpc` constants |

There is no golden BIN-RPC capture in `hmrpctest/golden/` yet; the wire
facts above rest on the cited OpenCCU-Base sources and the package's codec
tests.

## Errors

Every error of `Client.Call` is a `*hmrpc.ContextError` with protocol
`hmrpc.BINRPC`.

| Condition | Error |
| --- | --- |
| fault frame | `*hmrpc.Fault` (matches `ErrClientException`) |
| frame that violates the protocol | `ErrMalformed` |
| transport failure before the request frame was written in full | `ErrNoConnection` |
| transport failure after it | `ErrReplyLost` (wraps `ErrNoConnection`) |
| `value.DateTime`, `value.Base64` | `ErrUnsupported`, nothing dialled |
| string outside ISO-8859-1 | `ErrUnencodableString`, nothing dialled |

A request that cannot be encoded fails before anything is dialled and is not
reported to the observer. A decoder error from the underlying reader is
returned wrapped, without `ErrMalformed`. On the server side a handler error
is answered with `hmrpc.FaultFrom`.

## Example

```go
c, err := binrpc.NewClient("ccu:8701", binrpc.WithInterface("CUxD"))
if err != nil {
	return err
}
v, err := c.Call(ctx, "getValue", value.String("CUX2801001:1"), value.String("STATE"))

srv := binrpc.NewServer(callback.NewMux(h),
	binrpc.WithMaxConnections(64),
	binrpc.WithPeerFilter(func(a net.Addr) bool { return allowed(a) }))
ln, err := net.Listen("tcp", ":8129")
if err != nil {
	return err
}
go func() { _ = srv.Serve(ln) }()
defer srv.Shutdown(ctx)
```
