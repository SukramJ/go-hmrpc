# Receiver

Package `receiver` holds the callback listeners one process shares between
all of its CCU connections. A CCU interface process calls back on the URL a
client passed to `init`; with several connections in one process (several
CCUs, or several interfaces of one CCU) every callback has to reach the
connection that registered it. The receiver answers the wire through
`xmlrpc.Server`, `binrpc.Server` and `callback.NewMux`, and does the
routing, the binding and the listener hygiene around them. It is the
`receiver` package of [connection-design.md](./connection-design.md); the
`ccu` package registers its connections here.

## API

| Item | Purpose |
| --- | --- |
| `New(Config) (*Receiver, error)` | validates and binds the configured listeners; the effective ports are known from here on |
| `Config` | `XMLRPC`, `BINRPC` (`*Listen`, nil leaves a listener out), `AdvertisedHost`, `PeerAllowlist`, `MaxConnections`, `RequestLimit`, `BINRPCIOTimeout`, `ShutdownTimeout`, `Fallback`, `Logger`, `OnPeerRefused` |
| `Listen`, `PortRange` | bind host, fixed port, or an inclusive port range; `Listen.MaxConnectionsPerPeer` |
| `Receiver.Start(ctx)` | starts serving; the receiver stops when `ctx` ends or on `Close` |
| `Receiver.Close()` | graceful stop of both listeners within `ShutdownTimeout`, then forced; idempotent. See "Lifecycle" for a handler that outlives it |
| `Receiver.XMLRPCAddr()`, `BINRPCAddr()` | the bound address with the **effective** port (`netip.AddrPort`) |
| `Receiver.Register(name, h, opts...)`, `Deregister(name)` | XML-RPC route `/RPC2/<name>` to a `callback.Handler` |
| `Receiver.RegisterBINRPC(id, h, opts...)`, `DeregisterBINRPC(id)` | BIN-RPC route for one interface id |
| `WithSecretSegment(segment)` | the XML-RPC route answers on `/RPC2/<segment>` instead of `/RPC2/<name>`; see "Routing" |
| `WithObserver(Observer)` | per-route hook around every dispatched callback |
| `Receiver.XMLRPCURL(host, name)` | `http://<host>:<effective port>/RPC2/<name>`, the URL to pass to `init` |
| `Receiver.BINRPCURL(host)` | `xmlrpc_bin://<host>:<effective port>` |
| `Receiver.AdvertisedHost(ctx, peer)` | `Config.AdvertisedHost`, or the local address the system routes toward `peer` |
| `Receiver.Stats()` | routes, request and unroutable counters, open BIN-RPC connections, started, and why a listener accepts no callbacks now (`XMLRPCError`, `BINRPCError`) |
| `ValidName(name)` | whether `name` can be an XML-RPC route |
| `ErrNoRoute`, `ErrInvalidName`, `ErrRouteExists`, `ErrListenerDisabled`, `ErrNoPortInRange`, `ErrStarted`, `ErrClosed`, `ErrNoHost` | sentinels |

## Routing

**XML-RPC** is routed by the request path. `/RPC2/<name>` goes to the route
registered under `name`; exactly one segment is accepted, and it must
consist of letters, digits, `-` and `_`. The name is a path segment of the
URL announced in `init`, and that character set survives a URL verbatim, so
the announced URL and the matched route are the same string; it also keeps
`/RPC2/..`, `/RPC2/%2e%2e` and an encoded slash (`/RPC2/a%2fb`) away from
every route. The bare root `/` goes to the only route when exactly one is
registered and is answered 404 otherwise. A route registered with
`WithSecretSegment` answers on that segment only, neither on its name nor on
the bare root; its name stays its key for `Deregister`, the observer and
`Stats`, and a segment that is another route's segment or name is refused
with `ErrRouteExists`. A path outside `/` and `/RPC2/` is
served by `Config.Fallback`, or answered 404. An unroutable callback is
answered 404 and logged at warn: a callback nobody takes must not look like
a quiet channel. The log line names the peer and leaves out what follows
`/RPC2/`, which can be the secret segment of a route that is not registered
yet or no longer.

**BIN-RPC** is routed by the interface id, the first argument of a
callback that is not a `system.*` method (the id the client passed to `init`):

| Call | Routing |
| --- | --- |
| `system.multicall` | unwrapped first: each `{methodName, params}` entry is routed by its own first parameter, so one batch may serve several routes. A sub-call that fails, an unknown id included, is answered with a fault struct in its slot and the others proceed. A void result is answered `true`, as `hmrpc.Mux` does. A malformed envelope or entry (not an array, not a struct, no `methodName`) faults the whole batch; an entry without `params` is a call without parameters. An answer that grows beyond `binrpc.MaxMessageSize` faults the batch, and its remaining sub-calls do not run. Failed sub-calls are logged at warn in one record per request, with their number and the first of them. |
| `system.listMethods`, `system.methodHelp`, `system.methodSignature` | need no id; answered from the callback method set, which is the same for every route |
| anything else | `params[0]` must be a string naming a registered id |

A call without parameters, with a first parameter that is not a string, or
with an id no route is registered for is answered with fault -1
(`hmrpc.FaultGeneral`); the message names the method and the cause, the
last one wrapping `ErrNoRoute` (`binrpc event: receiver: no route
registered: <id>`). CUxD reports its events as `system.multicall` batches
([callback.md](./callback.md), wire facts).

In log records and in these messages a method name, an id or a path longer
than 64 bytes is cut and followed by its full length
(`abc...(1048576 bytes)`), so neither grows with what a peer sends. Routing
compares the full text.

Registration is safe while serving. A name or id that is registered already
is refused with `ErrRouteExists`; one handler may be registered under
several ids.

## Binding

| `Listen` | Bound port |
| --- | --- |
| `Port: p` | `p`; an error when it is taken |
| `Port: 0` | a free port the operating system picks; read it back with `XMLRPCAddr` / `BINRPCAddr` |
| `PortRange: {Lo, Hi}` | the first free port of `[Lo, Hi]`, scanned upwards; wins over `Port`; `ErrNoPortInRange` when none is free |

There is no implicit default port: a consumer that wants the customary
8120 / 8129 passes them. Both listeners accept a range. The URL methods
always carry the effective port, so a range or a zero port never leaks into
an announced URL. When the second listener cannot bind, `New` closes the
first.

The host in a callback URL is the one the CCU reaches this process at,
which is not the bind host behind NAT or in a container. `XMLRPCURL` and
`BINRPCURL` take it per call, because a process serving a CCU on the same
host and one on the LAN announces loopback to the first and its LAN address
to the second; an empty host takes `Config.AdvertisedHost`.
`AdvertisedHost(ctx, peer)` returns that configured host or, without one,
the local address of the route toward `peer`, found by connecting a UDP
socket without sending. An IPv6 host is bracketed in the URL.

## Listener hygiene

- **Peer allow-list.** `Config.PeerAllowlist` is called once per
  connection, so a CCU added while the process runs is admitted without a
  restart. A refused peer is closed before a byte is read: in the accept
  path for XML-RPC, through `binrpc.WithPeerFilter` for BIN-RPC. IPv4-mapped
  IPv6 addresses are unmapped first. Nil, or no prefixes, admits every peer.
  The callback protocols carry no authentication; for BIN-RPC, which has no
  path, this list is the only protection against callbacks from other hosts
  ([ccu.md](./ccu.md), "Callbacks from other hosts").
- **Refused peers.** `Config.OnPeerRefused`, when set, is called once per
  refused connection with a `RefusedPeer`: the peer's address and port
  (unmapped), the listener (`ListenerXMLRPC`, `ListenerBINRPC`) and the
  time. It runs on the accepting goroutine and must not block. The two
  listeners call it from their own goroutines, so it must be safe for
  concurrent use. The receiver neither rate-limits nor deduplicates: a retrying peer or a port
  scan produces one call per connection, and counting and judging them is
  the consumer's.
- **Browsers.** An XML-RPC callback with an `Origin` or a `Sec-Fetch-Site`
  header is answered 403 ([xmlrpc.md](./xmlrpc.md), "Errors").
  `Config.Fallback` is not affected.
- **Connection cap.** `Config.MaxConnections` caps each listener. Accept
  waits for a free slot; a refused peer never holds one.
- **Connection cap per peer.** `Listen.MaxConnectionsPerPeer` caps what one
  source address holds on that listener, so that one host cannot take every
  slot and keep the others out. A connection above it is closed at once; the
  first one is logged at warn, further ones at debug until the address holds no
  connection any more. Unset, there is no such cap. Every CCU behind one NAT
  address counts as one peer.

  | Peer | Most connections at once | Same, events answered after 3 s |
  | --- | --- | --- |
  | HmIP-RF, VirtualDevices | 1 each | 1 each |
  | rfd (BidCos-RF) | 3, after `init`; 1 between | 3 |
  | CUxD (BIN-RPC) | 2 | 30 under 30 pings, 60 under 60 |

  Counted at the socket on one OpenCCU, one callback URL per process, with one
  and with two interface ids on it, under 30 pings at once per id. hs485d was
  not there to count. rfd and hs485d keep one connection open for the events of
  each registered URL (OpenCCU-Base `src/libhsscomm/HSSManager.cpp:271-275`,
  `src/libhsscomm/HSSXmlRpcEventDispatcher.cpp:32`,
  `src/libXmlRpc/src/XmlRpcClient.cpp:81`) and open further ones for the
  inventory calls after `init` (`src/libhsscomm/HSSManager.cpp:135`,
  `:149-166`).

  So on the XML-RPC listener a cap needs room for about three connections per
  interface process and URL. **On the BIN-RPC listener a cap loses events**
  once the handler is slower than CUxD sends: CUxD did not repeat an event
  whose connection was closed. With a cap of 5 and events answered after 1 s,
  6 of 16 arrived; without a cap all 16. `Config.MaxConnections` makes them
  wait instead.
- **Limits and timeouts.** `Config.RequestLimit` bounds a request on both
  listeners, and with it the number of sub-calls in a batch, which has no
  limit of its own. An answer is bounded by 10 MiB on both. The XML-RPC listener reads headers within 5 s, a request within
  30 s, writes within 30 s and keeps an idle connection 60 s; BIN-RPC uses
  `Config.BINRPCIOTimeout` (default `binrpc.DefaultServerIOTimeout`) per
  read, write and idle wait, and keeps a connection open across requests.

## Observer

`WithObserver` attaches an `Observer` to one route.
`CallbackStarted(route, method)` runs before the handler, so a connection
can stamp the freshness of its interface before the callback is processed;
`CallbackFinished(route, method, d, err)` runs after it with the handler's
error. An XML-RPC route observes one call per request, a `system.multicall`
included; a BIN-RPC route observes every routed call, each sub-call of a
batch on its own. A callback no route takes is not observed; `Stats`
counts it.

## Handlers

The process that calls back waits for the answer and sends this client
nothing else meanwhile: rfd and VirtualDevices 10 s, HmIP-RF 30 s
([ccu.md](./ccu.md), "Wire facts"). After that rfd sends the events again while
the handler still works on them, and drops later ones. A handler that stores
or forwards an event hands it on and returns. One that took 10 s or longer is
logged as a warning.

A handler that panics costs that one call: it is answered with a fault, in a
`system.multicall` only that sub-call, the later ones still run, and the panic
is logged as an error with its stack. Left unanswered, rfd would send the
whole batch again (OpenCCU-Base `src/libXmlRpc/src/XmlRpcClient.cpp:456-462`).
A panic in the `Observer` or in `OnPeerRefused` is logged; one in
`PeerAllowlist` also refuses the peer.

Records that can come with every callback (an unrouted path or id, a failed
sub-call, a slow handler, a full connection limit) are logged at once the first time
and then once per hour with the number left out (`not_logged_since`). `Stats`
counts the unrouted ones.

## Lifecycle

`New` binds. `Start(ctx)` starts one serving goroutine per listener (each
serves its connections on goroutines of its own) and a watcher that calls
`Close` when `ctx` ends. `Close` stops accepting, closes idle connections,
lets requests in flight finish within `ShutdownTimeout` (default 5 s), then
closes the rest and ends the context of their handlers. Both listeners have
the whole time. A handler that ignores its context is not waited for: when the
error names a forced shutdown, one may still run.

A listener that fails is not given up: a shortage of descriptors or buffers
is waited out (5 ms doubling to 1 s), and a socket that is gone is bound again
at the same address (100 ms doubling to 30 s), until `Close`. It is logged as
an error once and as a record when callbacks arrive again; `Stats` tells in
between. `Close` without `Start` releases
the ports. Pinned by `TestCloseLeavesNoGoroutine`,
`TestCloseForcesAHandlerThatOutlivesTheTimeout` and
`TestStartContextEndStopsTheReceiver`.

## Golden replay

`TestGoldenXMLRPCCallbacksReachTheirRoute` posts every captured XML-RPC
callback (BidCoS-RF, HmIP-RF, VirtualDevices) to `/RPC2/<process>`, one
route per process, and checks the captured answer bytes and that each
callback reached its own route only.
`TestGoldenBINRPCCallbacksReachTheirRoute` replays rfd's and CUxD's
captured BIN-RPC callbacks, CUxD's `system.multicall` batches among them,
on one connection to routes keyed by their interface ids.

## Coming from openccu-loom

The receiver took the place of Loom's `internal/central/rpcserver`, whose
protocol part is in `xmlrpc`, `binrpc` and `callback`;
[MIGRATION.md](../MIGRATION.md) maps each item. Where it differs from that
package as it stood before the move (openccu-loom `f83411ce^`):

| Loom | Receiver |
| --- | --- |
| `GET /health` with a JSON body on the XML-RPC listener | not served: presenting state is the consumer's. `Stats()` carries the routes and counters, `Config.Fallback` serves the path. |
| `NoCentralAssigned()` | `Stats().XMLRPCRoutes` empty |
| `Register` overwrites a registration | refused with `ErrRouteExists` |
| process-wide `CallbackObserver` keyed by route | `WithObserver` per route; it gets the method and the error, and is called before dispatch |
| XML-RPC observation counted HTTP status ≥ 400 as failed | the handler's error is passed; a request that fails before dispatch (decode, size) is not observed |
| BIN-RPC answered only `system.listMethods` without an id, with a fixed list | the three introspection methods, from the callback method set |
| BIN-RPC unknown method: fault -1 | fault -32601 (`hmrpc.FaultMethodNotFound`) from the route's mux |
| BIN-RPC void multicall sub-call answered nil | answered `true` |
| port range configurable for XML-RPC only | for both listeners |
| `http://%s:%d` with the host as given | IPv6 hosts bracketed |
| logger defaulting to `slog.Default()` | no logger logs nothing |
