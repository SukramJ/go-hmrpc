# CCU connection

Package `ccu` turns a configuration into a working, supervised connection to
one CCU. It is the `ccu` package of [connection-design.md](./connection-design.md):
a consumer passes configuration, a callback handler, two hooks and a watcher,
and does not deal with connection problems at all. It composes
[`receiver`](./receiver.md) (callbacks), [`reliability`](./reliability.md)
(calls), [`proc`](./proc.md), [`jsonrpc`](./jsonrpc.md) and [`rega`](./rega.md).

It covers a CCU with its XML-RPC interface processes (HmIP-RF, BidCos-RF,
VirtualDevices; BidCos-Wired at its configured port and HmIP-Wired with a
configured URL, both accepted by configuration and witnessed by neither a
fixture nor a live run) and CUxD over BIN-RPC, a Homegear instance, and an
openccu-lite box.

## Systems and protocols

| Target | How it differs |
| --- | --- |
| CCU (`SystemCCU`) | the full lifecycle below |
| BIN-RPC process on a CCU (CUxD) | its URL has the scheme `xmlrpc_bin://host:port`, the notation of the CCU's own interface list. It is called over BIN-RPC, announced the receiver's BIN-RPC callback URL (`xmlrpc_bin://<host>:<port>`), and its callbacks are routed by its interface id. Credentials are not sent: BIN-RPC carries none. The receiver needs its BIN-RPC listener. |
| openccu-lite (`SystemLite`, `Config.Lite`) | nothing registers and nothing calls back: occulited holds every interface process's subscription and refuses `init` ([occulited.md](./occulited.md)). The connection reads the box's event stream instead, without an interface filter: the box applies `interface=` to interface messages too (occulited `internal/literpc/stream.go:63-68` at `818ea22`), and an unfiltered stream is what reports an interface added on the box; messages of an interface the connection does not carry are dropped, and the box's own sweep readings are left out. The first `hello` runs `BeforeRegister`, then each interface the box reports `up` or `silent` is `Connected`. The box's first answer on an interface is its first registration (`Registering`): one the box reports `down` or does not list, and one whose first inventory exchange fails, moves on to `Reconnecting` with `RecoveryStarted` (`interface_down`, `registration_failed`), as a refused `init` on a CCU does, and connects once the box reports it up; one the box has only just `added` keeps waiting for its `up`, and a stream that closes before any `hello` is no answer at all. `interface` messages move it (`down`/`removed` lost, `up` back, `restarted` read back; `added` changes nothing, since the box holds a new interface down until it publishes `up`). A closed stream loses every interface; the next `hello` brings them back; `Reconnect` treats the interface as lost and brought back. Each time an interface becomes connected, and on every read-back, the connection runs the inventory exchange rfd and hs485d run after `init` (`Handler.ListDevices`, then `NewDevices` for what the handler does not know or knows at another `VERSION`), since nothing else announces the devices a box already has. Every hello after the first, every `resync` and every `restarted` then runs `AfterReconnect`, because the stream may have missed events. A failing read-back is retried with the recovery backoff; while the interface stays connected it never makes it `Failed`. `Credentials`, `TLS` and `HTTPClient` are refused: the box client carries the token (basic auth would displace it) and the TLS pin. Calls go through the box's proxy per interface; every proxy error passes through `occulited.ClassifyFault` beneath the reliability layer, so a tier refusal reaches the caller as `hmrpc.ErrScopeMissing` and is sent once. Values arrive as JSON and are typed from the parameter's `TYPE` (below), or by `Lite.TypeValue`. `newDevices` names addresses only, so the descriptions (device, then its `CHILDREN`) are read through the proxy before `Handler.NewDevices`; an `updateDevice` without a hint is dropped; firmware messages reach a handler that implements `FirmwareStateHandler`. PONGs on the stream are dropped. `JSONRPC()` and `ReGa()` return nil. |
| Homegear (`SystemHomegear`) | one RPC server for every family, so it is listed as one interface (two interfaces with one endpoint are refused: both would register the connection's one callback URL with the same process, and a process that keys registrations by URL, as rfd does (OpenCCU-Base `src/libhsscomm/HSSManager.cpp:271-275`, `:346-347`), keeps only one of them; how Homegear keys them is not witnessed); no readiness gate, no JSON-RPC, no ReGa: lifecycle step 1, the connection-wide probes and the recovery's `readiness` stage are left out, the state goes from `Idle` straight to `Registering`, and `JSONRPC()` and `ReGa()` return nil. Every interface defaults to `DefaultHomegearURL`. Supervision and recovery are the CCU's. |

## API

| Item | Purpose |
| --- | --- |
| `New(Config) (*Connection, error)` | validates and builds the clients; sends nothing |
| `Connection.Start(ctx)` | registers the callback routes (`/RPC2/<Name>`, and the interface id of each BIN-RPC interface) and starts the connection in the background; runs until `ctx` ends (every interface is then `Stopped` and refuses calls, but stays registered at the CCU) or `Close` |
| `Connection.Close()` | stops every goroutine, sends `deinit` for every registration within `Policy.DeinitTimeout`, closes the JSON-RPC client, whose later calls fail instead of logging in again, removes the route (an openccu-lite connection has none of the three). A hook, watcher or handler that has not returned after `DeinitTimeout` is not waited for, and the error wraps `ErrStillRunning` and names it; idempotent |
| `Connection.Interface(name)` | `*proc.Client` whose calls run through `reliability` and fail at once with `ErrNotConnected` while the interface is not registered. A call that waits when the interface is lost, in the queue or for its next attempt, fails then too and is not sent after the return; one on the wire finishes |
| `Connection.Caller(name)` | the same caller as an `hmrpc.Caller`, for a method `proc` does not carry |
| `Connection.JSONRPC()`, `ReGa()` | the session-managed JSON-RPC client and the `/tclrega.exe` client, over the connection's HTTP client and credentials; nil on Homegear and openccu-lite |
| `Connection.State(name)`, `States()` | the current `State` per interface |
| `Connection.InterfaceID(name)` | the interface id announced in `init` |
| `Connection.CallStats(name)` | a `reliability.Stats` snapshot of the layer the interface's calls run through (breaker, retries, throttles, coalescer); the connection's own `init`, `deinit`, `ping` and probe bypass it |
| `Connection.Reconnect(name)` | treat a connected interface as lost, or cut a recovery wait short |
| `Connection.AddInterface(itf)`, `RemoveInterface(name)` | openccu-lite only (`ErrUnsupported` otherwise): take an interface on or off the running connection; see "Interfaces added and removed at runtime" |
| `SystemCCU`, `SystemHomegear`, `SystemLite` | the `SystemType` values |
| `Lite` | `Client` (the box's `*occulited.Client`), `Events` (heartbeat, backoff, buffer, resume position), `TypeValue` (optional replacement of the value typing) |
| `FirmwareStateHandler` | optional handler method for an openccu-lite box's firmware messages, which carry the update state as a string |
| `Config` | identity (`Name`, `InstanceID`, `InterfaceID`), target (`SystemType`, `Host`, `Interfaces`, `JSONRPCPort`, `ReGaPort`), `Credentials`, `TLS`, `HTTPClient`, `Receiver`, `CallbackHost`, `CallbackPathSecret` (see "Callbacks from other hosts"), `CallbackObserver` (a `receiver.Observer` set on every route the connection registers; ignored by an openccu-lite connection, which registers none), `Handler`, `Hooks`, `Watcher`, `Observer`, `Policy`, `Logger` |
| `Hooks` | `BeforeRegister(ctx)`, `AfterReconnect(ctx, iface)` |
| `Watcher`, `WatcherFunc` | receives every `Event`, in order, one at a time |
| `DefaultURL(host, iface, tls)` | the endpoint of an interface process on a CCU; CUxD's is `xmlrpc_bin://<host>:8701`, TLS or not |
| `DefaultHomegearURL(host, tls)` | a Homegear instance's XML-RPC endpoint: port 2001, or 2002 with TLS |
| `DefaultInterfaceID(instance, name, iface)` | `<instance>-<name>-<iface>`, the instance left out when empty or equal to the name |
| `DefaultPolicy()` | every threshold; see "Policy" |
| `Cause` | why an interface left `Connected`, never got there, or became `Failed`; see "Events" |
| `ErrNotConnected` (wraps `hmrpc.ErrNoConnection`), `ErrUnknownInterface`, `ErrNoCallbackHost`, `ErrInvalidConfig`, `ErrStarted`, `ErrClosed`, `ErrInterfaceExists`, `ErrUnsupported` | sentinels |

### Interfaces added and removed at runtime

An openccu-lite box adds and removes interfaces while it runs: when it
re-reads its interface list it publishes an `interface` message `added`
or `removed` (occulited `internal/rpcsub/rpcsub.go:433-479` at
`818ea22`); an add-on such as Logic brings its interface that way.

- `InterfaceAppeared` reports a name the box reports and the connection
  does not carry: an `added` message, a name the hello after a stream
  reconnect lists and the hello before did not, or one the box still
  lists when `RemoveInterface` took it off (it may have been removed and
  added again meanwhile; while the stream is away, the next hello reports
  it). A reconnected stream gets the hello with the box's current list
  first and then the messages it missed (occulited
  `internal/literpc/stream.go:388-415`); a replayed `added` or `removed`
  that the hello already accounts for is not reported twice. The first hello reports nothing: it is the list
  the consumer built the connection from.
- `InterfaceDisappeared` reports an interface the connection carries that
  the box no longer reports: a `removed` message, or a name the hello
  after a reconnect leaves out. The interface is lost
  (`interface_down`) and stays on the connection until `RemoveInterface`.
- `added` introduces a name. `up`, `down` and `restarted` for a name that
  neither a hello nor an `added` message introduced and the connection does
  not carry are ignored. The connection keeps at most 256 names it does not
  carry; further ones are ignored, not reported, and logged once per hello.
  The number is an operating choice far above a real box (a captured one
  lists three interfaces, `hmrpctest/golden/occulited/lite/interfaces.response`).
- Neither event changes the connection. The event carries the name only;
  whether the interface runs and which add-on provides it is
  `occulited.Client.Interfaces` (`RPCInterface.Running`, `IsAddon`).
  Which interfaces to attach is the consumer's decision.
- `AddInterface(itf)` takes `itf` as `Config.Interfaces` would (no URL;
  a name or interface id already carried is refused). On a running
  connection the interface starts `WaitingForCCU` and is judged by the
  box's latest word on it: up, silent or restarted connects it through
  the inventory exchange; down or not reported is a failed first
  registration (`Reconnecting`, recovered once the box reports it up);
  only just `added` leaves it waiting for the box. The box takes a new interface into its list
  down, publishes `added`, and publishes `up` once it has registered with
  the process (occulited `internal/rpcsub/rpcsub.go:458,477,711-717`). Before `Start` it is started with the others.
- `RemoveInterface(name)` ends the interface's goroutine, closes its
  reliability layer and reports `StateStopped`. A client `Interface`
  returned before fails with `ErrNotConnected`; a new lookup with
  `ErrUnknownInterface`. A stream message being handed on at that moment
  can still reach the handler.
- Neither may be called from `Watcher.Notify`, the handler or a hook:
  `RemoveInterface` waits for the interface's goroutine, which runs the
  hooks and the inventory exchange. A CCU or Homegear connection refuses both:
  the interface would need its own `init` and callback route.

## Lifecycle

1. **Readiness.** `/ise/checkrega.cgi` is polled every `Readiness.Interval`
   until its body is `OK`. The CGI runs the ReGa script `Write("OK")` and
   answers its output, or the Tcl error text when ReGaHss does not answer
   (OpenCCU-Base `www/ise/checkrega.cgi:3-16`). The first miss is reported
   as `ReadinessChanged{Waiting}`. Without a `BootTimeout` the gate waits
   until the connection is closed; with one, it reports `TimedOut` and
   registers anyway. `OK` says that ReGaHss answers; that the interface
   processes accept `init` by then is not witnessed. A first registration
   that fails goes to recovery, whose `probe` stage asks the process
   itself.
2. **`Hooks.BeforeRegister`** runs once. An error is reported as
   `HookFailed`; registration goes ahead.
3. **Register** each interface on its own goroutine: `deinit` of the URL
   (and of the previously announced one, when the advertised host moved),
   then `init(url, id)`. The URL is the receiver's
   `http://<host>:<port>/RPC2/<Name>`, or `/RPC2/<CallbackPathSecret>` when
   that is set; the host is `Config.CallbackHost` or
   the address the system routes toward the interface's host, looked up at
   every registration. State `Registering` → `Connected`. When the reply to
   `init` is lost after the request went out (`hmrpc.ErrReplyLost`, a
   call timeout included) and a callback under the interface's id arrived
   since the request was sent, the registration counts as made: rfd and
   hs485d stamp every callback with the id `init` announced and ask the
   client for `listDevices` under it before `init` returns (OpenCCU-Base
   `src/libhsscomm/HSSManager.cpp:271-282`,
   `src/libhsscomm/HSSXmlRpcEventDispatcher.cpp:27-28`, `:52`); hs485d
   skips that call when its `init` gets a true third argument
   (`src/hs485d/XmlRpcMethods.cpp:504-505`), which the connection does not
   send. HmIP-RF answers `init` before it calls back, VirtualDevices
   calls back before it answers ([callback.md](./callback.md), "Wire
   facts").
4. **Supervise**, every `Supervision.CheckInterval`, per interface:
   - if the previous ping's PONG has not arrived, the miss is counted and
     reported as `PongMissed`;
   - `MissedPongs` misses in a row **and** no callback of any kind since the
     first of them: lost ("no PONG");
   - no callback for `CallbackFreshness`: lost ("no callback"); judged only
     while the PONG check is on, since without the keep-alive PONG silence is
     what an idle interface sounds like;
   - otherwise `ping(<interface id>)` is sent; a failing ping: lost. The
     PONG that answers it is reported as `PongReceived` with the time since
     the ping.

   A PONG the connection did not ask for is reported as `PongUnasked`:
   one carrying another client's id (`UnaskedForeignID`), and one carrying
   the connection's own id when every ping it sent has had its PONG
   (`UnaskedNotOwed`, which a second client pinging under the same id
   produces). Pings are counted whether or not the PONG check is on, and a
   PONG that arrives late still pays off its ping. A ping whose PONG never
   comes (the ping failed, the process dropped the PONG or the
   registration) stays owed and silences one later unasked PONG. A new
   `Connection` under the same id starts with nothing owed, so PONGs of an
   earlier run's pings still queued at the process can be reported as
   `UnaskedNotOwed` (possible, not witnessed for HMIPServer). A PONG counts
   as own whenever its value is one of the connection's ids, whatever
   registration it reached; a process delivering one PONG to two of the
   connection's registrations would have the second reported as
   `UnaskedNotOwed`, a case no fixture shows. `UnaskedNotOwed` alone is
   therefore no proof of a second registration under the same id.

   A `CheckInterval` not shorter than `CallbackFreshness` is refused by `New`:
   the PONG of the last ping would be too old at every check.

   rfd and hs485d can also restart between two checks. They then load the
   clients they saved and ask each for `system.listMethods`, which they do at
   no other time but during an `init` (OpenCCU-Base
   `src/libhsscomm/HSSManager.cpp:248-257`, `:430-452`). Such a call outside an
   `init` of the connection counts as a loss (`process_restarted`), so that
   what changed meanwhile is read back. Read in the source and tested against
   the fake; not witnessed on a live CCU. A short restart of another process
   goes unnoticed.

   A negative `CheckInterval` turns all of this off, the interface list
   probe below included; a dropped registration then goes unnoticed until
   `Reconnect`.

   Connection-wide: with credentials, JSON-RPC `Interface.listInterfaces`;
   a connected interface the CCU listed before and no longer lists is lost,
   once; it is judged again only after the CCU has listed it again. A failing
   probe is only logged, and an empty list is ignored: the CCU answers one,
   without an error, when it cannot read its interface file (OpenCCU-Base
   `www/api/eq3/ipc.tcl:25-71`, `www/api/eq3/common.tcl:59-69`). The answer is the WebUI's
   `INTERFACE_LIST` (OpenCCU-Base
   `www/api/methods/interface/listinterfaces.tcl:18-30`), which need not
   name every process a consumer registers with; one it never named is not
   judged by it. `checkrega.cgi` every `ReGaLivenessInterval`, reported as
   `ReGaLivenessChanged` on every change.
5. **Recover** a lost interface (`ConnectionLost`, `RecoveryStarted`; state
   `Reconnecting`). Each attempt runs these stages, each reported as
   `RecoveryStageChanged`:

   | Stage | What |
   | --- | --- |
   | `readiness` | `checkrega.cgi` OK within `Readiness.RecoveryTimeout`. Once the recovery has lasted `Readiness.RecoveryLimit`, the attempt goes on without: the marker speaks for ReGaHss, and the interface process may serve although ReGaHss stays away. `AfterReconnect` can then run without ReGaHss |
   | `probe` | `system.listMethods` on the interface process |
   | `cooldown` | `Recovery.Cooldown` (skipped when negative) |
   | `register` | `deinit`, `init` as in step 3; calls pass from here on |
   | `after_reconnect` | `Hooks.AfterReconnect`, only for an interface that had been connected before |

   A failed attempt is reported as `RecoveryAttempted` with the wait before
   the next: `InitialBackoff` doubled per attempt up to `MaxBackoff`, moved by
   ±`Jitter`. After `MaxAttempts` the interface is `Failed`
   (`RecoveryFailed`) and gets one more attempt every `HeartbeatInterval`. A
   success is `RecoveryCompleted` and state `Connected`.
6. **Close**: see the API table.

## The HTTP client

Without `Config.HTTPClient` the connection builds one from `Config.TLS` for
all its HTTP requests:

- It bounds each request to 60 s (`xmlrpc.DefaultTimeout`), a call with a
  longer deadline included. The shorter deadline of a call wins.
- It follows a redirect to the same server, and from http to https on the
  same host, which a CCU answers on port 80 with its HTTPS redirect switched
  on (OpenCCU
  `buildroot-external/overlay/base/etc/lighttpd/conf.d/httpsredirect.conf:1-3`).
  Any other redirect is not followed, nor is a 301, 302 or 303 answer to a
  call (a POST), which net/http would repeat without its body; the call fails
  with its HTTP status (`hmrpc.ErrClientException`).

A client passed in `Config.HTTPClient` is used as it is. Without a `Timeout`,
a call without a deadline to a process that never answers keeps its place in
the throttle, and later writes to that interface wait behind it. Without a
`CheckRedirect`, the calls follow no redirect, and the readiness probe, which
carries no call, follows one to any host.

`Credentials` go to every interface URL. An explicit `http://` URL is used
although `TLS` is set; the credentials then cross the network readable, and
`New` logs a warning that names the interface.

## Panics in consumer code

A panic in a hook, in the watcher, in the `Observer`, or, on an openccu-lite
connection, in the handler or `Lite.TypeValue` is logged as an error with its stack and does not
end the process. A hook counts as failed (`HookFailed`); the watcher loses
that event; the handler loses that call, and a failed inventory exchange is
repeated. On a CCU or Homegear the handler runs under the receiver, which
logs the panic, answers that call with a fault and goes on with the rest of
the batch ([receiver.md](./receiver.md), "Handlers").

## Callbacks from other hosts

The callback protocols carry no authentication, and supervision rests on
them (steps 3 and 4), so only the CCU should reach the receiver. The
interface id does not see to that: it is built from configured names. What
does:

| Protocol | Protection |
| --- | --- |
| XML-RPC | `Config.CallbackPathSecret`: the route is `/RPC2/<secret>` and no longer `/RPC2/<Name>`. Use at least 128 random bits (`crypto/rand.Text`), stored with the configuration: the value has to be the same after a restart, because the `deinit` before `init` names the URL. Change it only after a clean `Close`; otherwise the CCU keeps calling the old URL, which is answered 404, until it drops that registration. The module does not log the value, but the CCU does log callback URLs (OpenCCU-Base `src/libhsscomm/HSSManager.cpp:123`, `:138`), and the callbacks cross the network unencrypted. |
| BIN-RPC (CUxD) | none in the protocol: there is no path, and the route is the interface id. `receiver.Config.PeerAllowlist` is the only protection. |

`receiver.Config.PeerAllowlist` ([receiver.md](./receiver.md)) covers both
listeners and works together with the secret. An openccu-lite connection
receives no callbacks.

## Wire facts the connection rests on

| Fact | Witness |
| --- | --- |
| `ping` is answered with a `PONG` event whose address is `CENTRAL` (`CENTRAL:0` on HmIP-RF) and whose value is the pinging client's interface id; every client receives every client's PONG. The connection pings with its interface id and counts only the PONG carrying it; no PONG reaches `Config.Handler`. | [callback.md](./callback.md), "Wire facts"; `ccu.TestDispatchForwardsEveryCallbackAndStampsLiveness` |
| rfd and hs485d answer `ping` without looking at the registrations: the PONG is reported as an ordinary event to every registered client, so a client that is not registered gets none. | OpenCCU-Base `src/rfd/XmlRpcMethods.cpp:1227-1238`, `src/hs485d/XmlRpcMethods.cpp:640-645`, `src/libhsscomm/HSSManager.cpp:543-547` |
| `init(url)` without an interface id unregisters the URL: rfd reads the missing id as empty. | [proc.md](./proc.md) (`Deinit`, with the rfd lines); `hmrpctest/golden/xmlrpc/*/deinit_xmlrpc.request` |
| rfd and hs485d queue a PONG behind the client's event backlog and drop the oldest entry of a full queue, so a PONG can be late or lost while events still arrive; missing PONGs therefore decide only together with silence. For HMIPServer, VirtualDevices and CUxD no such mechanism is witnessed, and a PONG is not assumed more reliable there. | OpenCCU-Base `src/libhsscomm/HSSXmlRpcEventDispatcher.cpp:39-70`, `src/libelvutils/Actor.cpp:98-102` |
| rfd and hs485d send each event batch as one `system.multicall`, waiting at most 10 s for each step of the exchange, and retry a failed one at once. Ten failed batches in a row mark the client unreachable; a delivered batch resets the count, a fault answer neither counts nor resets it. The next event then removes the registration and saves the list, unless `Remove Unreachable Clients = false` is configured. A client that accepts the connection and never answers therefore costs rfd at least twenty connections of 10 s each, one at a time, before it is removed; the removal waits for the batch in flight, so rfd's own answers can stall meanwhile. A new `init` brings the client back. Measured on rfd: 22 connections, each given up after 10 s, the last ending 3 min 40 s after the hang began; a `ping` sent 3 min 21 s in got no answer within the test's 10 s deadline; no PONG within 30 s once the receiver answered again, a PONG at once after a new `init`. The count depends on how many events arrive, other clients' PONGs included. | OpenCCU-Base `src/libhsscomm/HSSXmlRpcEventDispatcher.cpp:29`, `:34`, `:73-93`, `src/libXmlRpc/src/XmlRpcClient.cpp:195-197`, `src/libelvutils/Actor.cpp:62-76`, `:125-129`; `src/libhsscomm/HSSManager.cpp:106-128`, `:487-489`; `ccu.TestConnectionLiveHangingReceiver` (`make ccu-live`), phase "processes facing a hanging receiver" |
| Facing a client that accepts the connection and never answers, one run of 10 min showed: HmIP-RF gave up each call after 30 s, one at a time, made four, and made none in the remaining eight minutes; once the receiver answered again it delivered nothing within 30 s; after a new `init` it delivered at once. VirtualDevices gave up each call after 10 s, one at a time, kept calling for the whole 10 min, and, once the receiver answered again, delivered 122 queued PONGs, 78 of them answering its own pings, within about 1.3 s, without a new `init`. While the receiver hung, `init` on HmIP-RF returned at once and the connection lost the interface again for want of PONGs; `init` on VirtualDevices and on rfd ran into the connection's 10 s call timeout (on rfd `system.listMethods` too). Whether and when either HMIPServer interface removes a registration is not witnessed. | `ccu.TestConnectionLiveHangingReceiver` (`make ccu-live`), phases "processes facing a hanging receiver" and "supervised connection recovers from a hanging receiver" |
| Restarting HMIPServer (`/etc/init.d/S62HMServer restart`) takes HmIP-RF and VirtualDevices alike and leaves BidCos-RF; while its backend is down, lighttpd answers on 2010 and 9292 with HTTP 503. In one run both interfaces were lost on a failing ping about 3.5 s after the restart began and recovered 10.1 s (HmIP-RF, three attempts) and 16.5 s (VirtualDevices, four attempts) after the loss, the probe stage failing until then. | `ccu.TestConnectionLiveInducedFailures` (`make ccu-live`), phase "HMIPServer restarted" (its timeline log); OpenCCU `buildroot-external/overlay/base/etc/lighttpd/conf.d/webui_remoteapi.conf:70-102` |
| With ReGaHss stopped, `checkrega.cgi` still answers HTTP 200, with the body `Error connecting to peer` instead of `OK`; the connection reads it as not ready. | measured on a test CCU with `/etc/init.d/S70ReGaHss stop` (`make ccu-live`, phase "ReGaHss stopped and started") |
| Interface ports on a CCU: BidCos-RF 2001 / 42001, BidCos-Wired 2000 / 42000, HmIP-RF 2010 / 42010, VirtualDevices 9292 / 49292 under `/groups`. | OpenCCU `buildroot-external/overlay/base/etc/lighttpd/conf.d/webui_remoteapi.conf:72-162`, `etc/config_templates/InterfacesList.xml:10` |
| CUxD serves BIN-RPC on port 8701, reachable from the LAN. | the golden corpus `hmrpctest/golden/binrpc/CUxD/` was captured there (`cmd/hmrpc-capture/main.go`) |
| CUxD answers `ping` over BIN-RPC with a PONG event (`CENTRAL`, `PONG`, the pinger's id) sent to a client registered with `xmlrpc_bin://`, so the PONG supervision applies to it unchanged. Right after a registration that follows dropped callbacks, one PONG arrived later than a 5 s check interval in one run of three; the next ones were on time. | `ccu.TestConnectionLiveCUxD` (`make ccu-live`) |
| Homegear answers `ping` with the same PONG event to a client registered over XML-RPC, although its method reference does not list `ping` ([methods.md](./methods.md), Homegear column). After `init` it asks the client for `listDevices`. | `ccu.TestConnectionLiveHomegear` (`make homegear-live`), phase "baseline" |
| After `init`, rfd and hs485d ask the client for the devices it knows and announce with `newDevices` every device they have whose address is missing or whose `VERSION` differs, provided the `listDevices` call succeeded. HmIP-RF and VirtualDevices ask for `listDevices` too but announce their whole inventory whatever the answer holds. | OpenCCU-Base `src/libhsscomm/HSSManager.cpp:282-306`; [callback.md](./callback.md), "Wire facts" (measured for rfd, HmIP-RF and VirtualDevices) |
| The type of a stream value is rebuilt from the `TYPE` of its VALUES parameter description: `BOOL` and `ACTION` a boolean, `INTEGER` an int, `ENUM` the option's integer index, `FLOAT` a double, `STRING` a string, as rfd sends them. A value whose JSON does not fit, or whose description is missing, keeps the kind its JSON has. | OpenCCU-Base `src/libhsscomm/HSSLogicalTypeBoolean.cpp:52`, `HSSLogicalTypeAction.cpp:47-60`, `HSSLogicalTypeInteger.cpp:85-93`, `HSSLogicalTypeOption.cpp:74`, `HSSLogicalTypeFloat.cpp:88`, `HSSLogicalTypeString.cpp:52`; `TestConnectionLiveLite` compares event kinds with `getValue` through the proxy |
| The lite event stream passes on the PONG events of every client the box serves, its own add-ons' included. | `TestConnectionLiveLite` (PONGs never reach the handler); seen on a test box |
| After a restart of rfd on a lite box, `AfterReconnect` runs for BidCos-RF, and HmIP-RF is not lost. Restarting occulited ends the stream; every interface is lost and recovers. | `TestConnectionLiveLite` (`make lite-live`), phases "rfd restarted" and "occulited restarted" |
| Homegear's shipped configuration serves XML-RPC on 2001 without TLS and on 2002 with TLS. | Homegear `misc/Config Directory/rpcservers.conf` at `635834908ebc8566231400e5125ab92749f9a592` (RPCServer1, RPCServer2) |

## Policy

Every threshold is configurable; a zero field takes the default, and where
a feature can be switched off a negative value (or the `Disable…` flag)
does so. A negative value of a field that cannot be switched off (the
readiness interval and timeouts, `CallbackFreshness`, the backoffs,
`HeartbeatInterval`, `DeinitTimeout`, `CallTimeout`) is refused by `New`
with `ErrInvalidConfig`. The defaults are openccu-loom's operating values, carried over
unchanged. They are operating choices, not CCU facts.

| Field | Default |
| --- | --- |
| `Calls` | `reliability.DefaultPolicy()` |
| `Readiness.Interval` / `ProbeTimeout` / `BootTimeout` / `RecoveryTimeout` / `RecoveryLimit` | 3 s / 5 s / unbounded / 30 s / 5 min (negative: insists for ever) |
| `Supervision.CheckInterval` | 30 s (negative: supervision off) |
| `Supervision.CallbackFreshness` | 180 s |
| `Supervision.MissedPongs` | 3 |
| `Supervision.DisableInterfaceListProbe` | false (the probe runs with credentials) |
| `Supervision.ReGaLivenessInterval` | 30 s |
| `Recovery.MaxAttempts` / `InitialBackoff` / `MaxBackoff` / `Jitter` | 8 / 2 s / 120 s / 0.2 |
| `Recovery.Cooldown` / `HeartbeatInterval` | 3 s / 60 s |
| `DeinitTimeout` / `CallTimeout` | 3 s / 10 s |

## Events

`StateChanged`, `ReadinessChanged`, `ConnectionLost`, `PongMissed`,
`PongReceived`, `PongUnasked`, `RecoveryStarted`, `RecoveryStageChanged`,
`RecoveryAttempted`, `RecoveryCompleted`, `RecoveryFailed`,
`CircuitChanged`, `CallCoalesced`, `RetryExhausted`,
`ReGaLivenessChanged`, `HookFailed`, `InterfaceAppeared`,
`InterfaceDisappeared`, `StreamFailed`. Each embeds `Base` (connection name and
time).

`StreamFailed` says why the event stream of an openccu-lite box ended or was
refused (`Err`: a refused token matches `hmrpc.ErrAuthFailure`), once per kind
of error since the stream last worked. Without it a wrong token looks like a
box that is switched off.

`StateChanged`, `ConnectionLost` and `RecoveryStarted` carry, next to the
human-readable `Reason`, a `Cause` and the error behind it (`Err`, matched
with `errors.Is`):

| Cause | When | `Err` |
| --- | --- | --- |
| `registration_failed` | the first registration failed | the `init` error, or `ErrNoCallbackHost`; on openccu-lite the first inventory exchange's error |
| `ping_failed` | the keep-alive ping failed | the ping error |
| `pong_missed` | `MissedPongs` PONGs missed and no callback since the first | nil |
| `callback_silence` | no callback for `CallbackFreshness` | nil |
| `not_listed` | the CCU's interface list dropped the interface | nil |
| `reconnect_requested` | `Connection.Reconnect` | nil |
| `recovery_exhausted` | `MaxAttempts` reached; the move to `Failed` | the last attempt's error |
| `stream_closed` | openccu-lite: the event stream closed | the stream's error, if any |
| `interface_down` | openccu-lite: the box reports the interface down or removed, or no longer reports it | nil |
| `process_restarted` | rfd or hs485d restarted between two checks (see "Lifecycle", step 4) | nil |

`PongReceived` carries the round-trip time since the latest ping and the
number of pings missed before it; after a miss the PONG may answer an
earlier ping, and the time is then a lower bound. `RetryExhausted` reports
a call through `Interface` or `Caller` that failed on its last allowed
attempt, with the method, the attempts and the error the caller gets; it
is reported on the calling goroutine, or for a coalesced read on the one
that makes the shared call. A watcher must not block, must not call `Close`, `AddInterface` or
`RemoveInterface` and must not make a call through the connection (that call can report an event of its own,
which would wait for the Notify in progress); events of one connection are
delivered one at a time, in order.

## How it is proven

- **Unit tests** against a fake CCU (`ccu/fake_test.go`): checkrega.cgi,
  JSON-RPC and XML-RPC processes that keep registrations, answer `ping` with
  a PONG to every registered client, and can go down, forget registrations,
  answer only with foreign PONGs or fall silent. Each fake process follows a
  profile of rfd, HmIP-RF, VirtualDevices or CUxD: the shape of its `ping`
  answer, the PONG's address and whether events come inside
  `system.multicall`, whether `system.listMethods` and `listDevices` come
  before or after it answers `init` (`newDevices` and `setReadyConfig` are
  not reproduced), and whether a second URL under one id replaces the first.
  `TestFakeProfilesMatchTheGoldenCorpus` drives each fake process and
  compares what it does with what the process did in the golden corpus.
- **The live run** (`make ccu-live`, `ccu/live_test.go`,
  `ccu/live_variants_test.go`) against a test CCU on which any action is
  allowed. It induces failures over SSH and asserts the state sequence on
  HmIP-RF, BidCos-RF and VirtualDevices: rfd, HMIPServer, ReGaHss and the
  CUxD add-on stopped and started, XML-RPC and BIN-RPC callbacks dropped by
  the firewall. Its negative controls run the same firewall with the PONG
  check off and must not notice it. A proxy in front of the receiver
  (`ccu/live_hang_test.go`) accepts the callbacks and never answers: with
  supervision off it measures how each interface treats such a client and
  that a new `init` brings each back, with supervision on that the
  connection loses every interface and recovers once the proxy answers
  again; its control is a PONG through the passing proxy first.
- **The openccu-lite run** (`make lite-live`) against a test box: all
  interfaces connect on the hello, announce their inventory, and stay so
  with no hook run (the control), the BidCos-RF central's virtual key 1 is pressed and its event
  arrives as a boolean, event kinds match `getValue` through the proxy,
  and rfd and occulited are restarted over SSH.
- **The Homegear run** (`make homegear-live`) registers with a Homegear
  instance, holds it for four check intervals on its PONGs and registers
  again on request. It sends nothing but `init`, `ping` and `system.listMethods`.
