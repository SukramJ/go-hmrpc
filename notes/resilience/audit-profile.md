# Resilience audit profile

What a resilience audit of this module starts from. It is the input of the
owner's `resilience-audit` method, which several repositories share and which is
kept outside this one. The page describes structure, promises and decisions.
It never names an open finding.

go-hmrpc is a library: it has no process and no installation of its own, and it
writes no file. "State" is what it asks the host to keep, or what it leaves on
the other side; "events" are what it promises the host to survive. The life
cycle is described in [ccu.md](../../docs/ccu.md), the listeners in
[receiver.md](../../docs/receiver.md), the calls in
[reliability.md](../../docs/reliability.md); this page does not repeat them.
"Not stated" means that neither the documentation nor the code answers the
question.

## What a user would lose

1. **The events.** Without a valid registration at the CCU, or a live stream
   from an openccu-lite box, the consumer shows old values of locks, alarms and
   heating and no automation starts. Nothing is lost for good: a new
   registration brings the events back.
2. **Commands.** A write that is lost, sent twice, or sent late over a newer one
   leaves a device in the wrong state.
3. **Access to the CCU's WebUI.** The CCU has a small pool of sessions. Sessions
   that are not handed back lock the user out too.
4. **The identity at the CCU** (interface ids, callback URL). When it changes,
   the CCU can keep calling the old one until it drops that registration.

## State

| State | Where it is kept | Written when | Can it be recreated | Version mark | Code |
| --- | --- | --- | --- | --- | --- |
| Identity: `Name`, `InstanceID`, `InterfaceID` | the host's configuration | by the host | yes, from the same configuration | none | `DefaultInterfaceID`, `Config` in `ccu/config.go` |
| `CallbackPathSecret` | the host's configuration; has to be the same after a restart | by the host | yes, but change it only after a clean `Close` | none | `Config.CallbackPathSecret` in `ccu/config.go` |
| Callback host and port | the host's configuration; with a port range or port 0 the port is chosen at each start | `receiver.New` | yes; the URL announced in `init` follows | none | `Listen`, `XMLRPCURL`, `BINRPCURL` in `receiver/` |
| Credentials, API token, certificate pin | the host; a token file is read again for every request | by the host, the token once after a pairing | the token by a new pairing | none | `Credentials` in `ccu/config.go`, `FileToken` in `occulited/client.go`, `occulited/pairing.go` |
| Registration (callback URL and interface id) | in the CCU's interface process (rfd and hs485d save their list of clients, for the others not stated); a copy in memory | `init`; removed by `deinit` | yes, every start sends `deinit`, then `init` | none | `register`, `unregister` in `ccu/iface.go` |
| JSON-RPC session | on the CCU; the id in memory | `Session.login`; renewed before a call when older than 90 s | yes, by a new login | none | `jsonrpc/client.go` |
| Resume position of a stream | in memory; a host that uses `occulited` itself can keep it | with every message handed over | yes: without one the stream starts at the present | boot id in the event id | `Stream.Position`, `EventsOptions.LastEventID`, `MetaStreamOptions.Since` in `occulited/` |
| States, breaker, queues, value types of a box | in memory | while running | yes | none | `ccu/iface.go`, `ccu/lite.go`, `reliability/` |

## Supported upgrades

No release wrote a file, so there is no stored format to migrate. What an update
can change is what the host configured and what the CCU still holds from the
former run.

| From | To | Way back | Where it is promised |
| --- | --- | --- | --- |
| Any release | a newer one: the API can break before v1.0.0, and the CHANGELOG says so | the former version, pinned exactly by the consumer | README, "Status"; `SECURITY.md`, "Supported versions" |
| A registration left by a former release, same callback URL | replaced at the next start | the same | ccu.md, "Lifecycle", step 3 |
| The same, other callback URL | not stated as an upgrade; see "Accepted by decision" | not stated | ccu.md, "Callbacks from other hosts" |

Read at the tags: package `ccu` exists since v0.2.0. `DefaultInterfaceID` is the
same in v0.2.0, v0.2.15, v0.3.0 and v0.4.0, and so is the path `/RPC2/<name>`.
`CallbackPathSecret` came with v0.3.0 and changes the path only when it is set.
Which range of versions is supported is not stated.

## Decided by the owner

Decided on 2027-01-01. Where a table on this page says "not stated" on one of these
points, the documentation does not state it yet and this decision counts.

- **Upgrade:** from every release. Versions may be skipped. A step by hand is allowed
  where the documentation names it, for example a renamed option.
- **Way back:** only with a copy made before the update. An older release must not
  silently damage newer data. Ways back that are already documented stay valid.
- **Power cut, full disk, missing peer:** what was confirmed stays, files stay
  readable, and the service goes on without a person or a restart. A library
  must make this possible for its host.

## Dependencies

| Needs | If it is gone at start | If it goes while running | Code |
| --- | --- | --- | --- |
| The callback ports | `receiver.New` fails and releases the other listener | a listener that fails is tried, or bound, again until `Close`; `Stats` and an error record tell | `receiver/revive.go`, `receiver/bind.go` |
| The CCU's web server and ReGaHss | waits without a limit unless `BootTimeout` is set, one probe every 3 s | reported as `ReGaLivenessChanged`; interfaces stay connected, a recovery insists on `checkrega.cgi` for 5 min and then goes on without | `ccu/readiness.go`, `probes` in `ccu/connection.go` |
| An interface process | goes to recovery | noticed by a failed ping, three missing PONGs without any callback, 180 s of silence, or the CCU's interface list; check every 30 s. Recovery: 2 s doubling to 120 s, ±20 %, 8 attempts, then `Failed` with one attempt every 60 s, without end | `check`, `recover` in `ccu/iface.go`, `ccu/policy.go` |
| A CUxD or Homegear system | as an interface process; Homegear has no readiness check | the same | `ccu/iface.go` |
| An openccu-lite box | the interfaces wait; the stream is tried again, 1 s doubling to 60 s, ±20 %; 60 s after a refused token | 45 s of silence end the stream, every interface is lost, and the next `hello` brings it back | `occulited/supervisor.go`, `occulited/events.go`, `ccu/lite.go` |
| A JSON-RPC login | the call fails; a rejected login is not repeated for 1 s, doubling to 60 s | an expired session leads to one new login and one repeat of the call | `jsonrpc/client.go` |
| The route to the CCU | no callback host: registration fails and is tried again | the address is looked up at every registration | `callbackURL` in `ccu/iface.go`, `AdvertisedHost` in `receiver/` |
| The host's handler, hooks and watcher | a missing handler is refused by `New` | a panic does not end the process; a watcher or hook that does not return holds its connection, but not `Close` | `ccu/guard.go`, `binrpc/server.go` |

The pauses and limits are the defaults of `ccu.DefaultPolicy` and
`reliability.DefaultPolicy`; the host can change each one.

## Promises

| Event | What the documentation promises | Where |
| --- | --- | --- |
| CCU and consumer start together | the connection waits until ReGaHss answers, then registers | ccu.md, "Lifecycle", step 1 |
| The CCU or one process restarts | noticed by supervision, registered again, then `AfterReconnect` lets the host read values back | the same, steps 4 and 5 |
| The reply to `init` is lost | counted as registered when a callback with the id arrived since | the same, step 3 |
| Calls while an interface is away | fail at once with `ErrNotConnected`; one that waits at the loss fails too | ccu.md, "API" |
| A reply is lost | the call is sent again only when the method is marked safe to repeat | reliability.md, "Retrier" |
| A newer write to the same target | the older one that still waits fails with `ErrSuperseded` and is not sent | reliability.md, "Order of writes" |
| The stream of a box missed messages | resumed from the last message; after a resync or reconnect `AfterReconnect` runs | ccu.md, "Systems and protocols"; occulited.md |
| `Connection.Close` | ends the goroutines, `deinit` within 3 s each, logs out of JSON-RPC, removes the route; idempotent | ccu.md, "API" and "Policy" |
| The context of `Start` ends | the connection stops without `deinit`; only `Close` unregisters | `Connection.Start` |
| `Receiver.Close` | callbacks in progress may finish within 5 s on either listener, then they are cut; a handler that ignores its context is not waited for | receiver.md, "Lifecycle" |
| Crash of the host | not stated as a promise; the next start with the same callback URL replaces the old registration | ccu.md, "Lifecycle", step 3 |
| A slow handler | with a connection cap further CUxD connections wait; a cap per peer loses events | receiver.md, "Listener hygiene" |
| Events during an outage of the CCU connection | not repeated by the library; the host reads values in `AfterReconnect` | ccu.md, step 5; `Hooks` |
| Clock changes | not stated | |
| Months of running | not stated | |

## Growth

| What grows with time or use | Limit | Code |
| --- | --- | --- |
| Calls that wait, per interface | reads 4, writes 4, control 32, then `ErrQueueFull`; critical calls are not limited | `DefaultPolicy` in `reliability/policy.go` |
| JSON-RPC calls at once | 3, further ones wait for their context | `DefaultMaxConcurrent` in `jsonrpc/client.go` |
| Callback connections | none unless the host sets `MaxConnections` or `MaxConnectionsPerPeer` | `receiver/bind.go` |
| One callback request | 10 MiB by default | `RequestLimit` in `receiver/`, `xmlrpc/server.go` |
| One JSON-RPC answer | 128 MiB by default; `DownloadBackup` has none, `DownloadBackupTo` leaves it to the writer | `jsonrpc/client.go`, `jsonrpc/methods.go` |
| Stream messages that wait for the handler | 64, then the reader waits and the box's own queue fills | `EventsOptions.Buffer` in `occulited/events.go` |
| Cached value types of a box, per interface | 8,192 addresses, then the cache starts anew | `maxTypedAddresses` in `ccu/lite.go` |
| Interface names of a box that the connection does not carry | 256 | `maxLiteInterfaces` in `ccu/` |
| Sessions on the CCU | one per client; the old one is logged out before a new login | `logoutStale` in `jsonrpc/client.go` |

## Checks that already run

CI runs the tests with the race detector on Linux and Windows (job `test`).
The live runs are started by hand and are not in CI.

| Check | Covers | Does not cover |
| --- | --- | --- |
| `TestDroppedRegistrationIsNoticedAndRecovered`, `TestDownProcessFailsAfterMaxAttemptsAndHeartbeatRecovers` in `ccu/` | a forgotten registration and a process that is down, against a fake CCU with short times | the default times; several CCUs that return at once |
| `TestCloseDeinitsDeregistersAndStopsEveryGoroutine`, `TestCloseDuringInitDeinitsThePendingURL` in `ccu/` | `deinit`, route and goroutines after `Close`; `Close` during `init` | the goroutine count allows 12 extra; a start after a crash of the host |
| `TestLiteStreamLossAndReconnectRunAfterReconnect` in `ccu/`; `TestEventsResumeAfterDrop`, `TestEventsHeartbeatTimeout` in `occulited/` | a closed stream, resume without duplicates, a silent stream | a slow handler together with a full queue of the box |
| `TestRenewKeepsSingleSessionAcrossFreshnessWindows` in `jsonrpc/` | five renewals keep one session | a CCU that restarts between two calls |
| `TestFileTokenFollowsRotation` in `occulited/` | a token file that changes between two calls | a stream that is open during the change |
| `TestCallerCloseReleasesWaiters` in `reliability/` | waiting writes and shared reads end at `Close` | a whole connection that closes with calls on the wire |
| `TestCloseLeavesNoGoroutine`, `TestCloseForcesAHandlerThatOutlivesTheTimeout` in `receiver/` | goroutines after `Close`; a handler that blocks until it is cancelled | a handler that ignores its context |
| `TestListenerThatStopsOnItsOwnIsReported` in `receiver/` | both failures are named by `Close` | what the host sees before `Close` |
| `make ccu-live`, `make lite-live`, `make homegear-live` (by hand) | real processes stopped and started, a firewall that drops callbacks, a receiver that hangs; rfd and occulited restarted on a box | a reboot of the whole CCU; a CCU with a new address |

No check runs a connection for hours or counts what stays behind.

## Accepted by decision

| Limit | Where it is recorded |
| --- | --- |
| After a change of the callback URL without a clean `Close` the CCU calls the old URL until it drops that registration | ccu.md, "Callbacks from other hosts" |
| `BeforeRegister` that fails does not stop the registration; `AfterReconnect` that fails repeats the recovery attempt | `Hooks` in `ccu/connection.go` |
| A negative `CheckInterval` turns supervision off; a dropped registration is then not noticed | ccu.md, "Lifecycle", step 4 |
| One missing PONG proves nothing; it counts only together with silence | ccu.md, "Wire facts the connection rests on" |
| A watcher must not block, close the connection or call through it | ccu.md, "Events" |
| A client passed in `HTTPClient` is used as it is, also without a timeout | ccu.md, "The HTTP client" |
| A throttle queue that is full refuses the call; the host decides what to do | reliability.md, "Throttle" |
| Showing the state to a person is the host's work | connection-design.md, "What stays with the consumer" |
| The defaults are operating choices taken over from openccu-loom, not facts about the CCU | ccu.md, "Policy" |
| Devices deleted while the stream of an openccu-lite box was away are not reported; the inventory exchange only announces. An incomplete list would otherwise delete devices. Owner, 2027-01-01 | `liteInventory` in `ccu/lite.go` |
| A short restart of HmIP-RF, VirtualDevices or CUxD between two checks goes unnoticed: no sign of it is witnessed | ccu.md, "Lifecycle", step 4 |
| A killed host leaves its CCU session open until the CCU drops it | jsonrpc.md, "Sessions of a killed process" |
| After an overflow of a box's queue button presses are lost | occulited.md |

## Slices

In this order. The topic letters are those of the method's catalogue: A upgrade,
D start and stop, E lost dependencies, F long runs, G locks and callbacks,
H load, I notice and repair. B, C and J have no slice: the library writes no
file and is not delivered as a program.

| # | Slice (event, process) | Files | Catalogue topics | Last audit |
| --- | --- | --- | --- | --- |
| 1 | The host is updated, restarted or killed: what the CCU still holds, sessions included, and what the configuration has to keep | `ccu/config.go`, `ccu/iface.go`, `ccu/connection.go`, `receiver/bind.go`, `receiver/route.go`, `jsonrpc/client.go` | A, D, I | 2027-01-01, on 77454e0 |
| 2 | A CCU, one of its processes, CUxD or Homegear goes and returns: supervision, recovery, calls and sessions meanwhile | `ccu/`, `reliability/`, `jsonrpc/`, `proc/`, `xmlrpc/client.go`, `binrpc/client.go` | E, H, I | 2027-01-01, on 77454e0 |
| 3 | An openccu-lite box goes, returns or changes its interfaces or token | `occulited/`, `ccu/lite.go`, `ccu/liteset.go` | E, F, H | 2027-01-01, on 77454e0 |
| 4 | Months of running with slow, blocking or panicking host code, and the stop in the middle of it | `receiver/`, `callback/`, `binrpc/server.go`, `xmlrpc/server.go`, `ccu/guard.go`, `ccu/dispatch.go`, `reliability/` | D, F, G, H | 2027-01-01, on 77454e0 |
