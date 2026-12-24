# Design: the CCU connection belongs to go-hmrpc

- **Status**: accepted (2026-12-03), implemented; openccu-loom ("Loom" below)
  has used it since 2026-12-04
- **Decision record in the consumer**: openccu-loom
  [ADR 0094](https://github.com/SukramJ/openccu-loom/blob/main/docs/adr/0094-ccu-connection-owned-by-go-hmrpc.md),
  which supersedes the "What stays in Loom" part of
  [ADR 0093](https://github.com/SukramJ/openccu-loom/blob/main/docs/adr/0093-homematic-rpc-shared-module.md).
- **How it behaves in detail**: [ccu.md](./ccu.md), [receiver.md](./receiver.md),
  [reliability.md](./reliability.md)

## Goal

A consumer of go-hmrpc gets a **working, supervised connection to a CCU** and
does not deal with connection problems at all. The consumer supplies:
- configuration;
- a handler for what the CCU reports (values, devices);
- hooks where its own domain has to act: load names before devices are
  registered, reseed values after a reconnect.

Everything between "the configuration is valid" and "an event arrived for
the model" is go-hmrpc's. That includes:
- waiting for a booting CCU;
- registering every interface with `init`, on the right protocol;
- noticing a dead registration and registering again;
- the callback listeners shared by several CCUs;
- retry, circuit breaking and throttling of calls;
- reporting all of it as typed state.

This reverses the boundary [architecture.md](./architecture.md) and the
Non-Goals of `CLAUDE.md` drew before; both now state the new line.

## Why the line moves

ADR 0093 kept routing and policy in the consumer, because they carry Loom's
decisions about several CCUs and about operation. The code says otherwise in
two respects:

1. **Most of it is protocol knowledge, not a decision.** Examples:
   - PONG goes to every registered client, and its value is the pinger's id ([callback.md](./callback.md)).
   - CUxD calls back only over BIN-RPC.
   - The CCU is ready when `/ise/checkrega.cgi` answers `OK`.
   - The callback port must be announced again on every `init`.
   - A reply lost after the request was written must not be resent for a write ([methods.md](./methods.md)).

   Every consumer needs these answers, and a consumer that gets
   one wrong can lose events without noticing. In Loom this knowledge was
   spread over the interface client, the callback server, the adapters that
   wire a CCU and the recovery coordinator.
2. **What really is a decision can be stated as data.** Retry counts, breaker
   thresholds, check intervals and the port range are numbers a consumer
   passes in. Which central a callback belongs to is a name the consumer
   chooses. Multi-CCU routing is a mechanism keyed by that name; nothing in
   it reads the model.

What stays a consumer decision is everything that interprets what the CCU
says, or presents connection state to a person. See "What stays with the
consumer" below.

## Package layout (new packages)

| Package | Content |
| --- | --- |
| `proc` | typed methods of the interface processes on any `hmrpc.Caller`, with the wire structs (`DeviceDescription`, `ParameterDescription`, …); [proc.md](./proc.md) |
| `rega` | ReGa scripts over `/tclrega.exe` |
| `reliability` | circuit breaker, retrier, throttle and coalescer as transport-free primitives. Their decisions rest on the catalogue (`ResendSafe`) and on faults (`Fault.Transient`), not on a second classification. |
| `receiver` | the callback listeners shared by every connection of a process: XML-RPC over HTTP, routed by path `/RPC2/<name>`; BIN-RPC over TCP, routed by `interface_id`. It handles port or port-range binding with the effective port reported back, a peer allow-list, a connection limit and the advertised host. |
| `ccu` | `ccu.Connection`: one CCU, openccu-lite box or Homegear instance from configuration to supervised operation |

`ccu` composes them with the wire packages:

```
consumer
   │  Config, Handler, Hooks, Watcher
   ▼
ccu
 ├── receiver                            (callbacks)
 ├── reliability                         (retry, breaker, throttle)
 ├── proc, jsonrpc, rega, occulited      (calls)
 └── xmlrpc, binrpc, callback            (wire)
```

## `ccu.Connection`

### Configuration

- **Identity:** `Name`, which is the routing key in `receiver` and part of the
  `interface_id`, and `InstanceID`, which keeps two processes on one CCU
  apart.
- **Target:** `SystemType` (CCU, openccu-lite, Homegear), `Host`, and an
  interface list with optional per-interface ports or URLs.
- **Credentials and transport:** `Credentials`, `TLS` (`*tls.Config`) and
  `HTTPClient`.
- **Callbacks:** the shared `*receiver.Receiver`.
- **Behaviour:** `Policy`, with every threshold below, and defaults.

### Lifecycle (CCU system type)

1. **Readiness.** Poll `checkrega.cgi` until it answers `OK`, with
   the values of openccu-loom: poll every 3 s, 5 s per probe, and at boot no
   bound on the wait, so a CCU that boots along with the consumer is waited
   for; a reconnect waits at most 30 s. State `WaitingForCCU`.
2. **`Hooks.BeforeRegister(ctx)`.** The consumer loads what must exist before
   devices arrive; Loom loads names here. Registration waits for the hook.
3. **Register** each interface: `deinit` first (an earlier run may still be
   registered), then `init` with the effective callback URL. XML-RPC is used
   for every process except CUxD, which needs `xmlrpc_bin://`. State
   `Connected` per interface.
4. **Supervise.**
   - **Freshness:** the newest callback per interface is tracked.
   - **ping/PONG:** a `ping` with this connection's own caller id. Only the
     PONG that carries that id counts; foreign PONGs are recognised and
     dropped.
   - **Connectivity probe** through JSON-RPC `Interface.listInterfaces`.
   - **ReGa liveness:** `checkrega.cgi` every 30 s.
5. **Recover.** On a lost interface, run staged recovery:
   - readiness → probe → cooldown → re-register;
   - then `Hooks.AfterReconnect(ctx, iface)`, where Loom reseeds values;
   - backoff with jitter between attempts, up to a maximum number of
     attempts, then `Failed`.

   Each stage is reported.
6. **Stop.** `deinit` every interface within its own timeout, then release
   the routes in `receiver`.

**openccu-lite** replaces steps 3 and 4 with the box's event stream:
- reconnect and watchdog are those of `occulited.Client.Events`;
- interface up/down messages drive the per-interface state;
- `init` is refused by the box and not attempted.

**Homegear** follows the CCU path without readiness and without JSON-RPC.

### Calls

- `Connection.Interface(name)` returns a `*proc.Client` whose `Caller` runs
  through `reliability`: coalescer (identical reads) → breaker → retry →
  throttle → transport.
- `Connection.JSONRPC()` and `Connection.ReGa()` return the session-managed
  clients.
- A call on an interface that is not `Connected` fails at once with a
  sentinel, instead of hanging in a dead transport.

### What the consumer sees

- **`callback.Handler`** gets `event`, `newDevices`, `deleteDevices`,
  `updateDevice`, `replaceDevice`, `readdedDevice`,
  `firmwareUpdateStatusChanged`, `listDevices` and `error`. PONGs never
  reach it, and liveness is stamped before dispatch.
- **`Watcher`** gets typed notifications. Loom maps them onto its own event
  types in an adapter. The full list is in [ccu.md](./ccu.md); among them:
  - connection state per interface: `WaitingForCCU`, `Registering`,
    `Connected`, `Reconnecting`, `Failed`, `Stopped`, with a reason;
  - readiness phase;
  - recovery started, stage changed, attempted, completed or failed;
  - circuit state changed;
  - a keep-alive PONG missed (`PongMissed`);
  - call coalesced;
  - connection lost.
- **`hmrpc.Observer`** sees the calls of the connection's clients; that hook
  covers metrics and session recording.

## What stays with the consumer

- The domain model: devices, data points and profiles, and everything that
  interprets a paramset (`go-openccu-data`).
- Boot order: what is loaded in `BeforeRegister`, and what `AfterReconnect`
  reseeds.
- How a state is shown to a person: health, incidents and their storage, UI,
  MQTT availability.
- Write confirmation: the command tracker, the in-flight tracker and the
  wait for the echo of a written value. These are keyed by data point.
- The configuration surface: Loom translates its `callback.*`,
  `reliability.*` and `centrals[].*` keys into `ccu.Config`.
- ReGa script *content*.

## Policy defaults

The defaults are the operating values Loom had before it used this module, so
it behaves as before. They are **operating
choices, not CCU facts**, and every one is configurable:

| Area | Values |
| --- | --- |
| Circuit breaker | 5 failures, 30 s open, 2 successes to close |
| Retry | 3 attempts, 2 s to 30 s, jitter 0.2. DUTY_CYCLE: 40 s. TRANSMISSION_PENDING: 5 s. Recovery wait 120 s. |
| Supervision | callback freshness 180 s; 3 missed PONGs; check interval 30 s |
| Recovery | 8 attempts, 2 s to 120 s, jitter 0.2, cooldown 3 s, then one attempt every 60 s |

Where a CCU fact limits a value, the fact is cited in the code. For example,
resend after a lost reply is allowed only where the catalogue marks the
method safe.

## How it is proven

- **Unit tests** with fakes for every state transition, plus the bite proofs
  required by the repository's guard rules.
- **The golden corpus** for every wire step: `init`, the PONG shape, the
  CUxD callbacks.
- **Live runs on the test CCU, where any action is allowed.** Failure is
  induced over SSH, and the expected state sequence is asserted:
  - stop and restart rfd, HMIPServer and CUxD;
  - restart ReGaHss (readiness);
  - drop the callback port with the firewall (freshness and PONG).

  These runs are the negative controls: each must show `Reconnecting` →
  `Connected` with events flowing again, and a run with supervision
  disabled must not.
- **Loom's** contract and end-to-end tests of connection behaviour, which
  assert the effect through the `Watcher`.

## Where the line runs

The line runs between knowing the CCU and knowing the devices. Everything
below it reacts to the CCU's protocol and never reads the model; everything
above it reads the model, or speaks to a person. The hooks are the only place
where the consumer's order enters: one before registration, one after a
reconnect.

aiohomematic runs the same loop inside its central unit, on asyncio and next
to its domain model. Here it is a package of its own that a program uses
without a domain model, and one set of tests, against captured wire bytes and
failures induced on a test CCU, serves every consumer.

Which calls may be sent again after a lost reply is answered in one place, the
catalogue's `ResendSafe`.
