# Design: the CCU connection belongs to go-hmrpc

- **Status**: accepted (2026-12-03); the package names and the defaults stand as proposed
- **Decision record in the consumer**: openccu-loom ADR 0094, which
  supersedes the "What stays in Loom" part of
  [ADR 0093](https://github.com/SukramJ/openccu-loom/blob/main/docs/adr/0093-homematic-rpc-shared-module.md).
- **Inventory behind it**: openccu-loom
  [`notes/plans/go-hmrpc-connection-inventory.md`](https://github.com/SukramJ/openccu-loom/blob/main/notes/plans/go-hmrpc-connection-inventory.md):
  every unit of Loom's connection code, classified, with `path:line`.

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

ADR 0093 kept routing and policy in the consumer, "because they encode Loom's
multi-CCU and operator decisions; another consumer makes different ones."
Two things in that argument do not hold up against the code:

1. **Most of it is protocol knowledge, not a decision.** Examples:
   - PONG goes to every registered client, and its value is the pinger's id ([callback.md](./callback.md)).
   - CUxD calls back only over BIN-RPC.
   - The CCU is ready when `/ise/checkrega.cgi` answers `OK`.
   - The callback port must be announced again on every `init`.
   - A reply lost after the request was written must not be resent for a write ([methods.md](./methods.md)).

   Every consumer needs exactly these answers, and a consumer that gets
   one wrong loses events without noticing. Loom carries several thousand
   lines of this (inventory, §1b–1g). go-hmccu carries a smaller version of
   the same loop (`itf/regclient.go`); so does every program that talks to a
   CCU.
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
| `proc` | typed methods of the interface processes on any `hmrpc.Caller`, with the wire structs (`DeviceDescription`, `ParameterDescription`, …); in progress |
| `rega` | ReGa scripts over `/tclrega.exe`; present |
| `reliability` | circuit breaker, retrier, throttle and coalescer as transport-free primitives. Their decisions rest on the catalogue (`ResendSafe`) and on fault codes (`FaultCode.Transient`), not on a second classification. |
| `receiver` | the callback listeners shared by every connection of a process: XML-RPC over HTTP, routed by path `/RPC2/<name>`; BIN-RPC over TCP, routed by `interface_id`. It handles port or port-range binding with the effective port reported back, a peer allow-list, a connection limit and the advertised host. |
| `ccu` | `ccu.Connection`: one CCU, openccu-lite box or Homegear instance from configuration to supervised operation |

Existing packages stay as they are. `ccu` composes them:

```
consumer
   │  Config, Handler, Hooks, Watcher
   ▼
ccu ── receiver ── reliability
 │        │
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

1. **Readiness.** Poll `checkrega.cgi` until it answers `OK`, using the
   values Loom runs today: poll every 3 s, 5 s per probe, and at boot no
   bound on the wait (Loom's production gate never gives up on a co-booting
   CCU; a reconnect waits at most 30 s). State `WaitingForCCU`.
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
   - probe → cooldown → re-register;
   - then `Hooks.AfterReconnect(ctx, iface)`, where Loom reseeds values;
   - backoff with jitter between attempts, up to a maximum number of
     attempts, then `Failed`.

   Each stage is reported. A reconnect passes through the readiness gate
   again.
6. **Stop.** `deinit` every interface within its own timeout, then release
   the routes in `receiver`.

**openccu-lite** replaces steps 3 and 4 with the box's event stream:
- reconnect and watchdog are already in `occulited.Supervisor`;
- interface up/down messages drive the per-interface state;
- `init` is refused by the box and not attempted.

**Homegear** follows the CCU path without readiness and without JSON-RPC.

### Calls

- `Connection.Interface(name)` returns a `*proc.Client` whose `Caller` runs
  through `reliability`: breaker → retry → throttle → transport, with
  coalescing for identical reads.
- `Connection.JSONRPC()` and `Connection.ReGa()` return the session-managed
  clients.
- A call on an interface that is not `Connected` fails at once with a
  sentinel, instead of hanging in a dead transport.

### What the consumer sees

- **`callback.Handler`** gets `event`, `newDevices`, `deleteDevices`,
  `updateDevice`, `replaceDevice`, `readdedDevice` and `error`. PONGs never
  reach it, and liveness is stamped before dispatch.
- **`Watcher`** gets typed notifications. Their payload covers what Loom
  publishes today (inventory §3). Loom maps each onto its `hmevent` types in
  a thin adapter.
  - connection state per interface: `WaitingForCCU`, `Registering`,
    `Connected`, `Reconnecting`, `Failed`, `Stopped`, with a reason;
  - readiness phase;
  - recovery started, stage changed, attempted, completed or failed;
  - circuit state changed;
  - a keep-alive PONG missed (`PongMissed`);
  - call coalesced;
  - connection lost.
- **`hmrpc.Observer`** keeps seeing every call; that hook covers metrics and
  session recording.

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

The defaults are Loom's operating values today (inventory §2), carried over
unchanged so a migrated Loom behaves as before. They are **operating
choices, not CCU facts**, and every one is configurable:

| Area | Values |
| --- | --- |
| Circuit breaker | 5 failures, 30 s open, 2 successes to close |
| Retry | 2 s to 30 s, jitter 0.2. DUTY_CYCLE: 40 s. TRANSMISSION_PENDING: 5 s. Recovery wait 120 s. |
| Supervision | callback freshness 180 s; 3 missed PONGs; check interval 30 s |
| Recovery | 8 attempts, 2 s to 120 s |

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
  - drop the callback port with the firewall (freshness and PONG);
  - reboot (boot order).

  These runs are the negative controls: each must show `Reconnecting` →
  `Connected` with events flowing again, and a run with supervision
  disabled must not.
- **Loom's** contract and e2e tests that pin connection behaviour (inventory
  §4) stay green across the migration. Where they assert Loom internals that
  move, they are rewritten to assert the same effect through the `Watcher`.

## Is this the best architecture?

**Better than the comparison targets.**
- aiohomematic keeps this loop inside its central, tied to its domain model
  and asyncio. It cannot be used without taking the whole library.
- go-hmccu has the bare loop (5 minutes of silence → ping → re-init). It
  has no readiness gate, no multi-CCU receiver, no reliability layer, and no
  context or timeouts on its calls.
- The CCU's WebUI is not a library.
- `ccu.Connection` is the only one of these that a program uses to get a
  supervised multi-CCU connection with typed state, every step tied to a
  captured wire fact.

**Better than before.**
- The connection code is written once, tested against real wire captures
  and induced failures on a test CCU, and used by every consumer.
- Loom loses several thousand lines of supervision, reliability and
  listener code, and keeps only adapters from `Watcher` to its events.
- A duplicate disappears: Loom's `classifier.RepeatableAfterLostReply` and
  the catalogue's `ResendSafe` answer the same question today.

**The right cut.** The line runs between knowing the CCU and knowing the
devices. Everything below it reacts to the CCU's protocol and never reads the
model; everything above it does read the model, or speaks to a person.

The hooks are the only place where the consumer's order enters, and they are
narrow: one before registration, one after a reconnect.

The same cut applies to MQTT. go-mqtt already owns the transport, the
reconnect lifecycle and the breaker, but Loom still assembles them
(`cmd/openccu-loom/daemon_north.go:883`, `:937`). A ready client with both
built in is the corresponding follow-up there.

## Slices

| # | Repo | Content | Proof |
| --- | --- | --- | --- |
| 1 | go-hmrpc | `proc` (typed methods), `rega` | golden corpus |
| 2 | go-hmrpc | `reliability` | unit tests, fault-code table from the catalogue |
| 3 | go-hmrpc | `receiver` | routing, port range, effective port; live callbacks from the test CCU |
| 4 | go-hmrpc | `ccu.Connection` for CCUs ([ccu.md](./ccu.md)) | induced failures on the test CCU |
| 5 | go-hmrpc | CUxD, Homegear and openccu-lite variants; release v0.2.0 | live runs; lite against the box |
| 6 | openccu-loom | transports switch to go-hmrpc (ADR 0093's own plan) | Loom's gates unchanged |
| 7 | openccu-loom | connection switches to `ccu.Connection`; Loom's supervision, reliability, `rpcserver` and recovery stages are deleted | Loom's connection pins (inventory §4), rewritten where they read moved internals |

## Open questions

1. Package names: `ccu`, `receiver`, `reliability`.
2. Whether Loom's operating values are the right defaults for every
   consumer, or whether a consumer should pass a policy explicitly.
3. Whether the ReGa liveness probe stays on by default. It costs one HTTP
   request per CCU every 30 s.
4. When the go-mqtt follow-up is scheduled.
