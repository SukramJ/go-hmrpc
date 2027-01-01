# reliability

Package `reliability` holds four transport-free primitives for calls to the
CCU interface processes, and a `Caller` that composes them around any
`hmrpc.Caller`:

```go
c, _ := xmlrpc.NewClient("http://ccu:2010/")
rc := reliability.Wrap(c)            // DefaultPolicy
defer rc.Close()
p := proc.New(rc)
```

Its decisions rest on two protocol facts the module already publishes, not
on a classification of its own:

- the method catalogue ([methods.md](./methods.md), `hmrpc.LookupMethod`):
  `Effect` says whether a method only reads, `ResendSafe` whether it may be
  sent again after its reply was lost;
- the fault catalogue ([errors.md](./errors.md), `Fault.Transient`).

Everything else is an operating choice, collected in `Policy`.

## The call path

```
Caller.Call
  → Coalescer   identical concurrent reads share one call
  → Breaker     one outcome per call; control methods pass
  → Retrier     per attempt: backoff, fixed fault delays, recovery wait
  → Throttle    one permit per attempt, returned before each backoff
  → next        the transport
```

| Class | Which methods | Throttle | Breaker | Coalesced |
| --- | --- | --- | --- | --- |
| control | `Policy.ControlMethods` (`init`, `ping`, `getVersion`, `system.listMethods`, `system.methodHelp`, the JSON-RPC `Session.*` calls) | `Control` | passes in every state | no |
| read | catalogue `Effect == EffectRead` | `Read` | yes | yes |
| write | everything else, uncatalogued methods included | `Write` | yes | no |

The coalescer comes first so that callers joining a read in flight hold no
throttle permit and count once against the breaker. The throttle permit is
held per attempt: a call that backs off for a duty-cycle fault does not
block the calls behind it.

Per-call settings travel in the context:

```go
ctx = reliability.WithCallOptions(ctx, reliability.CallOptions{
	Priority:  reliability.PriorityHigh,
	Address:   "0001D3C99C5E3F:4",
	Supersede: true, // cancel older calls still waiting for this address
})
```

## Order of writes

A write that waits, for a throttle permit or for its next attempt, is not
sent any more once a newer write to the same target was sent: it fails with
`ErrSuperseded`, at once and not at the end of its backoff. "Newer" means
called later; "sent" means handed to the transport, whatever came of it.
Without this rule the repeat of an older command would undo a newer one.

| Method | Target |
| --- | --- |
| `setValue` | address, `VALUES`, parameter (OpenCCU-Base `src/rfd/RFChannel.cpp:155-161`) |
| `putParamset` | address, paramset key and name of every member it carries; only the members sent are written ([methods.md](./methods.md)) |
| `system.multicall` | the targets of its calls |
| `setInstallMode`, `setInstallModeWithWhitelist` | the interface's install mode |
| `addLink`, `removeLink`; `setLinkInfo` | sender and receiver |
| `setTeam`; `setBidcosInterface` | channel; device |
| `setMetadata`; `setVolatileMetadata`, `deleteVolatileMetadata` | object and data id; data id |
| `reportValueUsage` | address and value id |
| `setInterfaceClock`; `setRFLGWInfoLED` | the interface |
| any other method, or a call whose naming parameters are not strings | not known; the rule does not apply |

- Writes to different parameters, paramsets or addresses never affect each
  other.
- A `putParamset` or a batch fails as a whole when a newer write set one of
  its members. It is never sent in part; the caller learns from the error
  that the rest was not written, and decides.
- The layer does not know a parameter's type, so the rule holds for an
  action such as `PRESS_SHORT` too: of two presses the older one, when it
  had to wait, fails instead of following the newer one.
- Names are compared as passed. A parameter that sets others on the device
  is not seen as writing them.
- With more than one write in flight (`MaxInFlight` above 1), two attempts
  on the wire at the same time have no order.

`Supersede` is wider and is the caller's choice: every older call of the
same throttle with the same `Address` is cancelled, whatever parameter it
sets. Calls queued or between two attempts end with `ErrSuperseded`; one on
the wire finishes its attempt and is not repeated. A newer call is never
cancelled, not even when the superseding call itself is repeated.

## Ending the calls that wait

`Caller.Abort(err)` ends every call in the queue of a throttle or between two
attempts with `err`, which is neither repeated nor counted against the
breaker; later calls pass. It is for a link found dead: a command that
outlives the outage in the queue would act long after it was given. `ccu` uses
it when an interface is lost. `Caller.Close` ends the same calls with
`ErrThrottleClosed` and refuses later ones.

## Breaker

Closed → open after `FailureThreshold` consecutive wire failures; open →
half-open after `OpenTimeout`; half-open lets one probe through at a time and
closes after `SuccessesToClose` successes, or opens again on one failure. A
call it does not let through fails with `ErrCircuitOpen` and is not sent.

Only a **wire failure** counts (`IsWireFailure`). These do not:

| Error | Why |
| --- | --- |
| a fault, a JSON-RPC error object, a malformed reply (`hmrpc.ErrClientException`), `ErrUnsupported` | the remote answered, so it is reachable |
| `ErrAuthFailure`, `ErrPermissionDenied` | the remote answered and refused; the link is healthy |
| `ErrUnencodableString` | the request was never sent |
| `context.Canceled` / `DeadlineExceeded` while the caller's own context is done | the caller left; a transport timeout with a live caller context does count |
| `ErrQueueFull`, `ErrThrottleClosed`, `ErrSuperseded`, `ErrCoalescerCleared`, `ErrCircuitOpen`, the error of `Caller.Abort` | this package ended the call; a read whose coalescer was cleared may have been sent, and a superseded call may have had earlier attempts; the others were not sent |

A `PriorityCritical` call may send one probe through an open breaker (for a
command that must be attempted even on a link that looks dead). Its success
does not close the breaker. It uses the same single slot as half-open, but
a probe that waits for its next attempt does not keep it out: nothing is on
the wire then. A call that panics frees the slot and counts neither way.
State listeners run in order, outside the lock;
a panicking listener is recovered so the others still run.

## Retrier

It repeats only what a repeat can change:

- a transport failure (`hmrpc.ErrNoConnection`);
- a transient fault (`(*Fault).Transient`: -1, -8, -9, -10, except a -1
  that names an unknown method, see [errors.md](./errors.md));
- `ErrQueueFull`, which hands a call back from a full throttle queue.

A permission refusal (`hmrpc.ErrPermissionDenied`, which every
`*hmrpc.ScopeMissingError` matches) is never repeated, even when the fault
it wraps is transient, as an openccu-lite tier refusal (-1) is.

After `hmrpc.ErrReplyLost` the remote may already have executed the call. It
is sent again **only if the catalogue marks the method `ResendSafe`**; a
method the catalogue does not know is sent once. A dial that never reached
the remote is not a lost reply and is retried for writes too.

Waits between attempts:

| After | Wait |
| --- | --- |
| `FaultDutyCycle` (-8) | `DutyCycleDelay`, fixed, no jitter |
| `FaultTransmissionPending` (-10) | `TransmissionPendingDelay`, fixed, no jitter |
| any other retryable error, breaker open | wait for the breaker to leave the open state, at most `max(backoff, RecoveryWait)` and never past the end of its open timeout |
| any other retryable error | exponential backoff from `Initial` to `Max`, `Multiplier`, ± `Jitter` |

The fixed waits do not advance the backoff schedule. Retries of one call go
straight to the throttle, past the breaker, which is why a chain that finds
the breaker opened by other calls waits for it instead of sending into a
link known to be dead. Control calls do not wait: they are what
re-establishes the link.

## Throttle

A priority-aware semaphore: `MaxInFlight` permits; waiting calls are
admitted critical first, then high, then low, in arrival order within one
priority. Optional guards for non-critical calls: a burst window
(`BurstThreshold` calls per `BurstWindow`), a minimum gap
(`InterCommandDelay`) and a queue bound (with `MaxQueueDepth` calls waiting,
critical ones counted, a further call fails with `ErrQueueFull`). A critical call passes all three. `Purge(addr…)`
cancels queued calls for an address with `ErrSuperseded` (on a `Caller` also
those waiting for their next attempt); `Close` releases
every waiting call with `ErrThrottleClosed`.

`Priority`'s zero value is `PriorityLow`, so a call that sets nothing is an
ordinary one. Code tests for the critical class by comparing with
`PriorityCritical`.

## Coalescer

One call per key at a time; callers that ask for a key in flight get its
result. The key (`CoalesceKey`) is the method and every parameter in an
encoding that keeps kinds apart. The shared call runs under the first
caller's values and deadline but not its cancellation, and is cancelled when
every participant has left. `Clear` (run by `Caller.Close`) releases every
participant with `ErrCoalescerCleared`, never with an empty result.

## Policy defaults

`DefaultPolicy()` carries the values openccu-loom runs with, so a consumer
that migrates from it behaves as before. They are **operating choices, not
CCU facts**; every one is configurable.

| Area | Values |
| --- | --- |
| Breaker | 5 failures, 30 s open, 2 successes to close |
| Retry | 3 attempts; 2 s to 30 s, ×2, jitter 0.2; DUTY_CYCLE 40 s; TRANSMISSION_PENDING 5 s; recovery wait 120 s |
| Throttle | read and write 1 in flight, queue 4; control 8 in flight, queue 32; no burst guard, no inter-command delay |
| Coalescing | on |

Where a CCU fact bears on a value, it is stated with its source. BidCos-RF
raises -8 when a firmware update does not fit the remaining airtime budget
(OpenCCU-Base `src/rfd/RFDevice.cpp:1492`); no open source states how long
that budget takes to recover, so the 40 s is an operating value. When a -10
clears is not witnessed here, so its delay is an operating value too. The burst guard
and the inter-command delay are off, as openccu-loom ran them:
pacing radio traffic is a change to measure against
a real CCU before it becomes a default.

## Counters

`Caller.Stats()` returns a snapshot of every primitive: breaker state,
requests, rejections and openings; retries, successes after retry,
exhausted calls, recovery waits and lost-reply stops; per-throttle in-flight,
waiting, queued, rejected, purged and paced calls; coalescer totals.

Three hooks report as things happen, each set with an option on `Wrap`:
`WithStateListener` (breaker transitions), `WithCoalesceHook` (a read
joining one in flight) and `WithExhaustedHook` (a call that failed on its
last allowed attempt, with the method, the attempts and the error the
caller gets). A call that stops early, on an error a repeat cannot change,
a lost reply that is not safe to resend, or a done context, is not
exhausted. A hook runs on the goroutine that caused the report: the
calling one, or for a coalesced read the one that makes the shared call. It
must not block.
