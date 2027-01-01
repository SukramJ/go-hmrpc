# openccu-lite (occulited)

Package `occulited` is the wire client for an openccu-lite box: the HTTP API
that occulited, the box's API service, serves behind the box's web server.
On such a box occulited holds the callback subscription of every interface
process itself and refuses a client's `init`; it offers one XML-RPC proxy per
interface, and what the processes report arrives on a server-sent event
stream instead of a callback. Beside the RPC surface it serves a metadata
API, a system API, client pairing, add-on notices and an open UPnP device
description (package doc of occulited).

The package knows the wire contract and nothing of a consumer's domain. It
does not decide what to do with events, does not retry ordinary calls, and
does not store tokens: the caller passes a token or a `TokenSource`, and a
TLS pin or `InsecureSkipVerify`. The stream readers reconnect on their own
under a caller-tunable `Backoff`.

## API

| Item | Purpose |
| --- | --- |
| `New(Config)` | client for one box; `Config` carries `BaseURL`, `Token` or `TokenSource` (`StaticToken`, `FileToken`), `TLSFingerprint`, `InsecureSkipVerify`, `Logger`, `Timeout` (default `DefaultTimeout`, 40 s). `TLSFingerprint` needs an `https` base URL. `FileToken` reads a regular file of at most 1 KiB |
| `Client.Detect(ctx)` | classifies a base URL: `DetectLite`, `DetectLiteNotReady`, `DetectCCU`, `DetectUnknown` |
| `Client.XMLRPCURL(iface)`, `Client.HTTPClient()` | the lite-rpc proxy endpoint of an interface and the HTTP client to hand to `xmlrpc.NewClient` |
| `ClassifyFault(err)`, `ParseTierFault(msg)` | recognise the proxy's refusals that arrive as XML-RPC faults over HTTP 200 |
| `Client.Events(ctx, EventsOptions)` → `*Stream` | the lite-rpc event stream; typed `Message`s on `Stream.Messages()`, resume position held across reconnects |
| `Client.MetaEvents(ctx, MetaStreamOptions)` → `*MetaStream` | the metadata change stream, resumed with `?since=`. The box does not mark the last event of a revision, so after a break soon after an event the newest revision is asked for again, and its events can come twice |
| `Interfaces`, `State`, `ParamsetDescriptions` | the RPC API: interface list, value snapshot, bulk paramset descriptions |
| `MetaVersion`, `Snapshot`, `Objects`, `Object`, `Enums`, `EnumTree`, `PutObject`, `PatchObject`, `Bulk`, … | the metadata API |
| `Health`, `Status`, `Time`, `ServiceMessages`, `SystemUpdate`, `BackupTargets`, `DownloadBackup`, `Groups`, `Reboot`, `Halt`, … | the system API |
| `StartPairing`, `PollPairing`, `CancelPairing`, `PairingCode` | client pairing |
| `AuthState`, `AuthStateOf`, `PeekAuthStateOf`, `Login`, `Logout`, `ExpandScopes` | credentials and scopes |
| `AddonNotices`, `PutAddonNotice`, `DeleteAddonNotice` | add-on notices |
| `UPnP` | the open UPnP device description |
| `NewTransport`, `NewFrameReader`, `Fingerprint`, `ParseFingerprint`, `FingerprintOf` | the building blocks, usable on their own |

## Wire facts

| Fact | Witness |
| --- | --- |
| The web server in front of occulited answers 411 to a body without a Content-Length, so the transport sends a body with a length on every POST, PUT, PATCH and DELETE (`{}` when there is nothing to send). | `occulited.NewTransport`, package doc of occulited |
| A 503 with the JSON error `down` or `starting` is the box's refusal; the transport returns it from `RoundTrip`, so the XML-RPC client above it classifies a stopped interface process as a connection failure. | `occulited.NewTransport` |
| The lite-rpc proxy refuses `init` (alone or inside `system.multicall`) and any method beyond the credential's tier with fault -1 over HTTP 200, not with an HTTP error. The init text is exactly `InitRefusalText`; the tier text is `not permitted: <method> needs rpc:<tier>`. | `occulited.ClassifyFault`, `occulited.InitRefusalText`, `occulited.ParseTierFault` |
| The proxy gives most methods 30 s; the client's `DefaultTimeout` of 40 s sits above it so a slow interface process surfaces as the box's 503 `down`. From release 2.3.0-rc.0 on `updateFirmware` may take 20 minutes, `installFirmware` and `searchDevices` 5: set `Config.Timeout` for them. | `occulited.DefaultTimeout` |
| The proxy is reached at `/api/rpc/v1/xmlrpc/<interface>`, the bulk paramset descriptions at `/api/rpc/v1/paramsets/<interface>`; at most `MaxParamsetAddresses` (2000) addresses per request. | `hmrpctest/golden/occulited/lite/*_listDevices.request`, `*_paramset_descriptions.request`; `occulited.MaxParamsetAddresses` |
| The lite-rpc stream sends a heartbeat every 15 s, the metadata stream every 30 s; a reader declares a stream dead after three missed heartbeats. | `occulited.DefaultHeartbeatTimeout`, `occulited.DefaultMetaHeartbeatTimeout` |
| A stream event carries the value as JSON: the XML-RPC type is lost on the way (a double 1.0 arrives as 1, a dateTime or base64 as its raw string); the consumer re-types it from the paramset description. | `occulited.Event` |
| A `resync` message reports missed messages: `boot` (the box restarted or the resume id is foreign), `gap` (the ring no longer covers the resume position), `overflow` (the stream's queue overflowed; the stream ends right after). What an overflow dropped is not replayed when later messages followed it: values can be read again, button presses are lost. | `occulited.Resync` |
| On the metadata stream every event of one mutation carries the same revision. Since openccu-lite 2.2.0-rc.1 a subscriber receives a revision whole; one without room for all of its events gets `{"kind":"resync"}` in their place and the stream ends (occulited `internal/meta/store.go:164-176`, `internal/httpapi/meta.go:677-681` at `201da94`). An older box drops the events that do not fit, which can cut a revision short without a revision gap. The consumer re-reads the snapshot on a resync or a revision gap. | `occulited.MetaResync` |
| `Detect` reads `GET /api/meta/v1/version` (a JSON document with `"api":"meta"` is a lite box), treats 503 `starting` as a starting box, and otherwise asks `GET /ise/checkrega.cgi` (body `OK`) to tell a CCU from unknown. Neither request carries the token; the box answers the version document without one. | `occulited.Client.Detect`; occulited `internal/httpapi/auth.go:451` at `492a141`; `hmrpctest/golden/occulited/lite/detect.response` |
| With its HTTPS redirect on, the box sends a request on port 80 to the same host over HTTPS. The client follows that redirect, and one on the same scheme, host and port; it follows no other, and none that would turn a POST into a GET, so credentials stay on the box. | `occulited.Client.HTTPClient`; openccu-lite `buildroot-external/overlay/base/etc/lighttpd/conf.d/httpsredirect.conf:12-16` at `67ae1da08` |
| Reading the auth state counts as activity of the session and restarts its idle time. `GET /api/auth/v1/state?peek=1` does not, and its answer carries `"peek": true`. An occulited before 2.0.0-beta.7 ignores the parameter, counts the request and leaves the mark out; so does a box whose authentication is switched off, which has no session to spare. | `occulited.Client.PeekAuthStateOf`; occulited `internal/httpapi/auth.go:812-821`, `:881-918` and `internal/auth/auth.go:1586-1604` at `492a141`; not among the golden captures |
| A metadata ref in a URL path has `:` encoded too. | `occulited.EscapeRef` |

`TestGoldenLiteBoxReplays` in `occulited/golden_test.go` serves every answer
captured from a box: every read must decode, and every request the client
sends must be the captured one.

## Errors

An error of the HTTP exchange carries an `hmrpc.Context` with protocol
`hmrpc.Occulited`, the HTTP path as the method and the box's host; an error
found in the decoded answer (`ErrNoParamsetRoute`, `*MajorError`) and
`ErrPairingFingerprintMismatch` do not. A
non-success answer is an `*APIError` (`Status`, `Code`, `Message`, `Scope`,
`Detail`, `RetryAfter`).

| Condition | Error |
| --- | --- |
| 503 `down` or `starting` | `*APIError`, matches `hmrpc.ErrNoConnection` |
| 401 | `*APIError`, matches `hmrpc.ErrAuthFailure` |
| 403 naming a scope | unwraps to `*ScopeMissingError` (an alias of `hmrpc.ScopeMissingError`), matches `ErrScopeMissing` and `hmrpc.ErrPermissionDenied` |
| proxy init refusal (fault -1 over HTTP 200) | after `ClassifyFault`: wraps `ErrInitRefused` |
| proxy tier refusal (fault -1 over HTTP 200) | after `ClassifyFault`: wraps `*ScopeMissingError` |
| 409 `revision-conflict` | `ErrRevisionConflict` |
| 404 `unknown-object`, `unknown-group` | `ErrUnknownObject`, `ErrUnknownGroup` |
| 429 `too-many-streams` | `ErrTooManyStreams` |
| redirect to another host or port, or from HTTPS to HTTP | `*APIError` with the 3xx status; nothing is sent there |
| answer that breaks the contract | `ErrProtocol` |
| stream line above 1 MiB (`DefaultMaxLine`), stream frame above 2 MiB | `ErrProtocol`, wrapping `ErrLineTooLong` or `ErrFrameTooLong` |
| API major above the supported one | `ErrUnsupportedMajor` |
| box without the paramset route | `ErrNoParamsetRoute` |
| TLS certificate other than the pinned one | `*FingerprintError`, matches `ErrFingerprintMismatch` |
| certificate the box reports at the start of a pairing differs from the one seen, or a poll or cancel meets another one than the start | `ErrPairingFingerprintMismatch`; the poll secret and the nonce are not sent |
| ref, enum, node path, notice id, pairing id or interface name that is empty or has an empty, `.` or `..` part between slashes | `ErrPathSegment`, nothing sent; `XMLRPCURL` returns `""` |
| stream silent past its heartbeat timeout, stream closed by the box | `ErrHeartbeatTimeout`, `ErrStreamEnded` |

A stream reader waits as long as the box asks with `Retry-After`, but at most
`Backoff.Max` or 60 s, whichever is longer. The body of an error answer is read
for at most 15 s.

`Config`, `LoginResult`, `Pairing`, `PairingResult` and `RestoreApplyRequest`
mask their credential when they are printed with `fmt` or logged with `slog`;
the fields and their JSON form are unchanged.

## Example

```go
box, err := occulited.New(occulited.Config{
	BaseURL:        "https://openccu-lite.local",
	TokenSource:    occulited.FileToken("/run/secrets/occulited-token"),
	TLSFingerprint: pin,
})
if err != nil {
	return err
}

rpc, err := xmlrpc.NewClient(box.XMLRPCURL("HmIP-RF"),
	xmlrpc.WithHTTPClient(box.HTTPClient()), xmlrpc.WithInterface("HmIP-RF"))
if err != nil {
	return err
}
_, err = rpc.Call(ctx, "listDevices")
err = occulited.ClassifyFault(err)

s := box.Events(ctx, occulited.EventsOptions{Interfaces: []string{"HmIP-RF"}})
for m := range s.Messages() {
	if m.Kind == occulited.KindEvent {
		handle(m.Event.Address, m.Event.Key, m.Event.Value)
	}
}
```
