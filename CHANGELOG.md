# Changelog

All notable changes to go-hmrpc are recorded in this file.
The project follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.5.0] - 2027-01-01

### Added

- `ccu.StreamFailed` reports why the event stream of an openccu-lite box ended
  or was refused. A wrong token or another certificate looked like a box that
  is switched off.
- `receiver.Stats.XMLRPCError` and `BINRPCError`: why a listener accepts no
  callbacks now.
- `ccu.Readiness.RecoveryLimit`, `ccu.CauseProcessRestarted`,
  `ccu.ErrStillRunning`, `jsonrpc.Client.Close` with `jsonrpc.ErrClosed`,
  `reliability.Caller.Abort`, `callback.MethodLister`, `hmrpc.Mux.OnPanic`,
  `binrpc.WithFullHook`.

### Changed

- A call that waits when its interface is lost fails at once with
  `ErrNotConnected`. It was sent after the return, possibly minutes later.
- `ccu.Connection.Close` closes the JSON-RPC client: a later call fails
  instead of opening a session nobody ends. It no longer waits without end for
  a hook, watcher or handler that does not return, and then unregisters all
  the same (`ErrStillRunning`).
- When the context of `Connection.Start` ends, the interfaces are `Stopped`.
  They stayed `Connected` although every call was refused.
- `ccu.New` refuses a `CheckInterval` that is not shorter than
  `CallbackFreshness`; it lost a healthy interface at every check.
- A recovery goes on without ReGaHss after `Readiness.RecoveryLimit` (5 min).
- A restart of rfd or hs485d between two checks is noticed, and
  `AfterReconnect` runs.
- `occulited.MetaStream` asks for the newest revision again when a connection
  ends while events of it may be missing; some events then come twice.
- Repeated log records about unrouted callbacks and refused calls come once per
  hour with their number.

### Fixed

- A callback handler that panics costs that one event. On XML-RPC the batch
  went unanswered, rfd sent it again, and the events behind the bad one were
  lost; on BIN-RPC they were lost too.
- A callback listener outlives a shortage of buffers or memory and is bound
  again when its socket is gone. It ended until the process was restarted.
- A caller that leaves during a JSON-RPC login no longer costs a session of the
  CCU's small pool.
- A login that fails after the CCU refused a call is reported as such, not as
  `ErrPermissionDenied`; a method list not read because of an outage is asked
  for again.
- openccu-lite: many announced devices are read with one call instead of one
  each, which held up the events of every interface; a device whose
  description could not be read is announced once it can; a process that does
  not answer a type lookup holds up the events for 2 s at most, once per 30 s;
  a loss during a read-back is reported at once; the breaker does not delay the
  return.
- A former callback URL whose `deinit` went unanswered is removed at the next
  registration or `Close`.
- A panic in `ccu.Config.Observer`, `receiver.Config.PeerAllowlist` or
  `OnPeerRefused` no longer ends the process.
- `receiver.Receiver.Close` gives both listeners the whole `ShutdownTimeout`.
- `reliability.Caller.Close` ends a call that waits for its next attempt.
- The error for an exhausted port range names the reason of the first port.

## [0.4.0] - 2026-12-31

### Added

- `occulited.Client.PeekAuthStateOf` reads the auth state of a foreign
  credential without counting as activity of its session, for a program that
  asks repeatedly whether a session still stands. `AuthState.Peeked` tells
  whether the box knew how to.

### Changed

- Breaking: `receiver.Config.MaxConnectionsPerPeer` is now
  `receiver.Listen.MaxConnectionsPerPeer`, set per listener. CUxD opens a
  BIN-RPC connection per event and does not repeat one that was refused, so a
  cap that suits the XML-RPC listener loses events there. docs/receiver.md,
  "Listener hygiene", has the measured numbers.

## [0.3.0] - 2026-12-30

### Added

- `jsonrpc.LimitResponse` bounds the response body of one `Call`, below or
  above the client's `WithResponseLimit`.
- `occulited.ErrPathSegment` reports a value that cannot stand in a request
  path.
- `SECURITY.md`: how to report a vulnerability privately, and the scope.
- `receiver.Config.MaxConnectionsPerPeer` caps the connections one source
  address holds at once on each listener, so that one host cannot take all of
  `MaxConnections`. Unset, nothing changes. docs/receiver.md, "Listener
  hygiene", says what is known about the number a CCU needs.
- `occulited.ErrFrameTooLong` reports an event-stream frame above the limit
  named under "Changed".
- `hmrpc.Mux.SetBatchAnswerLimit` and `xmlrpc.WithAnswerLimit` set the limits
  named under "Changed".
- `ccu.Config.CallbackPathSecret` puts the XML-RPC callback route on a path
  segment only the consumer and the CCU know, instead of the connection's
  name; `receiver.WithSecretSegment` does it for one route. Unset, nothing
  changes. docs/ccu.md, "Callbacks from other hosts", says what supervision
  rests on and what protects BIN-RPC, which has no path.
- `jsonrpc.Client.DownloadBackupTo` writes the backup to an `io.Writer` as it
  arrives, so the caller decides where it goes and how large it may get.

### Changed

- `jsonrpc.Client.Call` decodes the result from the received body instead of
  from a copy of it, and converts an ISO-8859-1 body in one step: a call
  allocates one body less, two less for ISO-8859-1.
- The methods of `occulited.Client` that put a ref, an enum, a node path, a
  notice id, a pairing id or an interface name into a request path refuse a
  value that is empty or has an empty, `.` or `..` part between slashes, with
  `ErrPathSegment` and without a request. `XMLRPCURL` returns `""` for such a
  name.
- `occulited.Client.PollPairing` and `CancelPairing` talk over TLS only to the
  certificate `StartPairing` saw (`Pairing.Fingerprint`), also with
  `InsecureSkipVerify`, and follow no redirect. Another certificate is
  `ErrPairingFingerprintMismatch`, and the poll secret and the nonce are not
  sent. A box that changes its certificate during a pairing needs a new one.
- `occulited.Client` follows a redirect only on the same scheme, host and port,
  and from HTTP to HTTPS on the same host, as the box's own HTTPS redirect does,
  and none that would turn a POST into a GET. Any other redirect is the answer: an `*APIError` with
  the 3xx status, or the response itself from `HTTPClient()`. The token, a
  password or a recovery key does not go to another server.
- `occulited`: an event-stream frame is limited as a whole, comments included,
  to the line limit and another 1 MiB (2 MiB for the stream readers). A longer
  one ends the connection with `ErrProtocol`.
- `occulited.Backoff`: a `Retry-After` of the box counts up to `Max`, or up to
  60 s where `Max` is shorter; `APIError.RetryAfter` still has the value the box
  sent.
- `occulited.New` refuses a `TLSFingerprint` with an `http://` base URL, where
  the pin was never checked.
- `occulited.Client.Detect` and `UPnP` send no token. They work without a
  readable token file, and `Detect` no longer says anything about the token.
- `occulited.FileToken` reads a regular file of at most 1 KiB, directly or
  through links, and refuses a pipe, a device and a larger file.
- `occulited.Config`, `LoginResult`, `Pairing`, `PairingResult` and
  `RestoreApplyRequest` mask their credential when `fmt` prints or `slog` logs
  them. The error of a call that got no answer names the address without its
  query.
- `cmd/hmrpc-capture` replaces a name, an address or a credential also where the
  captured body writes it with JSON or XML escapes, and checks the strings
  decoded from a fixture before it writes one.
- The golden `Device.listAllDetail` answer in `hmrpctest` has other pseudonyms
  for the eleven channel names with a slash; its structure and length are the
  same.
- The golden openccu-lite answers `enums`, `objects` and `snapshot` in
  `hmrpctest` have pseudonyms for the ids of the enum nodes, too; structure and
  length are the same.
- A method name, an interface id or a path a peer sent is shortened to 64
  bytes, with its full length behind it (`abc...(1048576 bytes)`), in the log
  records of the `receiver`, `xmlrpc` and `binrpc` servers and in the fault
  messages the module builds from it (`method not found: …`, `no route
  registered: …`). A logged fault message is shortened to 512 bytes; the
  fault a handler returns is answered unchanged. Dispatch and observers use
  the full name as before.
- `xmlrpc.Server` answers a request that does not decode with HTTP 400 and
  the fixed text `decode request failed`; the reason is in the debug log only.
- The errors of the `xmlrpc` decoder quote at most 64 bytes of a value or an
  element name. They match `hmrpc.ErrMalformed` as before; for a number they
  wrap `strconv.ErrSyntax` or `strconv.ErrRange`, no longer a
  `*strconv.NumError`, whose text repeats the number.
- The answer of a `system.multicall` is limited while it is built, to 10 MiB
  (the largest BIN-RPC message, and the default response limit of the XML-RPC
  client): `hmrpc.DefaultBatchAnswerLimit` for an `hmrpc.Mux`,
  `binrpc.MaxMessageSize` for the BIN-RPC listener of `receiver`. A larger
  one is answered with one fault, and its remaining sub-calls do not run;
  over BIN-RPC the connection was closed before.
- `xmlrpc.Server` answers a fault when a response exceeds 10 MiB
  (`xmlrpc.DefaultResponseLimit`). A server that has to send more, such as a
  simulator with a very large inventory, sets `xmlrpc.WithAnswerLimit`.
- `xmlrpc.Server`, and with it the XML-RPC listener of `receiver`, answers a
  request that carries an `Origin` or a `Sec-Fetch-Site` header with HTTP 403:
  only a browser sends them, and no web page is meant to make calls. To serve
  browsers on purpose, remove both headers in a handler in front of the server.
- `receiver` logs the failed sub-calls of a BIN-RPC `system.multicall` in one
  record, `receiver: binrpc multicall sub-calls failed`, with `failed`, `calls`
  and the first failure, instead of one record for each.
- `receiver`: the log line of a callback on an unrouted path no longer names
  the segment after `/RPC2/`.
- `reliability`: a write that waits, in the queue or for its next attempt, is
  no longer sent once a newer write to the same target was sent. It fails
  with `ErrSuperseded` where it was sent after the newer one before, and a
  consumer has to expect that error from calls that set no `CallOptions`. The
  target is the single parameter (address, paramset, name); writes to
  different parameters do not affect each other. A `putParamset` that shares
  one member with a newer write fails as a whole. docs/reliability.md, "Order
  of writes", has the rule.
- `ccu`: the HTTP client a connection builds without `Config.HTTPClient`
  bounds each request to 60 s (`xmlrpc.DefaultTimeout`), also for a call with
  a longer deadline, and follows a redirect only to the same server or from
  http to https on the same host. Any other redirect fails the call with its
  HTTP status. A consumer that needs something else passes its own client.
- `ccu`: a panic in a hook, in the watcher, or, on an openccu-lite
  connection, in the handler or `Lite.TypeValue` is logged with its stack
  instead of ending the process; a hook is reported as `HookFailed`.
- `ccu`: an interface that is lost because the CCU's interface list dropped it
  is lost once, not at every check, until the CCU lists it again. An empty
  list is ignored.
- `ccu`: `New` logs a warning for an interface with an `http://` URL when both
  `TLS` and `Credentials` are set.
- The `jsonrpc`, `rega` and `xmlrpc` clients follow no redirect: a 3xx answer
  is `ErrClientException` (`ErrInternalBackendException` for
  `jsonrpc.Client.DownloadBackup`). A client given with `WithHTTPClient` that
  has a `CheckRedirect` keeps it, now also for `DownloadBackup`. An endpoint
  that answers with a redirect to its real address has to be configured with
  that address.
- `jsonrpc.Client.DownloadBackup` returns an error instead of the bytes for an
  empty answer, an HTML page and the CCU's "ERROR: creating backup", and does
  not read the body of an error answer.
- The errors of `NewClient` in `jsonrpc`, `rega` and `xmlrpc` name what is
  wrong with the endpoint and no longer repeat it, and a transport error of
  `DownloadBackup` no longer holds the URL: both can carry a credential.
- `jsonrpc`: a login answered with HTTP 401 or 403 starts the login back-off
  like one the CCU rejects; until it elapses, calls fail with `ErrAuthFailure`
  and send nothing.
- `jsonrpc.Substitute` refuses a value with a character outside ISO-8859-1 with
  `ErrScriptParam`, which then also matches `hmrpc.ErrUnencodableString`. The
  template itself is not checked.
- `jsonrpc.Error`, `hmrpc.Fault` and the login log record shorten the text of the
  CCU to 512 bytes and add its full length; the fields `Message` and `Data` stay
  as received. Other errors of `jsonrpc`, `rega` and `proc` quote at most 64
  bytes of an answer.
- The HTTP clients the module builds itself take no proxy from the environment
  (`HTTP_PROXY`, `HTTPS_PROXY`). A consumer that reaches a CCU through one passes
  an HTTP client with it (`WithHTTPClient`, `ccu.Config.HTTPClient`);
  `occulited.Client` always connects directly.

### Fixed

- `binrpc`: the memory for decoding a message follows its size at every
  nesting depth. The elements an array or a struct declares count against
  the same payload bytes as those of the containers around it; a message that
  declares more is refused with `hmrpc.ErrMalformed` before memory is
  reserved for them.
- `binrpc.Server` recovers from a panic in the handler: it logs the panic with
  its stack, answers fault -1 `internal error` and keeps serving the
  connection. A panic elsewhere on a connection closes that connection only.
- `binrpc.Server` gives the write of an answer the full I/O timeout. A handler
  that took longer than what was left of it had its answer lost although the
  call had run.
- `xmlrpc` refuses a `dateTime.iso8601` that Go cannot write as JSON, as sent
  or in UTC: an offset of 24 hours, or a year outside 0 to 9999. All others
  decode as before, their offset included.
- `occulited`: an error answer whose body does not end holds a stream reader, a
  backup or a restore for at most 15 s instead of until the context ends.
- `occulited`: a `Retry-After` too large for a `time.Duration` no longer wraps to
  a short or a negative wait.
- `occulited`: an event id that cannot go into a request header, or is longer
  than 128 bytes, is refused with `ErrProtocol` instead of being kept as the
  resume position, which failed every later connection. Such an
  `EventsOptions.LastEventID` leads to a resync.
- `jsonrpc.Client`: `Login`, `Renew` and `Logout` run one after the other with
  the logins the client does itself. Concurrent logins leave one session open on
  the CCU, and `Logout` ends the session it was called for, also one whose login
  was still under way. Waiting for another caller's login ends with `ctx`.
- `proc`: a list or a paramset description with an element of the wrong kind is
  refused before memory for the decoded result is allocated.
- `cmd/hmrpc-capture` replaces IP and hardware addresses wherever they stand in
  an exchange, the ids of openccu-lite enum nodes, the serial number and the host
  name of a UPnP description, and every session of a run. It names the members
  whose strings it kept, for review.
- `cmd/hmrpc-capture`: Ctrl-C or the end of the ten minutes ends a run in order:
  the callback registration is removed, a switched test device is set back, the
  session is logged out, and no fixture is written.
- `reliability.CallOptions.Supersede` also ends older calls that wait for
  their next attempt, and a repeated call no longer cancels newer ones.
  `Caller.Purge` ends calls that wait for their next attempt too.
- `ccu`, openccu-lite: a state message for an interface the box never
  introduced is ignored, and the connection keeps at most 256 interface names
  it does not carry and the value types of at most 8192 addresses per
  interface.
- `ccu`: the errors of `New` show `xxxxx` in place of the user and password of
  an interface URL or host.
- `reliability`: a `PriorityCritical` call is sent while the breaker's probe
  waits for its next attempt; it failed with `ErrCircuitOpen` before. A call
  that panics no longer keeps the probe slot.

## [0.2.15] - 2026-12-24

### Changed

- The heads of the files name "The go-hmrpc Authors" (`AUTHORS`), and the
  work a file has portions of; `THIRD-PARTY-NOTICES.md` lists the works;
  `docs/provenance.md` has the rules and `script/headercheck` checks them.
- The fields of the exported structs in `occulited` stand in another order.
  Names, types and JSON keys are the same; a composite literal without field
  names has to be written with them.
- Comments and pages: statements about the CCU, openccu-lite and this module
  checked against the lines and captures they describe, and corrected.

### Fixed

- `hmrpc.Methods()` marks `getAllMetadata` as documented by Homegear.
- `jsonrpc.Client.SetInstallModeHMIP` refuses a device address together with
  `on` (`hmrpc.ErrUnsupported`). The CCU ignored the address and opened the
  pairing to every device. To limit the pairing, call
  `setInstallModeWithWhitelist` of HmIP-RF over XML-RPC; without an address
  the method works as before.
- `jsonrpc.Client.GetAuthEnabled` and `GetHTTPSRedirectEnabled` read the
  number 1 a CCU answers as true; they always reported false. An answer that
  is no flag is `hmrpc.ErrMalformed`.
- `jsonrpc.Client.Login` reports a CCU whose login page is not available (503)
  as `hmrpc.ErrInternalBackendException`, not as `hmrpc.ErrAuthFailure`, and
  does not start the login backoff for it.
- `jsonrpc.Client.PollValueChanges` is no longer cut by the timeout of the HTTP
  client: a `LongPoll` call with a deadline on its context ends with it.
- `jsonrpc.Client.ValueChangeValues` asks for the IDs the subscription was made
  with, not for all system variables.
- `occulited.Client.InstallSystemUpdate` reports `OK` for an accepted install.
- `binrpc` encodes subnormal numbers, and reads numbers from 2^1023 up;
  both ends were wrong or refused. Exact powers of two are written with the
  mantissa the firmware uses.
- `reliability.Throttle` holds the burst threshold and the inter-command delay
  for calls that ask at the same moment.

## [0.2.14] - 2026-12-19

### Added

- `receiver.Config.OnPeerRefused` is called for every connection
  `PeerAllowlist` refuses, on the XML-RPC and the BIN-RPC listener, with a
  `receiver.RefusedPeer`: the peer's address and port, the listener
  (`receiver.ListenerKind`) and the time. Before, a refusal left only a
  debug log line. It runs on the accepting goroutine and must not block;
  the receiver does not rate-limit it, so the consumer sees every
  refusal (#54).
- `ccu.PongUnasked` reports a PONG the connection did not ask for, with the
  interface it reached, the id it carries and its `ccu.UnaskedKind`:
  another client's id (`UnaskedForeignID`, dropped silently before), or
  the connection's own id when no ping is owed its PONG
  (`UnaskedNotOwed`), which a second client pinging under the same id
  produces, but not only that: PONGs of an earlier run's pings still queued
  at the process can produce it too, so it alone is no proof of a second
  registration. Pings are counted apart from the PONG check, so the late
  PONGs of missed pings and the PONGs with the check off are not reported;
  a ping whose PONG never comes stays owed and silences one later unasked
  PONG (#54).

### Changed

- The fake CCU of the `ccu` tests follows each process as the golden
  corpus shows it: rfd and CUxD answer `ping` with `[true]` and send
  events inside `system.multicall`, HmIP-RF puts its PONG on `CENTRAL:0`,
  rfd and VirtualDevices call a new client back before they answer `init`
  and HmIP-RF after, and HmIP-RF and VirtualDevices keep only the latest
  URL under one id. `TestFakeProfilesMatchTheGoldenCorpus` drives the fake
  and compares it with the corpus.

## [0.2.13] - 2026-12-13

### Fixed

- The XML-RPC server sends `Content-Length` on every answer. An answer of
  more than about 2 KiB went out chunked, which rfd's and hs485d's client
  drops: a `listDevices` answer listing a few devices with their channels
  counted as a failed call, so rfd neither announced the devices the
  client lacked nor removed those it no longer has.

### Added

- `hmrpc.ReceivedAt` and `hmrpc.Batch` read, from a callback's context,
  when the request carrying it arrived and which request it came in: every
  sub-call of one `system.multicall` shares both. The receiver stamps them
  for XML-RPC and BIN-RPC, `hmrpc.Mux` for a request that arrives without
  one, and an openccu-lite connection passes on the box's `TS` and `Batch`.
  `hmrpc.WithReceipt` and `hmrpc.StampReceipt` set them on another receive
  path (#49).
- `make ccu-live` carries VirtualDevices as a third interface through every
  phase, logs what the connection sees during an HMIPServer restart, and
  runs `TestConnectionLiveHangingReceiver`: a callback receiver that
  accepts and never answers, measured per interface with supervision off and
  recovered from with supervision on (`HMRPC_LIVE_HANG`, default 10 min).
- `hmrpc-capture -only cbprobe` records timed callback probes (half-known
  inventory, two URLs under one interface id, ping and deinit when never
  registered), and `-only noauth` a call without credentials. The corpus
  holds both from a test CCU, and `hmrpctest.Exchange.AtMillis` carries a
  probe exchange's time since its round's first `init`.

### Changed

- Statements about BidCos-Wired and HmIP-Wired rest on hs485d's source or
  are worded as accepted by configuration: the README no longer promises a
  wire fixture for them, `docs/methods.md` says its arguments are rfd's
  where hs485d reads fewer, `searchDevices` states hs485d's effect from
  source, `ActivateLinkParamset` no longer cites a method hs485d does not
  register, and the `replaceDevice` rule is scoped to the exchange after
  `init`.
- The callback documentation states from captures when each process calls
  back against its `init` answer, that HmIP-RF and VirtualDevices announce
  their whole inventory whatever `listDevices` returns, how each treats a
  second URL under the same interface id, and that only VirtualDevices was
  seen calling `setReadyConfig`; the `firmwareUpdateStatusChanged` and
  `error` rows are marked not witnessed.

## [0.2.12] - 2026-12-13

### Changed

- Go 1.27.5 (`go.mod` and the workflows).

## [0.2.11] - 2026-12-05

### Fixed

- An openccu-lite interface that has never been connected now has a first
  registration outcome once the box answers for it, as one on a CCU has
  once the readiness gate passed: `Registering`, then `Connected`, or
  `Reconnecting` with `RecoveryStarted` when the box reports it down or
  does not list it (`CauseInterfaceDown`) or its first inventory exchange
  fails (`CauseRegistrationFailed`). It used to stay `WaitingForCCU`
  without any event, so a consumer that waits for every interface's
  first outcome never finished its bring-up while one interface was down
  on the box. An interface the box has only just `added` still waits for
  its `up`, and a stream that closes before the first `hello` is no
  answer: the interface keeps waiting.

## [0.2.10] - 2026-12-05

### Fixed

- An openccu-lite interface the connection carries no longer counts as
  up on an interface message `added`: the box takes an interface into its
  list down and publishes `up` once it has registered with the process
  (occulited `internal/rpcsub/rpcsub.go:458,477,711-717` at `818ea22`).
  The interface now waits for that `up`, as one taken on with
  `AddInterface` already did, instead of running the inventory exchange
  against a process the box has not registered with yet.

## [0.2.9] - 2026-12-05

### Added

- `ccu.Connection.AddInterface` and `RemoveInterface`: an openccu-lite
  connection takes an interface on or off while it runs, without a new
  connection. An added interface follows the box's latest word on it like
  one built with the connection (one the box has only just `added` waits
  for its `up`: the box registers with the process after it publishes
  `added`); a removed one ends its goroutine, closes
  its reliability layer and reports `StateStopped`. Another system type
  is refused with the new `ccu.ErrUnsupported`; a name already carried
  with `ccu.ErrInterfaceExists` (#38).
- `ccu.InterfaceAppeared` and `ccu.InterfaceDisappeared`: an openccu-lite
  box reports an interface the connection does not carry (added on the
  box, newly listed by the hello after a stream reconnect, or still
  listed when `RemoveInterface` took it off), or no longer reports one
  it carries (removed on the box, or left out by the hello after a
  reconnect). A message the box replays after the hello is not reported
  again when the hello accounted for it. The events carry the name; whether an add-on provides the
  interface is read from `occulited.Client.Interfaces` (#38).

### Changed

- An openccu-lite connection opens the event stream without an
  `interface=` filter. The box applies that filter to interface messages
  too (occulited `internal/literpc/stream.go:63-68` at `818ea22`), so a
  filtered stream never reported an interface added on the box. Messages
  of interfaces the connection does not carry now travel and are dropped
  by the connection.
- The interface set of a `ccu.Connection` is a copy-on-write snapshot;
  every reader ranges over the set as it was when it started.

## [0.2.8] - 2026-12-05

### Added

- `occulited.RPCInterface.Addon`, the id of the add-on that provides an
  interface of `GET /api/rpc/v1/interfaces` (`"logic"` for openccu-lite's
  Logic add-on), and `RPCInterface.IsAddon`. An add-on interface has
  no radio functions such as pairing or device firmware. The field is empty for
  the radio interfaces (#36).

## [0.2.7] - 2026-12-04

### Added

- **JSON-RPC `ValueChange.*`**, the long polling of system variable values
  (OpenCCU-Base 29a8db15, in no firmware release yet):
  `Client.SubscribeValueChanges`, `PollValueChanges`, `ValueChangeValues`
  and `UnsubscribeValueChanges`, with `ValueChangeOptions`,
  `ValueChangeSubscription`, `ValueChange` and `ValueChanges`. The answer
  codes 404 and 409 carry `ErrValueChangeUnknownClient` and
  `ErrValueChangeNoFreeClient`; the codes are `CodeUnknownClient`,
  `CodeInvalidArgument` and `CodeNoFreeClient`. A poll is given a deadline
  of its maximum wait plus 10 s, and neither a poll nor a subscribe is ever
  sent twice; `getValues` is. The method catalogue does not list the four
  methods: it follows OpenCCU-Base's released `www/` tree, and a guard test
  asks to move them into the catalogue's table once a release carries
  them.
- `jsonrpc.LongPoll()`, a call option for a call that waits on the CCU by
  design. It takes none of the client's in-flight slots
  (`WithMaxConcurrent`), so a waiting poll does not starve the other
  calls of a shared client.
- `hmrpc.Context.LongPoll`: an observer sees such a call marked, so its
  duration is not taken for latency.

## [0.2.6] - 2026-12-04

### Added

- `hmrpc.ErrDropConnection`: a `Handler` that returns it gets no answer
  sent. The XML-RPC server closes the connection under the request, the
  BIN-RPC server closes its connection (an HTTP/2 stream is reset), and
  a `Mux` multicall whose
  sub-call returns it drops the whole batch. The remote sees the reply
  lost, as when the serving process dies mid-call; godevccu's fault
  injection needs it to run on these servers.
- `jsonrpc.Method.Info`: the method's description from the CCU's method
  table (`INFO`), decoded from ISO-8859-1. A simulator answering
  `system.listMethods` takes level and text from the catalogue instead of
  restating them.
- `xmlrpc.WithResponseCharacterReferences()` (server) and
  `xmlrpc.WithCharacterReferences()` (client): a rune outside ISO-8859-1
  is written as an XML numeric character reference (`&#8364;`) instead of
  being refused, so a simulator answers strings a client stored in UTF-8
  losslessly. The default stays the refusal.
- `hmrpctest.Partial(extensions...)`: `Check` and `Conformance` take
  options; `Partial` is for a target that implements only part of a
  process, such as a simulator. The method-list check then refuses a
  listed method the process does not serve (unless named as an extension)
  instead of demanding every method.

## [0.2.5] - 2026-12-03

### Fixed

- `ccu`: an openccu-lite connection classifies every proxy error with
  `occulited.ClassifyFault`, beneath the reliability layer. The proxy's
  tier refusal (a `-1` fault) now reaches `Connection.Caller` as
  `hmrpc.ErrScopeMissing` instead of a bare fault.
- `reliability`: a permission refusal (`hmrpc.ErrPermissionDenied`, which
  a `*hmrpc.ScopeMissingError` matches) is no longer retried, even when
  the fault it wraps is transient. The retrier repeated a classified tier
  refusal through its whole backoff.

## [0.2.4] - 2026-12-03

### Fixed

- `reliability`: a `-1` fault naming an unknown method is no longer
  retried. `(*Fault).Transient()` is new: it is `FaultCode.Transient()`
  except for the "unknown method" fault strings BidCos-RF and CUxD send
  under `-1` (golden corpus), which no repeat can change. The retrier
  used the code alone and spent its whole backoff on such a call.

## [0.2.3] - 2026-12-03

### Added

- `ccu`: `Cause` says why an interface left `Connected`, never got there
  or became `Failed` (registration failed, ping failed, PONGs missed,
  callback silence, dropped from the CCU's interface list, reconnect
  requested, recovery exhausted, and on openccu-lite stream closed and
  interface down). `StateChanged`, `ConnectionLost` and `RecoveryStarted`
  carry it next to `Reason`, with the error behind it as `Err`.
- `ccu`: `Config.CallbackObserver`, a `receiver.Observer` set on every
  callback route the connection registers.
- `ccu`: `PongReceived` reports the PONG that answers the connection's
  keep-alive ping, with the round-trip time and the misses before it.
- `ccu`: `Connection.CallStats(name)` returns the counters of an
  interface's reliability layer; `RetryExhausted` reports a call that
  failed on its last allowed attempt.
- `reliability`: `WithExhaustedHook` and `ExhaustedHook`.

### Changed

- `ccu`: a negative `Supervision.CheckInterval` turns supervision off (no
  ping, no PONG or freshness check, no interface list probe). It panicked
  before. A negative value of a policy field that cannot be switched off is
  refused by `New` with `ErrInvalidConfig`.
- `ccu`: when the reply to `init` is lost after the request went out and a
  callback under the interface's id has arrived since, the registration
  counts as made instead of starting recovery.

## [0.2.2] - 2026-12-03

### Changed

- `jsonrpc`: the method catalogue carries `Effect` and `ResendSafe` per
  method, judged on each method's script in OpenCCU-Base at the
  catalogue's revision; `internal/gen/jsonrpcmethods/effects.json` names
  the deciding line. `Client.Call` sends a call once more after a lost
  reply when the catalogue marks it resend-safe (every read, and a write
  that sets an absolute state), without `RepeatAfterLostReply`. Program
  runs, value writes, creations, deletions, session calls and
  `ReGa.runScript` stay single. The generator refuses a method table and
  an effects file that disagree in revision or methods.

### Added

- Tests pin the `@` delimiters of the backup download's session id,
  exact member-name matching in `value.Struct.Get`, and an empty member
  name written as an empty element.

## [0.2.1] - 2026-12-03

### Changed

- `ScopeMissingError` and `ErrScopeMissing` live in the root package
  (`hmrpc.ScopeMissingError`, `hmrpc.ErrScopeMissing`); `occulited` keeps
  both names as aliases. A consumer can now match a missing token scope
  without importing a transport. The message no longer starts with
  `occulited: `.

### Added

- `callback`: a test pins that the leniently read methods deliver a call
  whose interface id has the wrong kind, with the id empty, instead of
  answering a fault.

## [0.2.0] - 2026-12-03

### Added

- `ccu.Connection` connects an openccu-lite box (`SystemLite`,
  `Config.Lite`). It reads the box's event stream instead of registering:
  the first hello runs `BeforeRegister`, interface messages and a closed
  stream move the interface states, each connect runs the device inventory
  exchange an interface process runs after `init`, and every reconnect,
  resync and interface restart runs `AfterReconnect`. Stream values are typed from
  the parameter's VALUES description, read once per channel through the
  proxy (`Lite.TypeValue` replaces it); new devices are described through
  the proxy before `NewDevices`; firmware messages reach a
  `FirmwareStateHandler`. `make lite-live` runs it against a test box.

- `ccu.Connection` connects CUxD and Homegear. An interface whose URL has
  the scheme `xmlrpc_bin://` (the CCU's own notation in its interface
  list) is called over BIN-RPC, announced the receiver's BIN-RPC callback
  URL and routed by its interface id; `DefaultURL` gives CUxD
  `xmlrpc_bin://<host>:8701`. `SystemHomegear` registers, supervises and
  recovers as on a CCU without the readiness gate, JSON-RPC and ReGa;
  `DefaultHomegearURL` gives port 2001, or 2002 with TLS. Two interfaces
  with the same endpoint are refused. CUxD and Homegear
  both answer `ping` with the PONG the supervision counts (measured).
  `make ccu-live` adds a CUxD run, `make homegear-live` a Homegear run.

- Package `ccu`: `ccu.Connection`, a supervised connection to one CCU. It
  waits for `/ise/checkrega.cgi` to answer `OK`, runs the consumer's
  `Hooks.BeforeRegister`, and registers every XML-RPC interface process
  (`deinit`, then `init` with the receiver's `/RPC2/<name>` URL). It then
  pings each interface with its own id and counts only the PONG carrying
  it, notices a dropped registration (missed PONGs with no other callback),
  a silent process, a failing ping and an interface the CCU no longer lists,
  and recovers it in stages (readiness, probe, cooldown, register,
  `Hooks.AfterReconnect`) with exponential backoff, a maximum number of
  attempts and a heartbeat retry after that. Calls through
  `Connection.Interface` run through `reliability` and fail at once with
  `ErrNotConnected` while the interface is not registered. Every step is
  reported to a `Watcher` as a typed event. `DefaultPolicy` carries
  openccu-loom's operating values. `make ccu-live` breaks a test CCU over
  SSH and asserts the recovery. See `docs/ccu.md`.

- Package `reliability`: a circuit breaker, a retrier, a priority-aware
  throttle and a coalescer for identical concurrent reads, composed around
  any `hmrpc.Caller` by `reliability.Wrap`. Only wire failures open the
  breaker; a fault answer does not. A lost reply is resent only for a
  method the catalogue marks `ResendSafe`; DUTY_CYCLE and
  TRANSMISSION_PENDING get fixed waits; reads (catalogue `EffectRead`) are
  coalesced. `DefaultPolicy` carries openccu-loom's operating values; per-call
  priority and address travel in the context (`WithCallOptions`). See
  `docs/reliability.md`.
- Package `receiver`: the callback listeners one process shares between
  all of its CCU connections. XML-RPC over HTTP is routed by the path
  `/RPC2/<name>`, BIN-RPC over TCP by the interface id of each call,
  every entry of a `system.multicall` on its own. Listeners bind a fixed
  port, a free port the system picks, or the first free port of a range,
  and report the effective port, which the callback URLs for `init`
  (`http://<host>:<port>/RPC2/<name>`, `xmlrpc_bin://<host>:<port>`)
  carry. A per-connection peer allow-list, a connection cap, request
  limits, a per-route observer called before dispatch, and a `Close` that
  returns once every goroutine has returned. Captured XML-RPC callbacks and
  CUxD's captured BIN-RPC batches are replayed through it.
  `docs/receiver.md` describes it; `MIGRATION.md` maps openccu-loom's
  `rpcserver` onto it.
- Package `rega`: runs ReGa scripts through the CCU's `/tclrega.exe`
  endpoint (port 8181, TLS 48181) with HTTP Basic credentials and no
  JSON-RPC session. `Run` returns the output and every top-level variable,
  and tells a script ReGa could not parse (`ErrSyntax`) and a script that
  stopped at a runtime error (`ErrAborted`) from one that ran through. The
  endpoint answers all three with HTTP 200; `Run` appends a completion
  marker to tell them apart. Nine captured runs pin the answer format.
- Golden captures of `system.listMethods` over the TLS ports (42001, 42010,
  49292, 41999) and of ReGaHss's own XML-RPC port 1999, with
  `hmrpc-capture -only tls,rega`. The TLS ports serve the same methods as
  the plain ones. ReGaHss serves the callback interface; how its method
  list differs from package `callback` is pinned and documented.
- `hmrpc.ReGa`, the protocol of a `rega` run in a call's `Context`.
- Package `proc`: a typed client for the methods of the interface
  processes on top of `hmrpc.Caller`, over XML-RPC and BIN-RPC. One method
  per catalogue method with an open-source argument list (`Init`, `Ping`,
  `ListDevices`, `GetParamsetDescription`, `PutParamset`, `SetValue` with
  optional `rx_mode`, `GetLinks`, `ReportValueUsage`, …), typed
  `DeviceDescription`, `ParamsetDescription`, `Link`, `LinkInfo`,
  `BidcosInterface` and `ServiceMessage` that keep the original in `Raw`, and
  decoding of the kind variants the golden corpus shows between processes;
  `docs/proc.md` lists methods, sources and tolerances.
- BIN-RPC carries `value.DateTime` (tag 0x005, seconds since the Unix epoch,
  decoded in UTC) and `value.Base64` (tag 0x006, raw bytes) in both
  directions, as the firmware's libXmlRpc writes them. Until now both were
  refused with `ErrUnsupported`; a date-time before 1970 or after
  2106-02-07 still is. Verified against rfd on a test CCU, which returned
  both from its volatile metadata store. rfd moves a stored date-time by
  the CCU's UTC offset (12:00 UTC came back as 11:00 UTC on
  Europe/Berlin); `docs/binrpc.md` records it.

- Golden captures of both callback directions from a CCU set aside for
  testing: what BidCoS-RF, HmIP-RF, VirtualDevices and CUxD sent to a client
  registered with `init`, over XML-RPC and BIN-RPC, and calls to CUxD over
  BIN-RPC. The corpus has 168 exchanges. The callbacks replay through
  `xmlrpc.Server`, `binrpc.Server` and `callback.NewMux` byte for byte, and
  the BIN-RPC codec reproduces every captured CUxD message.
- `cmd/hmrpc-capture -only callback`: registers local XML-RPC and BIN-RPC
  receivers with `init`, records the callbacks, asks for a PONG with
  `ping`, and deregisters again.
- Golden captures of the value events CUxD sends when its virtual test
  devices (a switch, a dimmer and a blind actuator) are switched and set
  back, and `hmrpc-capture -only callback,cuxdwrite`, which makes those
  writes. The writes are limited to the channels the tool names and always
  end at off or 0.

## [0.1.0] - 2026-12-03

### Added

- Root package `hmrpc`: the error model (sentinels including `ErrReplyLost`
  and `ErrMalformed`, `Fault` with the catalogue's `FaultCode`s and
  `FaultCode.Transient`, `ContextError` with the call's `Context`), `Redact`
  for log-safe messages, and the `Observer` hook for metrics and tracing.
- Package `value`: the protocol-neutral value model of XML-RPC and BIN-RPC
  (a closed set of types, ordered structs), typed extractors, `Field`, and
  `Of` / `Go` to convert from and to plain Go data.
- `docs/errors.md`: every sentinel and fault code.
- Repository set up: module `sukramj.dev/go-hmrpc`, MIT licence, CI (lint,
  test matrix with `-race`, fuzz smoke, per-package coverage gate,
  govulncheck, CodeQL), release-on-tag, Dependabot, pre-commit hook.
- Repository guards in `internal/guards`: comment hygiene, closed-firmware
  citations in comments and Markdown, resolvable Markdown links and
  references.
- Developer documentation: architecture, provenance rule, test strategy.
- Package `xmlrpc`: XML-RPC as the Homematic interface processes speak it.
  It has a codec (ISO-8859-1 on the wire; ISO-8859-1 and UTF-8 accepted),
  a `Client` for calls into HmIP-RF, BidCos-RF, BidCos-Wired and
  VirtualDevices, and a `Server` for the callbacks a CCU sends back.
- Package `binrpc`: the BIN-RPC codec, client and server. CUxD speaks
  BIN-RPC, and interface processes use it for callbacks registered with an
  `xmlrpc_bin://` URL.
- Package `jsonrpc`: a client for the CCU WebUI's JSON-RPC API.
  - It manages the session: login, renewal, re-login when the session goes
    stale, logout of an abandoned session, and back-off after a rejected
    login.
  - `Methods` lists the CCU's full method table; `Client.Call` reaches any
    of those methods, and the common namespaces also have typed methods.
  - `RunScript` and `RunScriptJSON` run any ReGa script.
- Package `callback`: the `Handler` for the methods a CCU calls on a client
  registered with `init`. `NewMux` lets the XML-RPC or BIN-RPC server
  serve it.
- Package `occulited`: the client for an openccu-lite box's HTTP API.
  - It covers the XML-RPC proxy for each interface, the event and metadata
    streams, the metadata and system APIs, and client pairing with its
    six-digit code.
- Protocol references in `docs/`: `xmlrpc.md`, `binrpc.md`, `jsonrpc.md`,
  `callback.md`, `occulited.md` and the generated `methods.md`.
  `MIGRATION.md` maps openccu-loom's transports and callback server onto
  this module.
- Package `hmrpctest`: the embedded golden corpus, 87 exchanges captured
  from a live CCU (BidCoS-RF, HmIP-RF and VirtualDevices over
  XML-RPC, the JSON-RPC API, and an openccu-lite box's HTTP API and XML-RPC
  proxy). All of them are reads except one
  `setValue` on and off on a switch channel sanctioned for live tests.
  Identifying strings are pseudonymised without changing byte length or
  character classes.
- `hmrpctest.Check` and `hmrpctest.Conformance`: read-only checks of the interface-process
  contract against any `hmrpc.Caller`. It runs against
  `hmrpctest.NewFixtureServer`, which replays the captured answers and
  refuses any request it has no capture for, and with
  `make conformance-live` against a live CCU.
- `cmd/hmrpc-capture`: the tool that writes that corpus. It sends only
  methods from a read allowlist, plus, on request, that single guarded
  write, which always ends with an explicit off. It refuses to write a
  fixture in which an original survives.
- The XML-RPC / BIN-RPC method catalogue: `hmrpc.Methods`, `LookupMethod`
  and `MethodInfo` record, for every method of BidCos-RF, BidCos-Wired,
  HmIP-RF and VirtualDevices, which processes serve it, its effect, whether
  it is safe to resend after a lost reply, whether Homegear documents it,
  and the arguments of the open implementation, cited as `path:line` in
  OpenCCU-Base. Generated by `internal/gen/xmlrpcmethods`, which refuses
  to run when the source table and the captured `system.listMethods`
  answers disagree; `docs/methods.md` is the reference page.
- `hmrpc.MulticallFlat`: reads `system.multicall` answers in the form the
  HmIP-RF and VirtualDevices processes send, with bare results.

### Fixed

- The JSON-RPC and XML-RPC clients use a transport of their own instead of
  `http.DefaultTransport`, as the openccu-lite client already did. Any
  `CloseIdleConnections` on the shared transport elsewhere in the process
  (`httptest.Server.Close` calls it) could cut an in-flight call, which
  then failed as a lost reply.

- Captured channel addresses keep their channel number and their device's
  pseudonym; before, each channel address was pseudonymised as a whole,
  which scrambled the number and cut the tie to its device.

- `system.multicall` is sent with each `methodName` untyped. The HmIP-RF
  and VirtualDevices processes never answer a batch whose method names are
  typed `<string>` values.
