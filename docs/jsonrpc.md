# JSON-RPC

Package `jsonrpc` is a client for the CCU WebUI's JSON-RPC API
(`/api/homematic.cgi`), the interface the WebUI itself uses for the ReGa
object model: rooms, functions, programs, system variables, device names and
ReGa scripts.

The `Client` keeps a WebUI session: it logs in with `Session.login`, renews
the session before a call when it is older than 90 s, logs in again when the CCU reports the
session stale, hands a session it abandons back to the CCU, and backs off
after rejected logins. After a lost reply it sends a call once more when
the catalogue marks the method resend-safe: every read, and a write that
sets an absolute state, each judged on the method's script in OpenCCU-Base
(`internal/gen/jsonrpcmethods/effects.json`, with the deciding line per
method). `RepeatAfterLostReply` adds a call the catalogue cannot judge,
such as a reading `ReGa.runScript`. The package does not build TLS (it takes an `*http.Client`), and carries no ReGa script
library: it runs a script the caller supplies.

## API

| Item | Purpose |
| --- | --- |
| `NewClient(endpoint, ...Option)` | client for `http://ccu/api/homematic.cgi`; safe for concurrent use |
| `WithCredentials`, `WithHTTPClient`, `WithHost`, `WithLogger`, `WithMaxConcurrent`, `WithObserver`, `WithResponseLimit` | options; defaults `DefaultTimeout` (30 s), `DefaultMaxConcurrent` (3), `DefaultResponseLimit` (128 MiB) |
| `Client.Call(ctx, method, params, out, ...CallOption)` | any method of the method table; injects `_session_id_`, decodes the result into `out` |
| `RepeatAfterLostReply()` | marks one call as safe to send once more after `hmrpc.ErrReplyLost` |
| `LimitResponse(n)` | bounds the response body of one call to `n` bytes, in place of the client's limit |
| `Login`, `Renew`, `EnsureSession`, `Logout`, `SessionID`, `IsActivated` | the session ladder; `EnsureSession` is the one a caller reaches for. A login that has begun is finished although the caller leaves, so that its session is used and not lost in the CCU's small pool |
| `Client.Close(ctx)` | hands the session back; later calls fail with `ErrClosed` instead of logging in again |
| `RunScript`, `RunScriptJSON`, `Substitute`, `EscapeString`, `SanitizeJSON` | ReGa scripts with safe `##NAME##` substitution |
| typed methods (`GetDeviceDetails`, `GetAllRoomsRaw`, `GetAllFunctionsRaw`, `GetAllPrograms`, `GetAllSystemVariables`, `SetValue`, `PutParamset`, `SetLinkInfo`, …) | the namespaces in daily use; each doc names its wire method |
| `DownloadBackup` | `GET /config/cp_security.cgi?sid=@<session>@&action=create_backup`; the archive is read into memory without a limit; an empty answer, an HTML page and the CGI's own error text are errors |
| `DownloadBackupTo` | the same, written to an `io.Writer` as it arrives; an error of the writer ends the download |
| `Methods()`, `Lookup(name)`, `CatalogueRevision()` | the CCU's method table (`www/api/methods.conf`): access level, session flag, declared arguments |
| `CheckSupportedMethods`, `IsMethodSupported` | `system.listMethods`, cached once the CCU has answered |

## Wire facts

| Fact | Witness |
| --- | --- |
| A request is `{"jsonrpc":"1.1","method":…,"params":{…},"id":0}`; the session travels as the `_session_id_` parameter. `Session.login` answers the session id as its result. | `hmrpctest/golden/jsonrpc/api/Session.login.request`, `Session.login.response`, `ReGa.runScript.request`; `TestGoldenSessionReplays` in `jsonrpc/golden_test.go` replays the captured session byte for byte |
| The dispatcher answers with code 200 (a script failed, the method's own as a rule), 400 (session stale, or below the method's level), 401 (no such method), 402 (a declared argument was not sent). A call without a session parameter to a method that needs a level ends in 200. The request parser answers 100, 102 or 103 for a request it cannot read. | OpenCCU-Base `www/api/homematic.cgi:155`, `:115`, `:94`, `:129`, `:108-110`; `www/api/eq3/jsonrpc.tcl:24-35` |
| 401 and 402 as a live CCU sends them: `"method not found (system.notAMethod)"` and `"missing argument (address)"`, over HTTP 200. | `hmrpctest/golden/jsonrpc/api/error_method_not_found.response`, `error_missing_argument.response` |
| An expired session is reported as HTTP 200 with error 400 "access denied", not as an HTTP auth status. The client logs in again and retries once; a 400 that persists after a fresh login is a privilege mismatch. Codes -32001 and -32002 are treated the same way, for a backend that does not use the CCU's 400. | `jsonrpc.Client.Call`, `jsonRPCAuthRequiredCode` and `jsonRPCSessionExpiredCode` in package jsonrpc |
| A typed wrapper must send every argument the method table declares, or the CCU refuses the call with 402. | `TestTypedMethodsSendEveryDeclaredArgument` in package jsonrpc |
| `Interface.setLinkInfo` declares `sender` / `receiver`, `Interface.getLinkInfo` declares `senderAddress` / `receiverAddress`. | OpenCCU-Base `www/api/methods.conf:351-356`, `:129-134` |
| `Session.renew` extends the session in place and answers the literal `true`; it does not mint a new id. A session the CCU no longer holds is refused with 400. | OpenCCU-Base `www/api/methods/session/renew.tcl:14-19`, `www/api/methods.conf:818-823` |
| The captured answers are valid UTF-8, non-ASCII names included. A body that is not valid UTF-8 is read as ISO-8859-1; no capture holds one. | `hmrpctest/golden/jsonrpc/api/`; `jsonrpc/client_charset_test.go` |
| `ReGa.runScript` is one method for reading and writing scripts, so nothing about it is safe to resend by default. A script the CCU cannot parse yields empty output rather than an error. | `jsonrpc.Client.RunScript` |
| The backup CGI takes the session id wrapped in `@…@`. | OpenCCU-Base `www/tcl/eq3_old/session.tcl:312`, `:339`, `www/config/cp_security.cgi:1027`, `www/config/backup.tcl:24-56` |

## Sessions of a killed process

The session id lives in memory only. A process that is killed leaves its
session open until the CCU drops it as idle: after 300 s by default, settable
from 180 to 600 s (OpenCCU `buildroot-external/overlay/base/etc/rega.conf:77`;
OpenCCU-Base `www/config/cp_security.cgi:917`). Restarts that follow each
other faster add up, and a full pool refuses everyone, the WebUI included. A
host that is restarted automatically needs a pause between two starts.

## Errors

The error of a request is a `*hmrpc.ContextError` with protocol
`hmrpc.JSONRPC`, the method and the host; a refused argument, or a `ctx` that
ended before the request, is returned without one. An error object of the API arrives as `*jsonrpc.Error`
(`Code`, `Message`, `Data`).

| Condition | Error |
| --- | --- |
| error object -32603 | `*Error`, matches `ErrInternalBackendException` |
| error object 400 after the one re-login | `*Error`, matches `ErrPermissionDenied` and `ErrClientException` |
| any other error object (401, 402, 200, …) | `*Error`, matches `ErrClientException` |
| HTTP 401 or 403 (after the one re-login when credentials are set) | `ErrAuthFailure` |
| login inside the back-off window after a rejected login (by the CCU, or with HTTP 401 or 403) | `ErrAuthFailure`, without a request |
| HTTP 5xx | `ErrInternalBackendException` |
| other non-200 status (a redirect among them, which is not followed), response above the limit | `ErrClientException` |
| transport failure before the request was written | `ErrNoConnection` |
| transport failure after it | `ErrReplyLost`; resent once when `Lookup(method).ResendSafe` or with `RepeatAfterLostReply` |
| script parameter missing or carrying a control character | `ErrScriptParam`, nothing sent |
| script parameter with a character outside ISO-8859-1 | `ErrScriptParam`, matches `ErrUnencodableString`, nothing sent |
| `SetSystemVariable` with a string value | `ErrUnsupported` |

## Example

```go
c, err := jsonrpc.NewClient("https://ccu/api/homematic.cgi",
	jsonrpc.WithCredentials(user, pass),
	jsonrpc.WithHTTPClient(hc))
if err != nil {
	return err
}
defer c.Logout(context.WithoutCancel(ctx))

rooms, err := c.GetAllRoomsRaw(ctx)

script, err := jsonrpc.Substitute(`Write(dom.GetObject("##NAME##").Value());`,
	map[string]string{"NAME": name}, nil)
if err != nil {
	return err
}
out, err := c.RunScript(ctx, script)
if errors.Is(err, hmrpc.ErrPermissionDenied) {
	// the account's level is too low for ReGa.runScript
}
```
