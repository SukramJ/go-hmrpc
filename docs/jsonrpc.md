# JSON-RPC

Package `jsonrpc` is a client for the CCU WebUI's JSON-RPC API
(`/api/homematic.cgi`), the interface the WebUI itself uses for the ReGa
object model: rooms, functions, programs, system variables, device names and
ReGa scripts.

The `Client` keeps a WebUI session: it logs in with `Session.login`, renews
the session before it idles out, logs in again when the CCU reports the
session stale, hands a session it abandons back to the CCU, and backs off
after rejected logins. The package does not decide which calls may be
repeated after a lost reply (the caller passes `RepeatAfterLostReply`), does
not build TLS (it takes an `*http.Client`), and carries no ReGa script
library: it runs a script the caller supplies.

## API

| Item | Purpose |
| --- | --- |
| `NewClient(endpoint, ...Option)` | client for `http://ccu/api/homematic.cgi`; safe for concurrent use |
| `WithCredentials`, `WithHTTPClient`, `WithHost`, `WithLogger`, `WithMaxConcurrent`, `WithObserver`, `WithResponseLimit` | options; defaults `DefaultTimeout` (30 s), `DefaultMaxConcurrent` (3), `DefaultResponseLimit` (128 MiB) |
| `Client.Call(ctx, method, params, out, ...CallOption)` | any method of the method table; injects `_session_id_`, decodes the result into `out` |
| `RepeatAfterLostReply()` | marks one call as safe to send once more after `hmrpc.ErrReplyLost` |
| `Login`, `Renew`, `EnsureSession`, `Logout`, `SessionID`, `IsActivated` | the session ladder; `EnsureSession` is the one a caller reaches for |
| `RunScript`, `RunScriptJSON`, `Substitute`, `EscapeString`, `SanitizeJSON` | ReGa scripts with safe `##NAME##` substitution |
| typed methods (`GetDeviceDetails`, `GetAllRoomsRaw`, `GetAllFunctionsRaw`, `GetAllPrograms`, `GetAllSystemVariables`, `SetValue`, `PutParamset`, `SetLinkInfo`, …) | the namespaces in daily use; each doc names its wire method |
| `DownloadBackup` | `GET /config/cp_security.cgi?sid=@<session>@&action=create_backup` |
| `Methods()`, `Lookup(name)`, `CatalogueRevision()` | the CCU's method table (`www/api/methods.conf`): access level, session flag, declared arguments |
| `CheckSupportedMethods`, `IsMethodSupported` | `system.listMethods`, cached |

## Wire facts

| Fact | Witness |
| --- | --- |
| A request is `{"jsonrpc":"1.1","method":…,"params":{…},"id":0}`; the session travels as the `_session_id_` parameter. `Session.login` answers the session id as its result. | `hmrpctest/golden/jsonrpc/api/Session.login.request`, `Session.login.response`, `ReGa.runScript.request`; `TestGoldenSessionReplays` in `jsonrpc/golden_test.go` replays the captured session byte for byte |
| The dispatcher answers before a method runs with code 200 (the method's script failed), 400 (session missing, stale, or below the method's level), 401 (no such method), 402 (a declared argument was not sent). | OpenCCU-Base `www/api/homematic.cgi:155`, `:115`, `:94`, `:129`; cited in `jsonrpc/error.go:17-32` |
| 401 and 402 as a live CCU sends them: `"method not found (system.notAMethod)"` and `"missing argument (address)"`, over HTTP 200. | `hmrpctest/golden/jsonrpc/api/error_method_not_found.response`, `error_missing_argument.response` |
| An expired session is reported as HTTP 200 with error 400 "access denied", not as an HTTP auth status. The client logs in again and retries once; a 400 that persists after a fresh login is a privilege mismatch. Codes -32001 and -32002, which some backends (CCU simulators among them) use instead, are treated the same way. | `jsonrpc/client.go:251-258`, `:122-132` |
| A typed wrapper must send every argument the method table declares, or the CCU refuses the call with 402. | `jsonrpc/catalogue_guard_test.go:130-133` (`TestTypedMethodsSendEveryDeclaredArgument`) |
| `Interface.setLinkInfo` declares `sender` / `receiver`, `Interface.getLinkInfo` declares `senderAddress` / `receiverAddress`. | OpenCCU-Base `www/api/methods.conf`; cited in `jsonrpc/methods.go:71-80` |
| `Session.renew` extends the session in place and answers the literal `true`; it does not mint a new id. | WebUI `www/api/methods/session/renew.tcl`; cited in `jsonrpc/client.go:565-572` |
| Some methods (`Program.getAll`, system variable names) answer an ISO-8859-1 body despite JSON's UTF-8 requirement; a body that is not valid UTF-8 is transcoded from ISO-8859-1. | `jsonrpc/client.go:359-366`; `jsonrpc/client_charset_test.go` |
| `ReGa.runScript` is one method for reading and writing scripts, so nothing about it is safe to resend by default. A script the CCU cannot parse yields empty output rather than an error. | `jsonrpc/rega.go:25-30` |
| The backup CGI takes the session id wrapped in `@…@`. | OpenCCU-Base `www/tcl/eq3_old/session.tcl` (`session_urlsid`), `www/config/cp_security.cgi`, `www/config/backup.tcl`; cited in the `Client.DownloadBackup` doc |

## Errors

Every error is a `*hmrpc.ContextError` with protocol `hmrpc.JSONRPC`, the
method and the host. An error object of the API arrives as `*jsonrpc.Error`
(`Code`, `Message`, `Data`).

| Condition | Error |
| --- | --- |
| error object -32603 | `*Error`, matches `ErrInternalBackendException` |
| error object 400 after the one re-login | `*Error`, matches `ErrPermissionDenied` and `ErrClientException` |
| any other error object (401, 402, 200, …) | `*Error`, matches `ErrClientException` |
| HTTP 401 or 403 (after the one re-login when credentials are set) | `ErrAuthFailure` |
| login inside the back-off window after a rejected login | `ErrAuthFailure`, without a request |
| HTTP 5xx | `ErrInternalBackendException` |
| other non-200 status, response above the limit | `ErrClientException` |
| transport failure before the request was written | `ErrNoConnection` |
| transport failure after it | `ErrReplyLost`; resent once only with `RepeatAfterLostReply` |
| script parameter missing or carrying a control character | `ErrScriptParam`, nothing sent |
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
