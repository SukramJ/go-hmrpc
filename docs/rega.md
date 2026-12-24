# ReGa scripts over /tclrega.exe

Package `rega` runs ReGa scripts through the CCU's `/tclrega.exe` endpoint:
port 8181, or 48181 with TLS. It needs no JSON-RPC session, only HTTP Basic
credentials where the CCU enforces authentication. `jsonrpc.Client.RunScript`
is the other way to run a script ([jsonrpc.md](./jsonrpc.md)); it needs a
session and returns the output alone.

## API

| Item | Purpose |
| --- | --- |
| `NewClient(rawURL, ...Option)` | client for `http://ccu:8181` or `https://ccu:48181`; an empty path becomes `/tclrega.exe`; safe for concurrent use |
| `Client.Run(ctx, script)` | runs one script; returns `*Result` with `Output` and `Vars`, or `ErrSyntax` / `ErrAborted` |
| `WithHTTPClient`, `WithBasicAuth`, `WithObserver`, `WithResponseLimit` | options; defaults `DefaultTimeout` (60 s) and `DefaultResponseLimit` (16 MiB) |
| `Parse(raw)` | splits an answer into output and variables, without running anything |
| `ErrSyntax`, `ErrAborted` | the script was not parsed; the script stopped before its end |

## How a run is judged

Once the credentials are accepted the endpoint answers HTTP 200 whatever the script does, so `Run` appends
`\n;\nboolean hmrpc_done_<16 hex> = true;` to the script, with a fresh
name per run, and reads the marker back from the trailer:

| Marker in the trailer | Meaning | `Run` returns |
| --- | --- | --- |
| absent | ReGa did not parse the script; nothing ran | `ErrSyntax`, empty `Result` |
| `false` | the script stopped at a runtime error; a boolean declared after that point keeps its default | `ErrAborted` and the partial `Result` |
| `true` | the script ran through | the `Result` |

The newline ends a trailing `!` comment, and the lone `;` ends a last
statement written without one; both are captured as running through.

## Wire facts

All captured from a test CCU; the exchanges are in
`hmrpctest/golden/rega/ReGaHss/` and replayed by
`TestGoldenRunsDecodeAsTheCCUAnswered` in `rega/golden_test.go`.

| Fact | Witness |
| --- | --- |
| The request body is the script in ISO-8859-1. The answer is `text/xml; charset=iso-8859-1`: what the script wrote, then a trailer `<xml><exec>/tclrega.exe</exec><sessionId></sessionId><httpUserAgent>User-Agent: …</httpUserAgent>` followed by one element per top-level variable and `</xml>`. | `run_arith`, `run_latin1` |
| `WriteLine` ends a line with `\r\n`. | `run_arith` |
| Variable values are text: `5`, `abc`, `true`, `1.500000` for a real. They are XML-escaped (`&lt;a&amp;b&gt;`); `Parse` unescapes them. | `run_types`, `run_escape` |
| A script may write text that looks like the trailer; the endpoint's own trailer is the last one in the answer. | `run_escape` |
| A script ReGa cannot parse yields the trailer alone: no output, no variables. | `run_syntax_error` |
| At a runtime error (a method called on a missing object) the script stops: lines after it are not written, and an untyped variable reads `null`, a boolean `false`. | `run_runtime_error` |
| A CCU with authentication enabled answers a run without credentials with HTTP 401. A test CCU with authentication disabled accepted wrong credentials. | measured by hand on two CCUs; no fixture, since the corpus holds no credentials |
