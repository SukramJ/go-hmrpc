# Security policy

## Supported versions

Only the latest release of `sukramj.dev/go-hmrpc` receives fixes. The module
is v0.x: consumers pin an exact version.

## Reporting a vulnerability

Report it privately through GitHub's private vulnerability reporting:
<https://github.com/SukramJ/go-hmrpc/security/advisories/new>.
Do not open a public issue. Include the version, the package (`receiver`,
`xmlrpc`, `binrpc`, `jsonrpc`, `occulited`, …), and the bytes or steps that
reproduce it. Remove passwords, tokens, serial numbers and addresses of your
own system first.

## Scope

In scope: anything a peer that reaches the callback listeners, a web page in
a user's browser, or the CCU or openccu-lite box a client talks to can do to
a process using this module — a crash, a hang, unbounded memory or CPU, a
callback admitted past the configured allow-list, a credential sent to
another system or written to a log, or outside text that changes a ReGa
script. The capture tool `cmd/hmrpc-capture` and the workflows of this
repository are in scope too.

Out of scope: the consuming program's own code and configuration. The
callback protocols carry no authentication: who may call is
`receiver.Config.PeerAllowlist`, and without one every peer may. A plain HTTP
connection can be read and changed on its path, and
`occulited.Config.InsecureSkipVerify` turns certificate checks off on
request.
