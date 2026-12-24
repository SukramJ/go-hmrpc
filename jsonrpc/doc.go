// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package jsonrpc is a client for the CCU WebUI's JSON-RPC API
// (/api/homematic.cgi), the interface the WebUI itself uses for the ReGa
// object model: rooms, functions, programs, system variables, device names,
// and ReGa scripts.
//
// The [Client] keeps a WebUI session: it logs in with Session.login, renews
// it before a call when it is older than 90 s, logs in again when the CCU reports the
// session stale, hands a session it abandons back to the CCU (whose session
// pool is small and shared with the WebUI), and backs off after rejected
// logins. A call carries the session as the _session_id_ parameter.
//
// [Methods] lists every method the CCU's method table declares, with its
// access level and argument names; [Client.Call] reaches any of them. The
// typed methods cover the namespaces in daily use, and [Client.RunScript]
// runs a ReGa script with safe parameter substitution ([Substitute]).
//
// The error of a request carries an [hmrpc.ContextError] and, except for an
// answer that does not decode, wraps a sentinel of package hmrpc; an error object of the API arrives as an [*Error].
package jsonrpc
