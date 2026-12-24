// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package occulited is the wire client for an openccu-lite box: the HTTP
// API that occulited, the box's API service, serves behind the box's web
// server.
//
// On an openccu-lite box, occulited holds the callback subscription of
// every interface process it offers (it refuses a client's init) and gives
// a client one XML-RPC proxy per interface; what the processes report
// arrives on a server-sent event stream instead of a callback. Beside the RPC
// surface it serves a metadata API (names, rooms and functions, per-object
// metadata), the system API (health, status, updates, power, backup and
// restore, heating groups, service messages), client pairing, add-on
// notices and an open UPnP device description.
//
// The package knows the wire contract and nothing of a consumer's domain.
//
// # Surfaces
//
//   - [Client] carries the base URL, the API token and the TLS pin. Its
//     transport adds the bearer credential, sends a body with a
//     Content-Length on every request that may carry one (the web server
//     in front of occulited answers 411 otherwise) and turns the box's
//     own refusals into typed errors ([APIError]); [Client.HTTPClient]
//     hands that transport to an XML-RPC client for the proxy at
//     [Client.XMLRPCURL].
//   - [Client.Detect] classifies a base URL as an openccu-lite box, one
//     that is still starting, a CCU, or unknown.
//   - [Client.Events] reads the RPC event stream and [Client.MetaEvents]
//     the metadata change stream; both reconnect on their own with a
//     [Backoff] and deliver typed messages on a channel.
//   - [ClassifyFault] recognises the proxy's refusals that arrive as
//     XML-RPC faults over HTTP 200 (init, and a method beyond the
//     credential's tier).
//   - The metadata, system, pairing, notice, paramset and UPnP calls are
//     typed request/answer methods on [Client].
//
// # Errors
//
// An error of the HTTP exchange (transport, refusal, a body that does not
// decode) carries an [hmrpc.Context] with protocol [hmrpc.Occulited], the
// HTTP path as the method and the box's host. An error found before the
// request or in the decoded answer ([ErrPairingFingerprintMismatch],
// [ErrNoParamsetRoute], [*MajorError]) carries none. The box's refusals
// match the module's sentinels: a stopped or starting service matches
// [hmrpc.ErrNoConnection], 401 [hmrpc.ErrAuthFailure], a 403 naming a scope
// unwraps to [*ScopeMissingError] (which matches
// [hmrpc.ErrPermissionDenied]).
//
// # Typing
//
// Only the members whose type the contract states (or that a consumer
// branches on) are typed. A type with a Raw member keeps the whole answer
// there. A box that grows or reshapes a member the client does not read
// fails no call. Values of datapoints stay JSON as the
// stream sent them ([json.RawMessage]); a consumer types them from the
// paramset description.
//
// The fields of the message types follow one order: what a value identifies
// comes first, then its state, then the details, and optional or raw members
// last.
package occulited
