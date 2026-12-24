// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from aiohomematic, Copyright 2021-2026 SukramJ and Daniel Perna, MIT.

package hmrpc

import (
	"errors"
	"fmt"
)

// Sentinel errors every transport of the module returns, wrapped. Match
// them with errors.Is; the error chain also carries a [*ContextError] with
// the call's protocol, method, host and interface.
var (
	// ErrAuthFailure: the remote rejected the credentials, or the session
	// expired (HTTP 401 on XML-RPC, a failed or expired JSON-RPC session).
	ErrAuthFailure = errors.New("authentication failed")

	// ErrPermissionDenied: the request authenticated, but the account's
	// privilege level is too low for the method. The CCU's JSON-RPC API
	// reports it as error code 400. Distinct from [ErrAuthFailure]: logging
	// in again cannot help, the credentials are valid.
	ErrPermissionDenied = errors.New("permission denied")

	// ErrNoConnection: the transport failed. The remote could not be
	// reached (DNS, TCP, TLS), or the connection broke before a reply
	// arrived. A failure after the request was written carries
	// [ErrReplyLost] on top.
	ErrNoConnection = errors.New("no connection")

	// ErrReplyLost: the request was written and the connection then broke or
	// timed out before a complete reply arrived. Whether the remote executed
	// the call is unknown, so only a call that is safe to repeat may be sent
	// again; the method catalogue records which ones are. It wraps
	// [ErrNoConnection].
	ErrReplyLost = fmt.Errorf("reply lost: %w", ErrNoConnection)

	// ErrClientException: the remote answered, and the answer is an error
	// (an XML-RPC or BIN-RPC fault, a JSON-RPC error object, an HTTP status
	// the protocol does not expect). Every [*Fault] matches it.
	ErrClientException = errors.New("client exception")

	// ErrInternalBackendException: the remote reported an internal failure
	// of its own (HTTP 5xx, JSON-RPC -32603).
	ErrInternalBackendException = errors.New("internal backend exception")

	// ErrUnsupported: the remote does not offer the method, or the module
	// cannot carry the request in this protocol.
	ErrUnsupported = errors.New("operation not supported")

	// ErrUnencodableString: a string contains a character the wire cannot
	// carry. XML-RPC and BIN-RPC towards a CCU interface process are
	// ISO-8859-1; a character outside it would be stored corrupted, so the
	// encoder refuses it instead.
	ErrUnencodableString = errors.New("string contains a character the wire cannot carry (ISO-8859-1 only)")

	// ErrMalformed: the remote's answer violates the protocol (an XML-RPC
	// document that does not parse, a BIN-RPC frame with a bad header, a
	// JSON-RPC answer without result or error). Wraps [ErrClientException].
	ErrMalformed = fmt.Errorf("malformed reply: %w", ErrClientException)
)
