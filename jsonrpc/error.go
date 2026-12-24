// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc

import (
	"errors"
	"fmt"

	hmrpc "sukramj.dev/go-hmrpc"
)

// Params are the named parameters of a call. Values are encoded with
// encoding/json.
type Params = map[string]any

// The error codes the API dispatcher answers with before a method runs
// (OpenCCU-Base www/api/homematic.cgi). A method's own script may raise
// further codes.
const (
	// CodeInternalError: the method's script failed (homematic.cgi:155).
	CodeInternalError = 200
	// CodeAccessDenied: the session is missing, stale, or below the
	// method's level (homematic.cgi:115).
	CodeAccessDenied = 400
	// CodeMethodNotFound: the method table has no such method
	// (homematic.cgi:94).
	CodeMethodNotFound = 401
	// CodeMissingArgument: a declared argument was not sent
	// (homematic.cgi:129).
	CodeMissingArgument = 402
)

// Error is an error object the JSON-RPC API answered with.
type Error struct {
	Code    int
	Message string
	Data    string
}

// Error implements error.
func (e *Error) Error() string {
	if e.Data != "" {
		return fmt.Sprintf("json-rpc error %d: %s (%s)", e.Code, e.Message, e.Data)
	}
	return fmt.Sprintf("json-rpc error %d: %s", e.Code, e.Message)
}

// Is maps -32603 to [hmrpc.ErrInternalBackendException] and everything else
// to [hmrpc.ErrClientException]. Code 400, the CCU's "access denied" for a
// session whose privilege level is too low, also matches
// [hmrpc.ErrPermissionDenied], so a caller can single it out while code
// that only knows the client/backend split still classifies it.
func (e *Error) Is(target error) bool {
	switch e.Code {
	case -32603:
		return errors.Is(target, hmrpc.ErrInternalBackendException)
	case CodeAccessDenied:
		return errors.Is(target, hmrpc.ErrPermissionDenied) || errors.Is(target, hmrpc.ErrClientException)
	default:
		return errors.Is(target, hmrpc.ErrClientException)
	}
}
