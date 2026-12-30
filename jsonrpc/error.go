// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc

import (
	"encoding/json"
	"errors"
	"fmt"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/internal/clip"
)

// Params are the named parameters of a call. Values are encoded with
// encoding/json.
type Params = map[string]any

// The error codes of the API dispatcher (OpenCCU-Base
// www/api/homematic.cgi). The request parser answers a request it cannot read
// with 100, 102 or 103 (www/api/eq3/jsonrpc.tcl:24-35), and a method's own
// script may raise further codes.
const (
	// CodeInternalError: a script failed while serving the call, the
	// method's own as a rule (homematic.cgi:155). A call without a session
	// parameter to a method that needs a level ends here as well (:108-110).
	CodeInternalError = 200
	// CodeAccessDenied: the session is stale or below the method's level
	// (homematic.cgi:115).
	CodeAccessDenied = 400
	// CodeMethodNotFound: the method table has no such method
	// (homematic.cgi:94).
	CodeMethodNotFound = 401
	// CodeMissingArgument: a declared argument was not sent
	// (homematic.cgi:129).
	CodeMissingArgument = 402
)

// Error is an error object the JSON-RPC API answered with. The fields hold it as
// received, whatever its length.
type Error struct {
	Code    int
	Message string
	Data    string
}

// Error implements error. It shortens a Message or Data above 512 bytes.
func (e *Error) Error() string {
	if e.Data != "" {
		return fmt.Sprintf("json-rpc error %d: %s (%s)", e.Code, clip.Message(e.Message), clip.Message(e.Data))
	}
	return fmt.Sprintf("json-rpc error %d: %s", e.Code, clip.Message(e.Message))
}

// decodeCause returns err, an error of encoding/json, with the value it repeats
// shortened: a number that does not fit its Go type is quoted in full.
func decodeCause(err error) error {
	te, ok := errors.AsType[*json.UnmarshalTypeError](err)
	if !ok {
		return err
	}
	short := *te
	short.Value = clip.Name(te.Value)
	return &short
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
