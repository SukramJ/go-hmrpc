// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpc

import "errors"

// ErrScopeMissing matches every [*ScopeMissingError] under [errors.Is].
var ErrScopeMissing = errors.New("credential scope missing")

// ScopeMissingError reports that a token-authenticated system (an
// openccu-lite box) refused an operation because the credential lacks the
// scope it needs. The system is up and the request was well formed; only a
// credential with the scope can change the answer, so a caller does not
// retry.
//
// It lives in the root package, next to the other sentinels, so that a
// consumer can name it without importing a transport.
type ScopeMissingError struct {
	// Scope is the scope the system named ("rpc:operate", "power", …).
	Scope string
	// Operation is what was refused (an RPC method or an endpoint), for logs.
	Operation string
}

// Error implements error.
func (e *ScopeMissingError) Error() string {
	if e.Operation == "" {
		return "credential lacks scope " + e.Scope
	}
	return e.Operation + ": credential lacks scope " + e.Scope
}

// Is makes every ScopeMissingError match [ErrScopeMissing] and
// [ErrPermissionDenied]: a missing scope is a privilege mismatch, so a
// caller that already treats a permission denial as final treats this one
// the same way.
func (e *ScopeMissingError) Is(target error) bool {
	return target == ErrScopeMissing || target == ErrPermissionDenied
}
