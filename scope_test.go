// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpc_test

import (
	"errors"
	"fmt"
	"testing"

	"sukramj.dev/go-hmrpc"
)

func TestScopeMissingError(t *testing.T) {
	cases := []struct {
		err  *hmrpc.ScopeMissingError
		want string
	}{
		{&hmrpc.ScopeMissingError{Scope: "power"}, "credential lacks scope power"},
		{&hmrpc.ScopeMissingError{Scope: "rpc:operate", Operation: "setValue"}, "setValue: credential lacks scope rpc:operate"},
	}
	for _, tc := range cases {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("Error() = %q, want %q", got, tc.want)
		}
		wrapped := fmt.Errorf("call: %w", tc.err)
		if !errors.Is(wrapped, hmrpc.ErrScopeMissing) {
			t.Errorf("%v does not match ErrScopeMissing", wrapped)
		}
		if !errors.Is(wrapped, hmrpc.ErrPermissionDenied) {
			t.Errorf("%v does not match ErrPermissionDenied", wrapped)
		}
		if errors.Is(wrapped, hmrpc.ErrAuthFailure) {
			t.Errorf("%v matches ErrAuthFailure; a missing scope is not a failed login", wrapped)
		}
		if sm, ok := errors.AsType[*hmrpc.ScopeMissingError](wrapped); !ok || sm.Scope != tc.err.Scope {
			t.Errorf("errors.As did not recover the scope from %v", wrapped)
		}
	}
}
