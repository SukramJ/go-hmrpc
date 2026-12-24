// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc

import (
	"errors"
	"fmt"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
)

func TestErrorMapsCodesToSentinels(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		code    int
		wantIs  []error
		wantNot []error
	}{
		{
			name: "access denied", code: CodeAccessDenied,
			wantIs: []error{hmrpc.ErrPermissionDenied, hmrpc.ErrClientException}, wantNot: []error{hmrpc.ErrInternalBackendException},
		},
		{
			name: "internal -32603", code: -32603,
			wantIs: []error{hmrpc.ErrInternalBackendException}, wantNot: []error{hmrpc.ErrClientException, hmrpc.ErrPermissionDenied},
		},
		{
			name: "method not found", code: CodeMethodNotFound,
			wantIs: []error{hmrpc.ErrClientException}, wantNot: []error{hmrpc.ErrPermissionDenied, hmrpc.ErrInternalBackendException},
		},
		{
			name: "missing argument", code: CodeMissingArgument,
			wantIs: []error{hmrpc.ErrClientException}, wantNot: []error{hmrpc.ErrPermissionDenied},
		},
		{
			name: "script failure", code: CodeInternalError,
			wantIs: []error{hmrpc.ErrClientException}, wantNot: []error{hmrpc.ErrInternalBackendException},
		},
		{
			name: "unknown code", code: 12345,
			wantIs: []error{hmrpc.ErrClientException}, wantNot: []error{hmrpc.ErrAuthFailure},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := error(&Error{Code: tc.code, Message: "m"})
			wrapped := fmt.Errorf("outer: %w", err)
			for _, target := range tc.wantIs {
				if !errors.Is(err, target) || !errors.Is(wrapped, target) {
					t.Errorf("code %d should match %v", tc.code, target)
				}
			}
			for _, target := range tc.wantNot {
				if errors.Is(err, target) {
					t.Errorf("code %d should not match %v", tc.code, target)
				}
			}
		})
	}
}

func TestErrorMessageWithAndWithoutData(t *testing.T) {
	t.Parallel()
	if got, want := (&Error{Code: 402, Message: "missing argument"}).Error(), "json-rpc error 402: missing argument"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if got, want := (&Error{Code: 200, Message: "script failed", Data: "line 3"}).Error(), "json-rpc error 200: script failed (line 3)"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

func TestErrorIsReachableThroughTheCallChain(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, map[string]func(envelope) any{
		"Boom": func(envelope) any {
			return response{Error: &wireError{Code: CodeAccessDenied, Message: "denied", Data: "level"}}
		},
	})
	defer srv.Close()
	c, _ := NewClient(srv.URL)
	err := c.Call(t.Context(), "Boom", nil, nil)
	je, ok := errors.AsType[*Error](err)
	if !ok || je.Code != CodeAccessDenied || je.Message != "denied" || je.Data != "level" {
		t.Fatalf("err = %v, want *Error{400, denied, level}", err)
	}
	if !errors.Is(err, hmrpc.ErrPermissionDenied) {
		t.Errorf("err = %v, want ErrPermissionDenied", err)
	}
}
