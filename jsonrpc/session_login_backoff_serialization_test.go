// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc

import (
	"context"
	"sync"
	"testing"
	"time"
)

// TestLoginBackoffDoesNotSerializeConcurrentCalls pins that a caller
// arriving during a login backoff fails at once. Call without a fresh session
// goes through loginOrRenew, which holds sessionLoginMu across Login: a
// Login that slept out the backoff there would hold up every such caller.
func TestLoginBackoffDoesNotSerializeConcurrentCalls(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, map[string]func(envelope) any{
		"Session.login": func(envelope) any {
			return response{Error: &wireError{Code: 1, Message: "invalid credentials or too many sessions"}}
		},
	})
	defer srv.Close()

	c, _ := NewClient(srv.URL, WithCredentials("u", "wrong"))

	// One real rejected login primes the backoff (currentBackoff and
	// nextLoginAttempt) exactly the way a rotated CCU password would.
	if err := c.Login(context.Background()); err == nil {
		t.Fatal("expected the first login to be rejected")
	}
	c.mu.Lock()
	backoff := c.currentBackoff
	c.mu.Unlock()
	if backoff <= 0 {
		t.Fatalf("expected a positive backoff after one rejected login, got %v", backoff)
	}

	const callers = 5
	var wg sync.WaitGroup
	start := time.Now()
	for range callers {
		wg.Go(func() {
			_ = c.Call(context.Background(), "System.getVersion", nil, nil)
		})
	}
	wg.Wait()
	elapsed := time.Since(start)

	// Every caller must fail fast on the pending backoff. Before the fix,
	// each of the 5 callers serialized on sessionLoginMu and separately
	// slept out (and re-doubled) the backoff, so the total wall time grew
	// far past a single backoff interval.
	if elapsed >= backoff {
		t.Fatalf("%d concurrent Call()s during an active login backoff took %v, want well under the %v backoff — callers serialized behind Login's sleep instead of failing fast", callers, elapsed, backoff)
	}
}
