// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
)

// A caller that leaves during the login does not cost a session of the CCU's
// small pool: the login it started is finished and its session used.
func TestInterruptedLoginsLeaveOneSession(t *testing.T) {
	t.Parallel()
	answer := make(chan struct{})
	ccu := &sessionCCU{onLogin: func() { <-answer }}
	c, err := NewClient(ccu.serve(t), WithCredentials("u", "p"))
	if err != nil {
		t.Fatal(err)
	}
	for range 4 {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		if err := c.Call(ctx, "Interface.listInterfaces", nil, nil); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("err = %v, want the end of the caller's context", err)
		}
		cancel()
	}
	close(answer)
	for end := time.Now().Add(10 * time.Second); c.SessionID() == "" && time.Now().Before(end); {
		time.Sleep(10 * time.Millisecond)
	}
	if open := ccu.sessions(); len(open) != 1 || !open[c.SessionID()] {
		t.Errorf("open on the CCU: %v, held: %q", open, c.SessionID())
	}
}

// While ReGaHss is down the CCU cannot judge a session and refuses the call;
// the login that follows says what is wrong.
func TestFailedLoginIsNotReportedAsAMissingPrivilege(t *testing.T) {
	t.Parallel()
	var down atomic.Bool
	srv := newTestServer(t, map[string]func(envelope) any{
		"Session.login": func(envelope) any {
			if down.Load() {
				return response{Error: &wireError{Code: 503, Message: "login page not available"}}
			}
			return okResult("session")
		},
		"Interface.listInterfaces": func(envelope) any {
			if down.Load() {
				return response{Error: &wireError{Code: 400, Message: "access denied"}}
			}
			return okResult(nil)
		},
	})
	defer srv.Close()
	c, _ := NewClient(srv.URL, WithCredentials("u", "p"))
	if err := c.Call(t.Context(), "Interface.listInterfaces", nil, nil); err != nil {
		t.Fatal(err)
	}
	down.Store(true)
	err := c.Call(t.Context(), "Interface.listInterfaces", nil, nil)
	if !errors.Is(err, hmrpc.ErrInternalBackendException) || errors.Is(err, hmrpc.ErrPermissionDenied) {
		t.Errorf("err = %v", err)
	}
}

// A method list not read because of an outage is asked for again.
func TestMethodProbeIsRepeatedAfterAnOutage(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, `{"result":["a.b"],"error":null}`)
	}))
	defer srv.Close()
	c, _ := NewClient(srv.URL)
	if _, err := c.CheckSupportedMethods(t.Context()); err == nil {
		t.Fatal("no error during the outage")
	}
	if m, err := c.CheckSupportedMethods(t.Context()); err != nil || !m["a.b"] {
		t.Errorf("after the outage: %v, %v", m, err)
	}
}
