// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
)

// sessionCCU keeps the sessions a client has open. onLogin, when set, runs
// before the answer to a login.
type sessionCCU struct {
	mu      sync.Mutex
	open    map[string]bool
	n       int
	onLogin func()
}

func (s *sessionCCU) serve(t *testing.T) string {
	t.Helper()
	s.open = map[string]bool{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var env envelope
		_ = json.NewDecoder(r.Body).Decode(&env)
		var result any = true // any: the JSON result, a string or a boolean
		switch env.Method {
		case "Session.login":
			if s.onLogin != nil {
				s.onLogin()
			}
			s.mu.Lock()
			s.n++
			id := fmt.Sprintf("session%d", s.n)
			s.open[id] = true
			s.mu.Unlock()
			result = id
		case "Session.logout":
			s.mu.Lock()
			delete(s.open, sessionOf(env.Params))
			s.mu.Unlock()
		}
		_ = json.NewEncoder(w).Encode(okResult(result))
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func (s *sessionCCU) sessions() map[string]bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]bool{}
	for id := range s.open {
		out[id] = true
	}
	return out
}

// The CCU's session pool is small and shared with its WebUI: whatever callers do
// at the same time, only the session the client holds stays open.
func TestConcurrentLoginsLeaveOneSessionOpen(t *testing.T) {
	t.Parallel()
	ccu := &sessionCCU{}
	c, _ := NewClient(ccu.serve(t), WithCredentials("u", "p"))
	for range 20 {
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				if err := c.Login(context.Background()); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if open := ccu.sessions(); len(open) != 1 || !open[c.SessionID()] {
			t.Fatalf("open on the CCU: %v, held: %q", open, c.SessionID())
		}
	}
}

func TestLogoutEndsTheSessionOfALoginUnderWay(t *testing.T) {
	t.Parallel()
	arrived, answer := make(chan struct{}), make(chan struct{})
	ccu := &sessionCCU{onLogin: func() { close(arrived); <-answer }}
	c, _ := NewClient(ccu.serve(t), WithCredentials("u", "p"))
	var wg sync.WaitGroup
	wg.Go(func() { _ = c.Login(context.Background()) })
	<-arrived

	// A logout that may not wait gives up with its context.
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := c.Logout(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Logout beside a login under way: %v, want its deadline", err)
	}

	wg.Go(func() { _ = c.Logout(context.Background()) })
	time.Sleep(20 * time.Millisecond) // lets the logout reach the wait
	close(answer)
	wg.Wait()
	if open := ccu.sessions(); len(open) != 0 || c.IsActivated() {
		t.Errorf("open on the CCU after the logout: %v", open)
	}
}

// A logout names the session it is for, even when the client holds another one
// by the time it is sent.
func TestSessionCallsSendTheSessionTheyAreGiven(t *testing.T) {
	t.Parallel()
	ccu := &sessionCCU{}
	c, _ := NewClient(ccu.serve(t), WithCredentials("u", "p"))
	if err := c.Login(context.Background()); err != nil {
		t.Fatal(err)
	}
	old := c.SessionID()
	c.setSession("fresh")
	if err := c.callOnce(context.Background(), "Session.logout", Params{sessionParamKey: old}, nil); err != nil {
		t.Fatal(err)
	}
	if open := ccu.sessions(); len(open) != 0 {
		t.Errorf("still open: %v", open)
	}
}

func TestLoginRefusedOverHTTPStartsTheBackoff(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		var requests atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			requests.Add(1)
			w.WriteHeader(status)
		}))
		c, _ := NewClient(srv.URL, WithCredentials("u", "p"))
		for range 5 {
			if err := c.Call(context.Background(), "CCU.getVersion", nil, nil); !errors.Is(err, hmrpc.ErrAuthFailure) {
				t.Errorf("%d: %v, want ErrAuthFailure", status, err)
			}
		}
		srv.Close()
		if n := requests.Load(); n != 1 {
			t.Errorf("%d: %d requests with the password inside the back-off, want 1", status, n)
		}
	}
}
