// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"
)

type loginRecord struct {
	level   slog.Level
	message string
	attempt int64
}

// loginRecorder keeps the level and the attempt attribute of every record.
type loginRecorder struct {
	mu      sync.Mutex
	records []loginRecord
}

func (r *loginRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (r *loginRecorder) WithAttrs([]slog.Attr) slog.Handler       { return r }
func (r *loginRecorder) WithGroup(string) slog.Handler            { return r }
func (r *loginRecorder) Handle(_ context.Context, rec slog.Record) error {
	lr := loginRecord{level: rec.Level, message: rec.Message, attempt: -1}
	rec.Attrs(func(a slog.Attr) bool {
		if a.Key == "attempt" {
			lr.attempt = a.Value.Int64()
		}
		return true
	})
	r.mu.Lock()
	r.records = append(r.records, lr)
	r.mu.Unlock()
	return nil
}

func (r *loginRecorder) attempts() []loginRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []loginRecord
	for _, rec := range r.records {
		if rec.attempt >= 0 {
			out = append(out, rec)
		}
	}
	return out
}

// The first ten consecutive login failures are warnings; from the eleventh on
// the CCU has refused the credentials long enough to be an error.
func TestLoginFailuresLogAtWarnThenError(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		reply func(envelope) any
	}{
		{"empty session", func(envelope) any { return okResult("") }},
		{"rpc error", func(envelope) any {
			return response{Error: &wireError{Code: 401, Message: "wrong credentials"}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := newTestServer(t, map[string]func(envelope) any{"Session.login": tc.reply})
			defer srv.Close()
			rec := &loginRecorder{}
			c, err := NewClient(srv.URL, WithCredentials("u", "wrong"), WithLogger(slog.New(rec)))
			if err != nil {
				t.Fatal(err)
			}
			for range loginMaxFailedAttempts + 2 {
				// Lift the backoff so each iteration reaches the CCU.
				c.mu.Lock()
				c.nextLoginAttempt = time.Time{}
				c.mu.Unlock()
				if err := c.Login(context.Background()); err == nil {
					t.Fatal("Login succeeded with refused credentials")
				}
			}
			got := rec.attempts()
			if len(got) != loginMaxFailedAttempts+2 {
				t.Fatalf("%d failure records, want %d", len(got), loginMaxFailedAttempts+2)
			}
			for i, r := range got {
				n := i + 1
				want := slog.LevelWarn
				if n > loginMaxFailedAttempts {
					want = slog.LevelError
				}
				if r.attempt != int64(n) || r.level != want {
					t.Errorf("failure %d: attempt=%d level=%v, want attempt=%d level=%v", n, r.attempt, r.level, n, want)
				}
			}
		})
	}
}

func TestLoginBackoffRefusesAnImmediateRetry(t *testing.T) {
	t.Parallel()
	var calls int
	var mu sync.Mutex
	srv := newTestServer(t, map[string]func(envelope) any{
		"Session.login": func(envelope) any {
			mu.Lock()
			calls++
			mu.Unlock()
			return okResult("")
		},
	})
	defer srv.Close()
	c, _ := NewClient(srv.URL, WithCredentials("u", "wrong"))
	_ = c.Login(context.Background())
	if err := c.Login(context.Background()); err == nil {
		t.Fatal("second Login inside the backoff window succeeded")
	}
	mu.Lock()
	defer mu.Unlock()
	if calls != 1 {
		t.Errorf("Session.login reached the CCU %d times, want 1 (the retry is held back locally)", calls)
	}
}
