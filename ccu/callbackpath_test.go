// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/receiver"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

const testPathSecret = "k3v9-example_path"

// TestCallbackPathSecretKeepsSupervisionHonest: the process no longer
// holds the registration, and another client sends events with the
// interface id to the route the connection's name gives. With a path
// secret they reach nothing and the loss is noticed; without one they
// count as callbacks, which is what the documentation says.
func TestCallbackPathSecretKeepsSupervisionHonest(t *testing.T) {
	for _, secret := range []string{testPathSecret, ""} {
		t.Run(fmt.Sprintf("secret set %t", secret != ""), func(t *testing.T) {
			f := newFakeCCU(t, "HmIP-RF")
			r := newReceiver(t)
			w := &watch{}
			cfg := testConfig(t, f, r, callback.Unimplemented{}, w)
			cfg.CallbackPathSecret = secret
			c := startConn(t, cfg)
			eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
			p := f.proc("HmIP-RF")

			plain, err := r.XMLRPCURL("127.0.0.1", "test")
			if err != nil {
				t.Fatal(err)
			}
			other, err := xmlrpc.NewClient(plain)
			if err != nil {
				t.Fatal(err)
			}
			ctx, stop := context.WithCancel(context.Background())
			var wg sync.WaitGroup
			defer func() { stop(); wg.Wait() }()
			wg.Go(func() {
				for ctx.Err() == nil {
					_, _ = other.Call(ctx, "event", value.String("test-HmIP-RF"), value.String("A:1"), value.String("STATE"), value.Bool(true))
					time.Sleep(5 * time.Millisecond)
				}
			})
			pings := p.count("ping ")
			p.forget()
			if secret == "" {
				eventually(t, "ten pings", func() bool { return p.count("ping ") >= pings+10 })
				if lost := eventsOf[ConnectionLost](w); len(lost) != 0 {
					t.Fatalf("lost although callbacks arrived: %+v", lost)
				}
				return
			}
			eventually(t, "loss noticed", func() bool { return len(eventsOf[ConnectionLost](w)) > 0 })
			eventually(t, "registered again", func() bool { return len(p.registrations()) == 1 })
		})
	}
}

// TestCallbackPathSecretIsAnnouncedAndNotLogged follows the secret through
// a connection's life: it is in the URL of deinit and init, in no log
// line, and in no snapshot of the receiver.
func TestCallbackPathSecretIsAnnouncedAndNotLogged(t *testing.T) {
	var mu sync.Mutex
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(writerFunc(func(b []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return buf.Write(b)
	}), &slog.HandlerOptions{Level: slog.LevelDebug}))
	f := newFakeCCU(t, "HmIP-RF")
	r := startReceiver(t, receiver.Config{XMLRPC: &receiver.Listen{Host: "127.0.0.1"}, AdvertisedHost: "127.0.0.1", Logger: logger})
	rec := &recorder{}
	cfg := testConfig(t, f, r, rec, nil)
	cfg.Logger = logger
	cfg.CallbackPathSecret = testPathSecret
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	p := f.proc("HmIP-RF")
	url, err := r.XMLRPCURL("127.0.0.1", testPathSecret)
	if err != nil {
		t.Fatal(err)
	}
	if log := p.callLog(); log[0] != "deinit "+url || log[1] != "init "+url+" test-HmIP-RF" {
		t.Fatalf("calls = %q, want deinit then init on the secret path", log)
	}
	p.sendEvent(t, "0001:1", "STATE", value.Bool(true))
	eventually(t, "event", func() bool { return len(rec.list()) == 1 })
	if s := fmt.Sprintf("%+v", r.Stats()); strings.Contains(s, testPathSecret) || !strings.Contains(s, "[test]") {
		t.Fatalf("receiver stats = %s", s)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// A process that still calls after Close finds no route.
	late, err := xmlrpc.NewClient(url)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := late.Call(context.Background(), "event", value.String("test-HmIP-RF")); err == nil {
		t.Fatal("callback answered after Close")
	}
	mu.Lock()
	defer mu.Unlock()
	if s := buf.String(); strings.Contains(s, testPathSecret) || !strings.Contains(s, "unrouted path") {
		t.Fatalf("log = %s", s)
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(b []byte) (int, error) { return f(b) }

func TestCallbackPathSecretValidation(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	r := newReceiver(t)
	for _, tc := range []struct{ name, secret, id, want string }{
		{"not a path segment", "abc/defghi", "", "letters, digits"},
		{"the name", "test", "", "must not be"},
		{"part of the interface id", "prefix-part", "prefix-part-HmIP", "must not be"},
	} {
		cfg := testConfig(t, f, r, callback.Unimplemented{}, nil)
		cfg.CallbackPathSecret = tc.secret
		if tc.id != "" {
			cfg.InterfaceID = func(_, _, _ string) string { return tc.id }
		}
		_, err := New(cfg)
		if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), tc.secret) {
			t.Errorf("%s: err = %v, want ErrInvalidConfig containing %q without the value", tc.name, err, tc.want)
		}
	}
}
