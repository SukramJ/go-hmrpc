// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/occulited"
	"sukramj.dev/go-hmrpc/value"
)

// The live run against an openccu-lite box on which any action is allowed
// (`make lite-live`): HMRPC_LIVE_LITE is the box's base URL,
// HMRPC_LIVE_LITE_TOKEN a file holding an API token, HMRPC_LIVE_SSH the
// SSH target that may restart the box's services. It presses the BidCos-RF
// central's virtual key 1 and restarts rfd and occulited.

// liteEvents records the events a lite connection hands on.
type liteEvents struct {
	callback.Unimplemented
	mu         sync.Mutex
	events     []liteSeen
	newDevices atomic.Int64
}

// NewDevices counts the inventory exchange's announcements; the recorder
// knows no device, so every connect announces the box's whole inventory.
func (l *liteEvents) NewDevices(context.Context, string, []value.Value) error {
	l.newDevices.Add(1)
	return nil
}

type liteSeen struct {
	id, address, parameter string
	v                      value.Value
}

func (l *liteEvents) Event(_ context.Context, id, address, parameter string, v value.Value) error {
	l.mu.Lock()
	l.events = append(l.events, liteSeen{id, address, parameter, v})
	l.mu.Unlock()
	return nil
}

func (l *liteEvents) since(n int) []liteSeen {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]liteSeen(nil), l.events[n:]...)
}

func (l *liteEvents) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.events)
}

func TestConnectionLiveLite(t *testing.T) {
	base, tokenFile := os.Getenv("HMRPC_LIVE_LITE"), os.Getenv("HMRPC_LIVE_LITE_TOKEN")
	if base == "" || tokenFile == "" {
		t.Skip("HMRPC_LIVE_LITE and HMRPC_LIVE_LITE_TOKEN not set")
	}
	client, err := occulited.New(occulited.Config{BaseURL: base, TokenSource: occulited.FileToken(tokenFile)})
	if err != nil {
		t.Fatal(err)
	}
	ifaces := []string{"BidCos-RF", "HmIP-RF", "VirtualDevices"}
	rec := &liteEvents{}
	var hookMu sync.Mutex
	hooks := map[string]int{}
	pol := livePolicy()
	cfg := Config{
		Name: "hmrpclivelite", SystemType: SystemLite, Handler: rec, Policy: pol,
		Lite: &Lite{Client: client},
		Hooks: Hooks{AfterReconnect: func(_ context.Context, iface string) error {
			hookMu.Lock()
			hooks[iface]++
			hookMu.Unlock()
			return nil
		}},
	}
	for _, n := range ifaces {
		cfg.Interfaces = append(cfg.Interfaces, Interface{Name: n})
	}
	c, w := liveStart(t, cfg, ifaces...)
	if n := rec.newDevices.Load(); n == 0 {
		t.Fatal("no NewDevices from the inventory exchange on connect")
	}
	hookCount := func(iface string) int {
		hookMu.Lock()
		defer hookMu.Unlock()
		return hooks[iface]
	}

	t.Run("baseline", func(t *testing.T) {
		m := w.mark()
		for _, n := range ifaces {
			caller, _ := c.Caller(n)
			if _, err := caller.Call(t.Context(), "system.listMethods"); err != nil {
				t.Fatalf("%s through the proxy: %v", n, err)
			}
		}
		time.Sleep(20 * time.Second)
		w.none(t, m, "connection loss on a healthy box", anyLost)
		for _, n := range ifaces {
			if h := hookCount(n); h != 0 {
				t.Fatalf("AfterReconnect ran %d times on %s without a reconnect", h, n)
			}
		}
	})

	t.Run("event values carry the kind getValue answers", func(t *testing.T) {
		start := rec.count()
		bidcos, _ := c.Interface("BidCos-RF")
		if err := bidcos.SetValue(t.Context(), "BidCoS-RF:1", "PRESS_SHORT", value.Bool(true)); err != nil {
			t.Fatalf("virtual key: %v", err)
		}
		// Readable events come from the box's devices on their own; up to
		// six minutes are waited for the first.
		deadline := time.Now().Add(6 * time.Minute)
		var pressed bool
		compared := 0
		for time.Now().Before(deadline) && (!pressed || compared < 1) {
			time.Sleep(2 * time.Second)
			for _, e := range rec.since(start) {
				if e.address == "BidCoS-RF:1" && e.parameter == "PRESS_SHORT" {
					if b, ok := e.v.(value.Bool); !ok || !bool(b) {
						t.Fatalf("PRESS_SHORT = %T(%v), want value.Bool(true)", e.v, e.v)
					}
					pressed = true
				}
			}
			compared = 0
			for _, e := range rec.since(start) {
				iface := strings.TrimPrefix(e.id, "hmrpclivelite-")
				p, err := c.Interface(iface)
				if err != nil {
					continue
				}
				got, err := p.GetValue(t.Context(), e.address, e.parameter)
				if err != nil {
					continue // ACTION and write-only parameters have no value to read
				}
				if got.Kind() != e.v.Kind() {
					t.Fatalf("%s %s %s: event kind %s, getValue kind %s", iface, e.address, e.parameter, e.v.Kind(), got.Kind())
				}
				compared++
			}
		}
		if !pressed {
			t.Fatal("no PRESS_SHORT event from the virtual key")
		}
		t.Logf("event kinds compared with getValue: %d", compared)
		if compared == 0 {
			t.Fatal("no readable event arrived in the window: the kind comparison measured nothing")
		}
	})

	env := liveEnv{ssh: os.Getenv("HMRPC_LIVE_SSH")}
	if env.ssh == "" {
		return
	}

	t.Run("rfd restarted", func(t *testing.T) {
		m := w.mark()
		before := hookCount("BidCos-RF")
		env.sh(t, "systemctl restart rfd")
		deadline := time.Now().Add(3 * time.Minute)
		for hookCount("BidCos-RF") == before {
			if time.Now().After(deadline) {
				t.Fatal("AfterReconnect did not run for BidCos-RF after rfd restarted")
			}
			time.Sleep(time.Second)
		}
		eventually(t, "BidCos-RF connected", stateIs(c, "BidCos-RF", StateConnected))
		w.none(t, m, "HmIP-RF loss while rfd restarted", lostOn("HmIP-RF"))
	})

	t.Run("occulited restarted", func(t *testing.T) {
		m := w.mark()
		before := map[string]int{}
		for _, n := range ifaces {
			before[n] = hookCount(n)
		}
		env.sh(t, "systemctl restart occulited")
		for _, n := range ifaces {
			w.waitFor(t, m, 3*time.Minute, n+" loss", lostOn(n))
			w.waitFor(t, m, 3*time.Minute, n+" recovery", recoveredOn(n))
			if hookCount(n) == before[n] {
				t.Fatalf("AfterReconnect did not run for %s after occulited restarted", n)
			}
		}
	})
}
