// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/reliability"
)

// A box that refuses the token is not a box that is switched off: the host
// is told why, at the start and when the reason changes during an outage.
func TestLiteRefusedStreamIsReported(t *testing.T) {
	refused := func(w *watch) func() bool {
		return func() bool {
			for _, e := range eventsOf[StreamFailed](w) {
				if errors.Is(e.Err, hmrpc.ErrAuthFailure) {
					return true
				}
			}
			return false
		}
	}
	t.Run("at the start", func(t *testing.T) {
		b := newFakeBox(t)
		b.refuse.Store(true)
		w := &watch{}
		startConn(t, liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF"))
		eventually(t, "the refusal", refused(w))
	})
	t.Run("during an outage", func(t *testing.T) {
		b := newFakeBox(t)
		w := &watch{}
		c := startConn(t, liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF"))
		b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
		eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
		b.refuse.Store(true)
		b.drop <- struct{}{}
		eventually(t, "the refusal", refused(w))
	})
}

// After a restart rfd announces everything it has. Events do not wait until
// every address was read on its own.
func TestLiteLargeAnnouncementDoesNotHoldTheStream(t *testing.T) {
	b := newFakeBox(t)
	rec := &typedRecorder{}
	c := startConn(t, liteConfig(t, b, rec, nil, "HmIP-RF", "BidCos-RF"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up", "BidCos-RF": "up"})
	eventually(t, "connected", stateIs(c, "BidCos-RF", StateConnected))
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	addrs := make([]string, 0, 300)
	b.mu.Lock()
	for i := range 300 {
		a := fmt.Sprintf("A%03d", i)
		addrs = append(addrs, `"`+a+`"`)
		b.inventory[a] = 1
	}
	b.mu.Unlock()
	b.descDelay.Store(int64(20 * time.Millisecond))
	start := time.Now()
	b.send("newDevices", `{"interface":"BidCos-RF","addresses":[`+strings.Join(addrs, ",")+`]}`)
	b.send("event", `{"interface":"HmIP-RF","address":"0001:1","key":"STATE","value":true}`)
	eventually(t, "the event", func() bool { e, _, _ := rec.snapshot(); return len(e) == 1 })
	if d := time.Since(start); d > time.Second {
		t.Errorf("the event of another interface waited %s", d)
	}
	_, devices, _ := rec.snapshot()
	if len(devices) != 1 || strings.Count(devices[0], ",") != 299 {
		t.Errorf("announced: %d messages", len(devices))
	}
}

// A device whose description could not be read is announced once it can.
func TestLiteUnreadDeviceIsAnnouncedLater(t *testing.T) {
	b := newFakeBox(t)
	rec := &typedRecorder{}
	cfg := liteConfig(t, b, rec, nil, "HmIP-RF")
	cfg.Policy.Calls.Retry.MaxAttempts = 1
	c := startConn(t, cfg)
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	b.mu.Lock()
	b.inventory["0002"] = 1
	b.mu.Unlock()
	b.failDesc.Store(1)
	b.send("newDevices", `{"interface":"HmIP-RF","addresses":["0002"]}`)
	eventually(t, "the device", func() bool {
		_, d, _ := rec.snapshot()
		return len(d) > 0 && strings.Contains(d[0], "0002")
	})
}

// A type lookup that hangs on one interface holds up the events of the
// others for a short time at most, not for a CallTimeout per event.
func TestLiteHangingTypeReadDoesNotHoldTheStream(t *testing.T) {
	b := newFakeBox(t)
	b.holdTypes, b.holdAddr = make(chan struct{}), "B"
	t.Cleanup(func() { close(b.holdTypes) })
	b.types["H:1"] = map[string]string{"LEVEL": "FLOAT"}
	rec := &typedRecorder{}
	cfg := liteConfig(t, b, rec, nil, "HmIP-RF", "BidCos-RF")
	cfg.Policy.CallTimeout = 500 * time.Millisecond
	c := startConn(t, cfg)
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up", "BidCos-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	eventually(t, "connected", stateIs(c, "BidCos-RF", StateConnected))
	start := time.Now()
	for i := range 4 {
		b.send("event", fmt.Sprintf(`{"interface":"BidCos-RF","address":"B:%d","key":"LEVEL","value":1}`, i))
	}
	b.send("event", `{"interface":"HmIP-RF","address":"H:1","key":"LEVEL","value":1}`)
	eventually(t, "the event", func() bool {
		e, _, _ := rec.snapshot()
		return len(e) > 0 && strings.HasSuffix(e[len(e)-1], "H:1 LEVEL value.Double(1)")
	})
	if d := time.Since(start); d > time.Second {
		t.Errorf("the event of the healthy interface waited %s", d)
	}
}

// A loss during a read-back is reported at once: the hook's context ends, and
// its calls do not run into their timeouts one after the other.
func TestLiteLossDuringAReadBackIsReportedAtOnce(t *testing.T) {
	b := newFakeBox(t)
	cfg := liteConfig(t, b, callback.Unimplemented{}, nil, "HmIP-RF")
	in := make(chan struct{}, 1)
	cfg.Hooks.AfterReconnect = func(ctx context.Context, _ string) error {
		in <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	c := startConn(t, cfg)
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	b.send("interface", `{"interface":"HmIP-RF","state":"restarted"}`)
	<-in
	b.send("interface", `{"interface":"HmIP-RF","state":"down"}`)
	eventually(t, "the loss", stateIs(c, "HmIP-RF", StateReconnecting))
	b.send("interface", `{"interface":"HmIP-RF","state":"up"}`)
	<-in // the read-back runs again once the interface is back
}

// Failures of before the outage do not hold up the return.
func TestLiteReturnIsNotHeldUpByTheBreaker(t *testing.T) {
	b := newFakeBox(t)
	cfg := liteConfig(t, b, callback.Unimplemented{}, nil, "HmIP-RF")
	cfg.Policy.Calls.Retry.MaxAttempts = 1
	cfg.Policy.Calls.Breaker = reliability.BreakerConfig{FailureThreshold: 2, SuccessesToClose: 1, OpenTimeout: time.Minute}
	c := startConn(t, cfg)
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	p, _ := c.Interface("HmIP-RF")
	b.proxyDown.Store(true)
	for range 3 {
		_, _ = p.GetValue(t.Context(), "X:1", "STATE")
	}
	if s, _ := c.CallStats("HmIP-RF"); s.Breaker.State != reliability.StateOpen {
		t.Fatalf("breaker %v", s.Breaker.State)
	}
	b.send("interface", `{"interface":"HmIP-RF","state":"down"}`)
	eventually(t, "lost", stateIs(c, "HmIP-RF", StateReconnecting))
	b.proxyDown.Store(false)
	b.send("interface", `{"interface":"HmIP-RF","state":"up"}`)
	eventually(t, "back", stateIs(c, "HmIP-RF", StateConnected))
}
