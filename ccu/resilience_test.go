// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/value"
)

// Close hands the JSON-RPC session back, and no later or pending call opens
// another one: nobody would ever end it.
func TestCloseLeavesNoJSONRPCSession(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	f.heldCall = make(chan struct{})
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, nil)
	cfg.Credentials = &Credentials{Username: "u", Password: "p"}
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	eventually(t, "a session", func() bool { return f.sessions() == 1 })
	pending := make(chan error, 1)
	go func() { pending <- c.JSONRPC().Call(context.Background(), "ReGa.isPresent", nil, nil) }()
	time.Sleep(50 * time.Millisecond)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if n := f.sessions(); n != 0 {
		t.Errorf("%d sessions open after Close", n)
	}
	close(f.heldCall)
	if err := <-pending; err == nil {
		t.Error("the pending call succeeded")
	}
	if n := f.sessions(); n != 0 {
		t.Errorf("%d sessions open after the pending call ended", n)
	}
	if err := c.JSONRPC().Call(context.Background(), "Interface.listInterfaces", nil, nil); err == nil {
		t.Error("a call after Close succeeded")
	}
	if n := f.sessions(); n != 0 {
		t.Errorf("%d sessions open after a late call", n)
	}
}

// A write that waits when its interface is lost fails then. Sent after the
// return it would undo what the user did meanwhile.
func TestWaitingWriteEndsWhenTheInterfaceIsLost(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	p := f.proc("HmIP-RF")
	p.holdWrite = make(chan struct{})
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	call, err := c.Caller("HmIP-RF")
	if err != nil {
		t.Fatal(err)
	}
	set := func(address, v string) chan error {
		done := make(chan error, 1)
		go func() {
			_, err := call.Call(context.Background(), "setValue", value.String(address), value.String("STATE"), value.String(v))
			done <- err
		}()
		return done
	}
	first := set("A:1", "first")
	eventually(t, "the first write", func() bool { return p.count("setValue first") == 1 })
	second := set("B:1", "second")
	time.Sleep(50 * time.Millisecond)
	p.silent.Store(true)
	p.forget()
	eventually(t, "lost", func() bool { return len(eventsOf[ConnectionLost](w)) > 0 })
	select {
	case err := <-second:
		if !errors.Is(err, ErrNotConnected) {
			t.Errorf("waiting write = %v, want ErrNotConnected", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("the waiting write still waits after the loss")
	}
	p.silent.Store(false)
	close(p.holdWrite)
	if err := <-first; err != nil {
		t.Errorf("the write on the wire = %v", err)
	}
	eventually(t, "connected again", stateIs(c, "HmIP-RF", StateConnected))
	time.Sleep(100 * time.Millisecond)
	if n := p.count("setValue second"); n != 0 {
		t.Error("the process received the write of before the loss")
	}
}

// A process that serves comes back although ReGaHss stays away.
func TestRecoveryGoesOnWithoutReGaHss(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	cfg.Policy.Recovery.MaxAttempts = -1
	cfg.Policy.Readiness.RecoveryLimit = 300 * time.Millisecond
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	f.ready.Store(false)
	p := f.proc("HmIP-RF")
	p.forget()
	eventually(t, "lost", func() bool { return len(eventsOf[ConnectionLost](w)) > 0 })
	eventually(t, "connected again without ReGaHss", stateIs(c, "HmIP-RF", StateConnected))
}

// Once the context of Start has ended nothing supervises the interfaces, so
// they must not be reported connected.
func TestStartContextEndStopsTheInterfaces(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	c, err := New(testConfig(t, f, newReceiver(t), callback.Unimplemented{}, nil))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := c.Start(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	cancel()
	eventually(t, "stopped", stateIs(c, "HmIP-RF", StateStopped))
}

// With checks no closer together than CallbackFreshness, the PONG of the
// last ping would be too old at every check.
func TestCheckIntervalMustBeShorterThanCallbackFreshness(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, nil)
	cfg.Policy.Supervision = SupervisionPolicy{CheckInterval: 5 * time.Minute}
	if _, err := New(cfg); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("New = %v, want ErrInvalidConfig", err)
	}
	cfg.Policy.Supervision.MissedPongs = -1 // the freshness is not judged
	c, err := New(cfg)
	if err != nil {
		t.Fatalf("without the PONG check: %v", err)
	}
	_ = c.Close()
}

// rfd loads its saved clients when it starts and asks each for its methods.
// Between two checks that is the only sign that it was away.
func TestRestartBetweenTwoChecksIsReadBack(t *testing.T) {
	f := newFakeCCU(t, "BidCos-RF")
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	cfg.Policy.Supervision.CheckInterval = time.Hour
	cfg.Policy.Supervision.CallbackFreshness = 2 * time.Hour
	var readBacks atomic.Int64
	cfg.Hooks.AfterReconnect = func(context.Context, string) error { readBacks.Add(1); return nil }
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "BidCos-RF", StateConnected))
	time.Sleep(50 * time.Millisecond)
	if n := len(eventsOf[ConnectionLost](w)); n != 0 {
		t.Fatalf("the connection's own init counted as %d restarts", n)
	}
	p := f.proc("BidCos-RF")
	for u, id := range p.registrations() {
		p.callBack(u, id, []string{"system.listMethods"})
	}
	eventually(t, "read back", func() bool { return readBacks.Load() == 1 })
	eventually(t, "connected again", stateIs(c, "BidCos-RF", StateConnected))
	if lost := eventsOf[ConnectionLost](w); len(lost) != 1 || lost[0].Cause != CauseProcessRestarted {
		t.Errorf("lost = %+v", lost)
	}
}

// A URL whose init went unanswered may be registered: the next registration
// under another URL removes it.
func TestUnansweredRegistrationIsRemovedLater(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, nil)
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	ic, _ := c.find("HmIP-RF")
	ic.mu.Lock()
	ic.registeredURL, ic.pendingURL = "http://a.invalid/", "http://b.invalid/"
	ic.mu.Unlock()
	p := f.proc("HmIP-RF")
	p.down.Store(true)
	if err := ic.register(t.Context()); err == nil {
		t.Fatal("registered at a process that is down")
	}
	p.down.Store(false)
	if err := ic.register(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, u := range []string{"http://a.invalid/", "http://b.invalid/"} {
		if p.count("deinit "+u) != 1 {
			t.Errorf("no deinit for %s in %v", u, p.callLog())
		}
	}
}

// A hook, or a watcher, that never returns keeps Close neither from
// returning nor from unregistering.
func TestCloseGoesOnWithoutCodeThatHangs(t *testing.T) {
	for _, what := range []string{"AfterReconnect", "Watcher"} {
		t.Run(what, func(t *testing.T) {
			f := newFakeCCU(t, "HmIP-RF")
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			in := make(chan struct{}, 8)
			hang := func() { in <- struct{}{}; <-release }
			var armed atomic.Bool
			var w Watcher
			if what == "Watcher" {
				w = WatcherFunc(func(Event) {
					if armed.Load() {
						hang()
					}
				})
			}
			cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
			cfg.Policy.DeinitTimeout = 200 * time.Millisecond
			if what == "AfterReconnect" {
				cfg.Hooks.AfterReconnect = func(context.Context, string) error { hang(); return nil }
			}
			c, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
			armed.Store(true)
			if err := c.Reconnect("HmIP-RF"); err != nil {
				t.Fatal(err)
			}
			<-in
			p := f.proc("HmIP-RF")
			before := p.count("deinit")
			closed := make(chan error, 1)
			go func() { closed <- c.Close() }()
			select {
			case err = <-closed:
			case <-time.After(3 * time.Second):
				t.Fatal("Close waits for the consumer's code")
			}
			if !errors.Is(err, ErrStillRunning) || !strings.Contains(err.Error(), what) {
				t.Errorf("Close = %v, want ErrStillRunning that names %s", err, what)
			}
			if p.count("deinit") != before+1 {
				t.Errorf("no deinit: %v", p.callLog())
			}
			if s, _ := c.State("HmIP-RF"); s != StateStopped {
				t.Errorf("state %s", s)
			}
		})
	}
}

// bugObserver panics on every call.
type bugObserver struct{}

func (bugObserver) Start(context.Context, hmrpc.Context) hmrpc.Span { panic("observer bug") }
func (bugObserver) End(hmrpc.Span, hmrpc.Result)                    { panic("observer bug") }

// A panic in the observer of the connection's own calls does not end the
// process.
func TestPanickingObserverCostsNothing(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, nil)
	cfg.Observer = bugObserver{}
	cfg.Credentials = &Credentials{Username: "u", Password: "p"}
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	eventually(t, "pings", func() bool { return f.proc("HmIP-RF").count("ping") > 1 })
}
