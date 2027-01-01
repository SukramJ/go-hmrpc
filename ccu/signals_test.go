// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/reliability"
	"sukramj.dev/go-hmrpc/value"
)

// assertLossCause checks that the first loss of iface carries cause in
// all three events that report it: ConnectionLost, RecoveryStarted and
// the transition to StateReconnecting.
func assertLossCause(t *testing.T, w *watch, iface string, cause Cause) {
	t.Helper()
	var lost []ConnectionLost
	for _, e := range eventsOf[ConnectionLost](w) {
		if e.Interface == iface {
			lost = append(lost, e)
		}
	}
	if len(lost) == 0 || lost[0].Cause != cause {
		t.Fatalf("ConnectionLost = %+v, want cause %s", lost, cause)
	}
	eventually(t, "recovery started", func() bool { return len(eventsOf[RecoveryStarted](w)) > 0 })
	rs := eventsOf[RecoveryStarted](w)[0]
	if rs.Cause != cause || rs.Reason != lost[0].Reason || !errors.Is(rs.Err, lost[0].Err) {
		t.Fatalf("RecoveryStarted = %+v, want the loss %+v", rs, lost[0])
	}
	for _, sc := range eventsOf[StateChanged](w) {
		if sc.Interface == iface && sc.To == StateReconnecting {
			if sc.Cause != cause || sc.Reason != lost[0].Reason {
				t.Fatalf("transition to reconnecting = %+v, want cause %s", sc, cause)
			}
			return
		}
	}
	t.Fatal("no transition to reconnecting")
}

func TestReconnectIsALossWithItsCause(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	c := startConn(t, testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w))
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	if err := c.Reconnect("HmIP-RF"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "recovered", func() bool { return len(eventsOf[RecoveryCompleted](w)) == 1 })
	assertLossCause(t, w, "HmIP-RF", CauseReconnectRequested)
	for _, sc := range eventsOf[StateChanged](w) {
		if sc.To == StateConnected && (sc.Cause != CauseNone || sc.Err != nil || sc.Reason != "") {
			t.Fatalf("transition to connected carries a cause: %+v", sc)
		}
	}
}

func TestCauseNamesAreDistinct(t *testing.T) {
	seen := map[string]Cause{}
	for c := CauseNone; c <= CauseProcessRestarted; c++ {
		name := c.String()
		if name == "unknown" {
			t.Fatalf("cause %d has no name", c)
		}
		if prev, dup := seen[name]; dup {
			t.Fatalf("causes %d and %d share the name %q", prev, c, name)
		}
		seen[name] = c
	}
	if got := (CauseProcessRestarted + 1).String(); got != "unknown" {
		t.Fatalf("out-of-range cause = %q", got)
	}
}

func TestPongReceivedCarriesTheRoundTrip(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	c := startConn(t, testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w))
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	eventually(t, "two PONGs", func() bool { return len(eventsOf[PongReceived](w)) >= 2 })
	for _, p := range eventsOf[PongReceived](w)[:2] {
		if p.Interface != "HmIP-RF" || p.RTT <= 0 || p.RTT > time.Second || p.Missed != 0 {
			t.Fatalf("PongReceived = %+v", p)
		}
	}

	// A PONG after unanswered pings says how many it follows.
	p := f.proc("HmIP-RF")
	p.silent.Store(true)
	eventually(t, "a missed PONG", func() bool { return len(eventsOf[PongMissed](w)) > 0 })
	p.silent.Store(false)
	eventually(t, "a late PONG", func() bool {
		return slices.ContainsFunc(eventsOf[PongReceived](w), func(e PongReceived) bool { return e.Missed > 0 })
	})
}

func TestForeignPongIsNotReportedAsReceived(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	f.proc("HmIP-RF").foreignPong.Store(true)
	w := &watch{}
	c := startConn(t, testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w))
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	eventually(t, "a missed PONG", func() bool { return len(eventsOf[PongMissed](w)) > 0 })
	if got := eventsOf[PongReceived](w); len(got) != 0 {
		t.Fatalf("another client's PONG reported as received: %+v", got)
	}
}

// routeObserver records the callbacks a route observer sees.
type routeObserver struct {
	mu   sync.Mutex
	seen []string
}

func (o *routeObserver) CallbackStarted(string, string) {}

func (o *routeObserver) CallbackFinished(route, method string, _ time.Duration, _ error) {
	o.mu.Lock()
	o.seen = append(o.seen, route+" "+method)
	o.mu.Unlock()
}

func (o *routeObserver) has(s string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Contains(o.seen, s)
}

func TestCallbackObserverSeesEveryRouteOfTheConnection(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	f.addBINProc(t, "CUxD")
	cfg := testConfig(t, f, newBothReceiver(t), callback.Unimplemented{}, nil)
	obs := &routeObserver{}
	cfg.CallbackObserver = obs
	c := startConn(t, cfg)
	eventually(t, "connected", func() bool {
		return stateIs(c, "HmIP-RF", StateConnected)() && stateIs(c, "CUxD", StateConnected)()
	})
	binID, _ := c.InterfaceID("CUxD")
	// Every ping is answered with a PONG event on the interface's route.
	eventually(t, "the XML-RPC route's PONG", func() bool { return obs.has("test event") })
	eventually(t, "the BIN-RPC route's PONG", func() bool { return obs.has(binID + " event") })
}

func TestRetryExhaustedIsReportedAndCounted(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	// No supervision: the hung-up process must fail only the call under
	// test, not the keep-alive.
	cfg.Policy.Supervision.CheckInterval = -1
	cfg.Policy.Calls = reliability.DefaultPolicy()
	cfg.Policy.Calls.Retry.MaxAttempts = 2
	cfg.Policy.Calls.Retry.Initial = time.Millisecond
	cfg.Policy.Calls.Retry.Max = 2 * time.Millisecond
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	caller, err := c.Caller("HmIP-RF")
	if err != nil {
		t.Fatal(err)
	}

	// A fault a repeat cannot change stops at once: not exhausted.
	if _, err := caller.Call(context.Background(), "getParamset", value.String("0001:1"), value.String("VALUES")); err == nil {
		t.Fatal("unknown method answered")
	}
	if got := eventsOf[RetryExhausted](w); len(got) != 0 {
		t.Fatalf("a permanent fault reported as exhausted: %+v", got)
	}

	f.proc("HmIP-RF").hangup.Store(true)
	_, callErr := caller.Call(context.Background(), "getValue", value.String("0001:1"), value.String("STATE"))
	if !errors.Is(callErr, hmrpc.ErrReplyLost) {
		t.Fatalf("err = %v, want a lost reply", callErr)
	}
	got := eventsOf[RetryExhausted](w)
	if len(got) != 1 || got[0].Interface != "HmIP-RF" || got[0].Method != "getValue" || got[0].Attempts != 2 ||
		got[0].Err.Error() != callErr.Error() {
		t.Fatalf("RetryExhausted = %+v, call error %v", got, callErr)
	}
	stats, err := c.CallStats("HmIP-RF")
	if err != nil {
		t.Fatal(err)
	}
	if stats.Retry.Exhausted != 1 || stats.Retry.Retries != 1 || stats.Breaker.Requests != 2 {
		t.Fatalf("stats = %+v", stats)
	}
	if _, err := c.CallStats("nope"); !errors.Is(err, ErrUnknownInterface) {
		t.Fatalf("unknown interface err = %v", err)
	}
}

func TestNegativeCheckIntervalTurnsSupervisionOff(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	cfg.Credentials = &Credentials{Username: "u", Password: "p"}
	cfg.Policy.Supervision.CheckInterval = -1
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))

	p := f.proc("HmIP-RF")
	p.forget()
	f.setListed()
	time.Sleep(200 * time.Millisecond) // five check intervals of fastPolicy
	if n := p.count("ping "); n != 0 {
		t.Fatalf("%d pings with supervision off", n)
	}
	if lost := eventsOf[ConnectionLost](w); len(lost) != 0 {
		t.Fatalf("lost with supervision off: %+v", lost)
	}

	// Reconnect still works.
	if err := c.Reconnect("HmIP-RF"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "registered again", func() bool { return len(p.registrations()) == 1 })
	eventually(t, "connected again", func() bool { return len(eventsOf[RecoveryCompleted](w)) == 1 })
}

func TestNegativeDurationWithoutAnOffMeaningIsRefused(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	r := newReceiver(t)
	for name, set := range map[string]func(*Policy){
		"Readiness.Interval":         func(p *Policy) { p.Readiness.Interval = -1 },
		"Readiness.BootTimeout":      func(p *Policy) { p.Readiness.BootTimeout = -1 },
		"Recovery.HeartbeatInterval": func(p *Policy) { p.Recovery.HeartbeatInterval = -1 },
		"CallTimeout":                func(p *Policy) { p.CallTimeout = -1 },
	} {
		cfg := testConfig(t, f, r, callback.Unimplemented{}, nil)
		set(&cfg.Policy)
		if _, err := New(cfg); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s negative: err = %v, want ErrInvalidConfig", name, err)
		}
	}
	// The fields where negative means off are accepted.
	cfg := testConfig(t, f, r, callback.Unimplemented{}, nil)
	cfg.Policy.Supervision.CheckInterval = -1
	cfg.Policy.Supervision.MissedPongs = -1
	cfg.Policy.Recovery.Cooldown = -1
	if _, err := New(cfg); err != nil {
		t.Fatalf("off switches refused: %v", err)
	}
}

// initLostReply starts a connection whose process holds init past the
// call timeout: VirtualDevices calls the new client back before it
// answers, HmIP-RF only after (fakeProfiles).
func initLostReply(t *testing.T, name string) (*Connection, *fakeProc, *watch) {
	t.Helper()
	f := newFakeCCU(t, name)
	p := f.proc(name)
	p.initDelay.Store(int64(400 * time.Millisecond))
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	cfg.Policy.CallTimeout = 150 * time.Millisecond
	return startConn(t, cfg), p, w
}

func TestInitReplyLostAfterACallbackCountsAsRegistered(t *testing.T) {
	c, _, w := initLostReply(t, "VirtualDevices")
	eventually(t, "connected", stateIs(c, "VirtualDevices", StateConnected))
	want := []State{StateWaitingForCCU, StateRegistering, StateConnected}
	if got := w.states("VirtualDevices"); !slices.Equal(got, want) {
		t.Fatalf("states = %v, want %v", got, want)
	}
	if rs := eventsOf[RecoveryStarted](w); len(rs) != 0 {
		t.Fatalf("recovery after an init the process took: %+v", rs)
	}
}

// The negative control: the same lost reply without a callback is a
// failed registration.
func TestInitReplyLostWithoutACallbackFailsTheRegistration(t *testing.T) {
	c, p, w := initLostReply(t, "HmIP-RF")
	eventually(t, "recovery", func() bool { return len(eventsOf[RecoveryStarted](w)) > 0 })
	rs := eventsOf[RecoveryStarted](w)[0]
	if rs.Cause != CauseRegistrationFailed || !errors.Is(rs.Err, hmrpc.ErrReplyLost) {
		t.Fatalf("RecoveryStarted = %+v", rs)
	}
	p.initDelay.Store(0)
	eventually(t, "connected after recovery", stateIs(c, "HmIP-RF", StateConnected))
}
