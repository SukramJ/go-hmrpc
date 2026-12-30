// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/value"
)

func TestBootWaitsForReadinessThenHookThenRegisters(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	f.ready.Store(false)
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	var initsAtHook atomic.Int64
	initsAtHook.Store(-1)
	cfg.Hooks.BeforeRegister = func(context.Context) error {
		initsAtHook.Store(int64(f.proc("HmIP-RF").count("init ")))
		return nil
	}
	c := startConn(t, cfg)

	eventually(t, "waiting phase", func() bool { return len(eventsOf[ReadinessChanged](w)) > 0 })
	time.Sleep(60 * time.Millisecond)
	if n := f.proc("HmIP-RF").count("init "); n != 0 {
		t.Fatalf("init sent before the CCU was ready: %d", n)
	}
	if s, _ := c.State("HmIP-RF"); s != StateWaitingForCCU {
		t.Fatalf("state before readiness = %s, want waiting_for_ccu", s)
	}

	f.ready.Store(true)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	if got := initsAtHook.Load(); got != 0 {
		t.Fatalf("BeforeRegister ran with %d inits already sent, want 0", got)
	}
	phases := eventsOf[ReadinessChanged](w)
	if len(phases) != 2 || phases[0].Phase != ReadinessWaiting || phases[1].Phase != ReadinessReady {
		t.Fatalf("readiness phases = %+v", phases)
	}
	want := []State{StateWaitingForCCU, StateRegistering, StateConnected}
	if got := w.states("HmIP-RF"); !slices.Equal(got, want) {
		t.Fatalf("states = %v, want %v", got, want)
	}
}

func TestRegistrationDeinitsThenInitsWithTheRoutedURLAndID(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	r := newReceiver(t)
	cfg := testConfig(t, f, r, callback.Unimplemented{}, nil)
	cfg.InstanceID = "inst"
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))

	wantURL, _ := r.XMLRPCURL("127.0.0.1", "test")
	log := f.proc("HmIP-RF").callLog()
	if len(log) < 2 || log[0] != "deinit "+wantURL || log[1] != "init "+wantURL+" inst-test-HmIP-RF" {
		t.Fatalf("calls = %q, want deinit then init on %s", log, wantURL)
	}
}

func TestPongIsConsumedAndEventsReachTheHandler(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	rec := &recorder{}
	c := startConn(t, testConfig(t, f, newReceiver(t), rec, nil))
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	eventually(t, "a ping", func() bool { return f.proc("HmIP-RF").count("ping ") >= 2 })

	f.proc("HmIP-RF").sendEvent(t, "0001:1", "STATE", value.Bool(true))
	eventually(t, "event", func() bool { return len(rec.list()) == 1 })
	for _, e := range rec.list() {
		if strings.Contains(e, "PONG") {
			t.Fatalf("PONG reached the handler: %q", e)
		}
	}
	if got := rec.list()[0]; got != "test-HmIP-RF 0001:1 STATE" {
		t.Fatalf("event = %q", got)
	}
}

func TestHealthyInterfaceStaysConnected(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	c := startConn(t, testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w))
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	// Ten check intervals: every ping is answered by its PONG.
	eventually(t, "ten pings", func() bool { return f.proc("HmIP-RF").count("ping ") >= 10 })
	if lost := eventsOf[ConnectionLost](w); len(lost) != 0 {
		t.Fatalf("healthy interface lost: %+v", lost)
	}
	if missed := eventsOf[PongMissed](w); len(missed) > 1 {
		t.Fatalf("PONGs reported missing on a healthy interface: %+v", missed)
	}
}

func TestDroppedRegistrationIsNoticedAndRecovered(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	var reconnected atomic.Value
	cfg.Hooks.AfterReconnect = func(_ context.Context, iface string) error {
		reconnected.Store(iface)
		return nil
	}
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))

	p := f.proc("HmIP-RF")
	p.forget()
	eventually(t, "lost", func() bool { return len(eventsOf[ConnectionLost](w)) == 1 })
	lost := eventsOf[ConnectionLost](w)[0]
	if !strings.Contains(lost.Reason, "no PONG for 3") || lost.Cause != CausePongMissed || lost.Err != nil {
		t.Fatalf("lost = %+v", lost)
	}
	assertLossCause(t, w, "HmIP-RF", CausePongMissed)
	eventually(t, "re-registered", func() bool { return len(p.registrations()) == 1 })
	eventually(t, "connected again", func() bool { return len(eventsOf[RecoveryCompleted](w)) == 1 })
	if got, _ := reconnected.Load().(string); got != "HmIP-RF" {
		t.Fatalf("AfterReconnect got %q", got)
	}
	want := []Stage{StageReadiness, StageProbe, StageRegister, StageAfterReconnect}
	stages := eventsOf[RecoveryStageChanged](w)
	got := make([]Stage, 0, len(stages))
	for _, e := range stages {
		got = append(got, e.Stage)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("stages = %v, want %v", got, want)
	}
	if s := w.states("HmIP-RF"); !slices.Equal(s[len(s)-2:], []State{StateReconnecting, StateConnected}) {
		t.Fatalf("states = %v", s)
	}
}

// The negative control of the PONG check: without it, the same dropped
// registration goes unnoticed.
func TestDroppedRegistrationGoesUnnoticedWithoutPongCheck(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	cfg.Policy.Supervision.MissedPongs = -1
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	f.proc("HmIP-RF").forget()
	start := f.proc("HmIP-RF").count("ping ")
	eventually(t, "eight pings", func() bool { return f.proc("HmIP-RF").count("ping ")-start >= 8 })
	if lost := eventsOf[ConnectionLost](w); len(lost) != 0 {
		t.Fatalf("lost without the PONG check: %+v", lost)
	}
}

func TestForeignPongIsNotTakenAsOwn(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	c := startConn(t, testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w))
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	p := f.proc("HmIP-RF")
	// The process still calls back, but only with other clients' PONGs:
	// those stamp the callback clock, so the freshness fallback is what
	// must catch it, not the PONG count.
	p.foreignPong.Store(true)
	time.Sleep(300 * time.Millisecond)
	if missed := eventsOf[PongMissed](w); len(missed) == 0 {
		t.Fatal("a foreign PONG was taken for this connection's own")
	}
}

func TestSilentProcessIsLostByFreshness(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	cfg.Policy.Supervision.MissedPongs = 1000
	cfg.Policy.Supervision.CallbackFreshness = 150 * time.Millisecond
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	f.proc("HmIP-RF").silent.Store(true)
	eventually(t, "lost", func() bool { return len(eventsOf[ConnectionLost](w)) > 0 })
	if l := eventsOf[ConnectionLost](w)[0]; !strings.HasPrefix(l.Reason, "no callback for") || l.Cause != CauseCallbackSilence {
		t.Fatalf("lost = %+v", l)
	}
	assertLossCause(t, w, "HmIP-RF", CauseCallbackSilence)
}

func TestDownProcessFailsAfterMaxAttemptsAndHeartbeatRecovers(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	c := startConn(t, testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w))
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))

	p := f.proc("HmIP-RF")
	p.down.Store(true)
	eventually(t, "failed", stateIs(c, "HmIP-RF", StateFailed))
	lost := eventsOf[ConnectionLost](w)
	if len(lost) != 1 || !strings.HasPrefix(lost[0].Reason, "ping failed") || lost[0].Cause != CausePingFailed ||
		lost[0].Err == nil || lost[0].Reason != "ping failed: "+lost[0].Err.Error() {
		t.Fatalf("lost = %+v", lost)
	}
	assertLossCause(t, w, "HmIP-RF", CausePingFailed)
	var toFailed []StateChanged
	for _, sc := range eventsOf[StateChanged](w) {
		if sc.To == StateFailed {
			toFailed = append(toFailed, sc)
		}
	}
	if len(toFailed) != 1 || toFailed[0].Cause != CauseRecoveryExhausted || toFailed[0].Err == nil ||
		toFailed[0].Reason != toFailed[0].Err.Error() {
		t.Fatalf("transition to failed = %+v", toFailed)
	}
	failed := eventsOf[RecoveryFailed](w)
	if len(failed) != 1 || failed[0].Attempts != 3 {
		t.Fatalf("recovery failed = %+v", failed)
	}
	attempts := eventsOf[RecoveryAttempted](w)
	if len(attempts) < 3 || attempts[0].Stage != StageProbe || attempts[0].NextDelay != 10*time.Millisecond ||
		attempts[1].NextDelay != 20*time.Millisecond || attempts[2].NextDelay != 0 {
		t.Fatalf("attempts = %+v", attempts)
	}

	_, err := c.Interface("HmIP-RF")
	if err != nil {
		t.Fatal(err)
	}
	p.down.Store(false)
	eventually(t, "connected after heartbeat", stateIs(c, "HmIP-RF", StateConnected))
}

func TestCallsFailFastUntilRegistered(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	f.ready.Store(false)
	c := startConn(t, testConfig(t, f, newReceiver(t), callback.Unimplemented{}, nil))
	pc, err := c.Interface("hmip-rf")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = pc.GetValue(context.Background(), "0001:1", "STATE")
	if !errors.Is(err, ErrNotConnected) || !errors.Is(err, hmrpc.ErrNoConnection) {
		t.Fatalf("err = %v, want ErrNotConnected wrapping ErrNoConnection", err)
	}
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Fatalf("refusal took %s", d)
	}
	if _, err := c.Interface("nope"); !errors.Is(err, ErrUnknownInterface) {
		t.Fatalf("unknown interface err = %v", err)
	}
}

func TestInterfaceMissingFromTheCCUListIsLost(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF", "BidCos-RF")
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	cfg.Credentials = &Credentials{Username: "u", Password: "p"}
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "BidCos-RF", StateConnected))
	ic, _ := c.find("bidcos-rf")
	eventually(t, "listed once", func() bool {
		ic.mu.Lock()
		defer ic.mu.Unlock()
		return ic.listed
	})
	f.setListed("hmip-rf")
	eventually(t, "lost", func() bool { return len(eventsOf[ConnectionLost](w)) > 0 })
	l := eventsOf[ConnectionLost](w)[0]
	if l.Interface != "BidCos-RF" || !strings.Contains(l.Reason, "interface list") || l.Cause != CauseNotListed {
		t.Fatalf("lost = %+v", l)
	}
}

func TestReGaLivenessReportsChangesOnly(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	cfg.Policy.Supervision.ReGaLivenessInterval = 20 * time.Millisecond
	startConn(t, cfg)
	eventually(t, "first verdict", func() bool { return len(eventsOf[ReGaLivenessChanged](w)) == 1 })
	time.Sleep(80 * time.Millisecond)
	f.ready.Store(false)
	eventually(t, "dead", func() bool { return len(eventsOf[ReGaLivenessChanged](w)) == 2 })
	f.ready.Store(true)
	eventually(t, "alive", func() bool { return len(eventsOf[ReGaLivenessChanged](w)) == 3 })
	got := eventsOf[ReGaLivenessChanged](w)
	if !got[0].Alive || got[1].Alive || !got[2].Alive || got[1].Reason == "" {
		t.Fatalf("liveness = %+v", got)
	}
}

func TestAfterReconnectFailureRetriesTheAttempt(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	var calls atomic.Int64
	cfg.Hooks.AfterReconnect = func(context.Context, string) error {
		if calls.Add(1) == 1 {
			return errHook
		}
		return nil
	}
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	if err := c.Reconnect("HmIP-RF"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "recovered", func() bool { return len(eventsOf[RecoveryCompleted](w)) == 1 })
	if got := eventsOf[RecoveryCompleted](w)[0].Attempts; got != 2 {
		t.Fatalf("attempts = %d, want 2", got)
	}
	hf := eventsOf[HookFailed](w)
	if len(hf) != 1 || hf[0].Hook != "AfterReconnect" || !errors.Is(hf[0].Err, errHook) {
		t.Fatalf("hook failed = %+v", hf)
	}
}

func TestBeforeRegisterFailureStillRegisters(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	cfg.Hooks.BeforeRegister = func(context.Context) error { return errHook }
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	if hf := eventsOf[HookFailed](w); len(hf) != 1 || hf[0].Hook != "BeforeRegister" {
		t.Fatalf("hook failed = %+v", hf)
	}
}

func TestBootTimeoutRegistersAnyway(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	f.ready.Store(false)
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	cfg.Policy.Readiness.BootTimeout = 50 * time.Millisecond
	c := startConn(t, cfg)
	eventually(t, "timed out", func() bool {
		for _, e := range eventsOf[ReadinessChanged](w) {
			if e.Phase == ReadinessTimedOut {
				return true
			}
		}
		return false
	})
	// The process serves although ReGa does not: the first registration
	// succeeds.
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
}

func TestFailedFirstRegistrationRecoversWithoutAfterReconnect(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	f.proc("HmIP-RF").down.Store(true)
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	var hook atomic.Int64
	cfg.Hooks.AfterReconnect = func(context.Context, string) error { hook.Add(1); return nil }
	c := startConn(t, cfg)
	eventually(t, "reconnecting", func() bool { return len(eventsOf[RecoveryStarted](w)) == 1 })
	if rs := eventsOf[RecoveryStarted](w)[0]; rs.Cause != CauseRegistrationFailed || rs.Err == nil {
		t.Fatalf("recovery started = %+v", rs)
	}
	f.proc("HmIP-RF").down.Store(false)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	if n := hook.Load(); n != 0 {
		t.Fatalf("AfterReconnect ran %d times for an interface never connected before", n)
	}
	if lost := eventsOf[ConnectionLost](w); len(lost) != 0 {
		t.Fatalf("ConnectionLost for an interface never connected: %+v", lost)
	}
}

func TestCloseDeinitsDeregistersAndStopsEveryGoroutine(t *testing.T) {
	before := runtime.NumGoroutine()
	f := newFakeCCU(t, "HmIP-RF", "BidCos-RF")
	r := newReceiver(t)
	w := &watch{}
	cfg := testConfig(t, f, r, callback.Unimplemented{}, w)
	cfg.Credentials = &Credentials{Username: "u", Password: "p"}
	cfg.Policy.Supervision.ReGaLivenessInterval = 20 * time.Millisecond
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	eventually(t, "connected", func() bool {
		return c.States()["HmIP-RF"] == StateConnected && c.States()["BidCos-RF"] == StateConnected
	})
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for _, n := range []string{"HmIP-RF", "BidCos-RF"} {
		if regs := f.proc(n).registrations(); len(regs) != 0 {
			t.Fatalf("%s still registered after Close: %v", n, regs)
		}
		if s, _ := c.State(n); s != StateStopped {
			t.Fatalf("%s state = %s", n, s)
		}
	}
	if st := r.Stats(); len(st.XMLRPCRoutes) != 0 {
		t.Fatalf("route left: %v", st.XMLRPCRoutes)
	}
	if err := c.Start(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("Start after Close = %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close = %v", err)
	}
	f.web.CloseClientConnections()
	for _, p := range f.procs {
		p.srv.CloseClientConnections()
	}
	eventually(t, "goroutines back", func() bool {
		// The receiver, the fake's servers and the HTTP clients' idle
		// connections keep some; the connection's own must be gone.
		return runtime.NumGoroutine() <= before+12
	})
}

func TestStartTwiceAndRouteClash(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	r := newReceiver(t)
	c := startConn(t, testConfig(t, f, r, callback.Unimplemented{}, nil))
	if err := c.Start(context.Background()); !errors.Is(err, ErrStarted) {
		t.Fatalf("second Start = %v", err)
	}
	c2, err := New(testConfig(t, f, r, callback.Unimplemented{}, nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := c2.Start(context.Background()); err == nil {
		t.Fatal("a second connection under the same name got the route")
	}
}

func TestStartContextEndStopsTheConnection(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	ctx, cancel := context.WithCancel(context.Background())
	c, err := New(testConfig(t, f, newReceiver(t), callback.Unimplemented{}, nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	cancel()
	n := f.proc("HmIP-RF").count("ping ")
	time.Sleep(150 * time.Millisecond)
	if got := f.proc("HmIP-RF").count("ping "); got > n+1 {
		t.Fatalf("pings after the start context ended: %d -> %d", n, got)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestInterfaceNeverListedIsNotJudgedByTheList(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF", "BidCos-RF")
	f.setListed("HmIP-RF")
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	cfg.Credentials = &Credentials{Username: "u", Password: "p"}
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "BidCos-RF", StateConnected))
	start := f.proc("BidCos-RF").count("ping ")
	eventually(t, "five checks", func() bool { return f.proc("BidCos-RF").count("ping ")-start >= 5 })
	if lost := eventsOf[ConnectionLost](w); len(lost) != 0 {
		t.Fatalf("an interface the list never named was lost: %+v", lost)
	}
}

func TestCloseDuringInitDeinitsThePendingURL(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	p := f.proc("HmIP-RF")
	p.initDelay.Store(int64(500 * time.Millisecond))
	r := newReceiver(t)
	cfg := testConfig(t, f, r, callback.Unimplemented{}, nil)
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	eventually(t, "init in flight", func() bool { return p.count("init ") == 1 })
	_ = c.Close()
	u, _ := r.XMLRPCURL("127.0.0.1", "test")
	log := p.callLog()
	i := slices.Index(log, "init "+u+" test-HmIP-RF")
	if i < 0 || !slices.Contains(log[i+1:], "deinit "+u) {
		t.Fatalf("no deinit after the cut-short init: %q", log)
	}
}

func TestReconnectBeforeBootIsNotALoss(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	f.ready.Store(false)
	w := &watch{}
	c := startConn(t, testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w))
	if err := c.Reconnect("HmIP-RF"); err != nil {
		t.Fatal(err)
	}
	f.ready.Store(true)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	time.Sleep(120 * time.Millisecond)
	if lost := eventsOf[ConnectionLost](w); len(lost) != 0 {
		t.Fatalf("a reconnect requested before boot dropped the first registration: %+v", lost)
	}
}

// TestInterfaceThatStaysUnlistedIsLostOnce: a process that registers again
// although the list left it out is there, whatever the list says.
func TestInterfaceThatStaysUnlistedIsLostOnce(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF", "BidCos-RF")
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	cfg.Credentials = &Credentials{Username: "u", Password: "p"}
	c := startConn(t, cfg)
	waitListed(t, c, "BidCos-RF")
	f.setListed("HmIP-RF")
	eventually(t, "recovered", func() bool { return len(eventsOf[RecoveryCompleted](w)) > 0 })
	pings := f.proc("BidCos-RF").count("ping")
	eventually(t, "five more checks", func() bool { return f.proc("BidCos-RF").count("ping") >= pings+5 })
	if l := eventsOf[ConnectionLost](w); len(l) != 1 {
		t.Fatalf("losses = %+v, want one", l)
	}
	f.setListed("HmIP-RF", "BidCos-RF")
	waitListed(t, c, "BidCos-RF")
	f.setListed("HmIP-RF")
	eventually(t, "lost after it was listed again", func() bool { return len(eventsOf[ConnectionLost](w)) == 2 })
}

// TestEmptyInterfaceListIsNoVerdict: the CCU also answers an empty list when
// it cannot read its interface file.
func TestEmptyInterfaceListIsNoVerdict(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	cfg.Credentials = &Credentials{Username: "u", Password: "p"}
	c := startConn(t, cfg)
	waitListed(t, c, "HmIP-RF")
	f.setListed()
	pings := f.proc("HmIP-RF").count("ping")
	eventually(t, "five more checks", func() bool { return f.proc("HmIP-RF").count("ping") >= pings+5 })
	if l := eventsOf[ConnectionLost](w); len(l) != 0 {
		t.Fatalf("losses = %+v, want none", l)
	}
}

// waitListed waits until the interface is connected and the list probe has
// seen it.
func waitListed(t *testing.T, c *Connection, name string) {
	t.Helper()
	ic, ok := c.find(name)
	if !ok {
		t.Fatalf("no interface %s", name)
	}
	eventually(t, name+" connected and listed", func() bool {
		ic.mu.Lock()
		defer ic.mu.Unlock()
		return ic.listed && ic.state == StateConnected
	})
}
