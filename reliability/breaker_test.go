// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package reliability

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
)

// fakeClock is a settable clock for the breaker's open timeout.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{t: time.Unix(1_700_000_000, 0)} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

var errWire = fmt.Errorf("dial: %w", hmrpc.ErrNoConnection)

func newTestBreaker(cfg BreakerConfig) (*Breaker, *fakeClock) {
	b := NewBreaker(cfg)
	clk := newFakeClock()
	b.now = clk.Now
	return b, clk
}

func fail(err error) func(context.Context) error {
	return func(context.Context) error { return err }
}

func ok(context.Context) error { return nil }

func TestBreakerOpensAfterThresholdWireFailures(t *testing.T) {
	t.Parallel()
	b, _ := newTestBreaker(BreakerConfig{FailureThreshold: 3, OpenTimeout: time.Minute, SuccessesToClose: 1})
	ctx := context.Background()
	for i := range 2 {
		_ = b.Do(ctx, PriorityLow, fail(errWire))
		if got := b.State(); got != StateClosed {
			t.Fatalf("after %d failures: state %v, want closed", i+1, got)
		}
	}
	_ = b.Do(ctx, PriorityLow, fail(errWire))
	if got := b.State(); got != StateOpen {
		t.Fatalf("after 3 failures: state %v, want open", got)
	}
	called := false
	err := b.Do(ctx, PriorityLow, func(context.Context) error { called = true; return nil })
	if !errors.Is(err, ErrCircuitOpen) || called {
		t.Fatalf("open breaker: err %v, called %v; want ErrCircuitOpen without a call", err, called)
	}
	s := b.Stats()
	if s.Opened != 1 || s.Rejected != 1 || s.Requests != 4 || s.LastOpened.IsZero() {
		t.Fatalf("stats %+v", s)
	}
}

func TestBreakerSuccessResetsFailureCount(t *testing.T) {
	t.Parallel()
	b, _ := newTestBreaker(BreakerConfig{FailureThreshold: 2})
	ctx := context.Background()
	_ = b.Do(ctx, PriorityLow, fail(errWire))
	_ = b.Do(ctx, PriorityLow, ok)
	_ = b.Do(ctx, PriorityLow, fail(errWire))
	if got := b.State(); got != StateClosed {
		t.Fatalf("state %v, want closed: failures were not consecutive", got)
	}
}

// TestBreakerIgnoresAnswersAndCallerErrors pins the failure attribution:
// only a failure of the link counts. A fault is an answer, so the remote
// is reachable however often it answers with one.
func TestBreakerIgnoresAnswersAndCallerErrors(t *testing.T) {
	t.Parallel()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	cases := []struct {
		name string
		ctx  context.Context
		err  error
	}{
		{"transient fault", context.Background(), &hmrpc.Fault{Code: hmrpc.FaultGeneral, Message: "x"}},
		{"permanent fault", context.Background(), &hmrpc.Fault{Code: hmrpc.FaultInvalidParameter, Message: "x"}},
		{"duty cycle fault", context.Background(), &hmrpc.Fault{Code: hmrpc.FaultDutyCycle}},
		{"malformed reply", context.Background(), hmrpc.ErrMalformed},
		{"unsupported", context.Background(), hmrpc.ErrUnsupported},
		{"auth", context.Background(), hmrpc.ErrAuthFailure},
		{"permission", context.Background(), hmrpc.ErrPermissionDenied},
		{"unencodable", context.Background(), hmrpc.ErrUnencodableString},
		{"queue full", context.Background(), ErrQueueFull},
		{"throttle closed", context.Background(), ErrThrottleClosed},
		{"superseded", context.Background(), ErrSuperseded},
		{"coalescer cleared", context.Background(), ErrCoalescerCleared},
		{"own rejection", context.Background(), ErrCircuitOpen},
		{"caller cancelled", cancelled, fmt.Errorf("%w: %w", context.Canceled, hmrpc.ErrNoConnection)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if IsWireFailure(tc.ctx, tc.err) {
				t.Fatalf("IsWireFailure(%v) = true, want false", tc.err)
			}
			b, _ := newTestBreaker(BreakerConfig{FailureThreshold: 1})
			_ = b.Do(tc.ctx, PriorityLow, fail(tc.err))
			if got := b.State(); got != StateClosed {
				t.Fatalf("breaker %v after %v, want closed", got, tc.err)
			}
		})
	}
}

func TestBreakerCountsWireFailures(t *testing.T) {
	t.Parallel()
	for _, err := range []error{
		errWire,
		fmt.Errorf("read: %w", hmrpc.ErrReplyLost),
		hmrpc.ErrInternalBackendException,
		errors.New("unclassified"),
		// A transport deadline with the caller's context still live is a
		// real timeout.
		fmt.Errorf("%w: %w", context.DeadlineExceeded, hmrpc.ErrNoConnection),
	} {
		if !IsWireFailure(context.Background(), err) {
			t.Errorf("IsWireFailure(%v) = false, want true", err)
		}
	}
	if IsWireFailure(context.Background(), nil) {
		t.Error("IsWireFailure(nil) = true")
	}
}

func TestBreakerHalfOpenProbeAndClose(t *testing.T) {
	t.Parallel()
	b, clk := newTestBreaker(BreakerConfig{FailureThreshold: 1, OpenTimeout: 30 * time.Second, SuccessesToClose: 2})
	ctx := context.Background()
	_ = b.Do(ctx, PriorityLow, fail(errWire))
	clk.Advance(29 * time.Second)
	if got := b.State(); got != StateOpen {
		t.Fatalf("before timeout: %v", got)
	}
	clk.Advance(time.Second)
	if got := b.State(); got != StateHalfOpen {
		t.Fatalf("after timeout: %v", got)
	}
	_ = b.Do(ctx, PriorityLow, ok)
	if got := b.State(); got != StateHalfOpen {
		t.Fatalf("after one success: %v, want half-open", got)
	}
	_ = b.Do(ctx, PriorityLow, ok)
	if got := b.State(); got != StateClosed {
		t.Fatalf("after two successes: %v, want closed", got)
	}
}

func TestBreakerHalfOpenFailureReopens(t *testing.T) {
	t.Parallel()
	b, clk := newTestBreaker(BreakerConfig{FailureThreshold: 1, OpenTimeout: time.Second})
	ctx := context.Background()
	_ = b.Do(ctx, PriorityLow, fail(errWire))
	clk.Advance(time.Second)
	_ = b.Do(ctx, PriorityLow, fail(errWire))
	if got := b.State(); got != StateOpen {
		t.Fatalf("failed probe: %v, want open", got)
	}
	if b.Stats().Opened != 2 {
		t.Fatalf("opened %d, want 2", b.Stats().Opened)
	}
}

func TestBreakerHalfOpenAllowsOneProbe(t *testing.T) {
	t.Parallel()
	b, clk := newTestBreaker(BreakerConfig{FailureThreshold: 1, OpenTimeout: time.Second})
	ctx := context.Background()
	_ = b.Do(ctx, PriorityLow, fail(errWire))
	clk.Advance(time.Second)

	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- b.Do(ctx, PriorityLow, func(context.Context) error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered
	if err := b.Do(ctx, PriorityLow, ok); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("second probe: %v, want ErrCircuitOpen", err)
	}
	if err := b.Do(ctx, PriorityCritical, ok); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("critical while probe in flight: %v, want ErrCircuitOpen", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := b.Do(ctx, PriorityLow, ok); err != nil {
		t.Fatalf("probe slot not released: %v", err)
	}
}

func TestBreakerCriticalProbesOpenCircuitOnce(t *testing.T) {
	t.Parallel()
	b, _ := newTestBreaker(BreakerConfig{FailureThreshold: 1, OpenTimeout: time.Hour})
	ctx := context.Background()
	_ = b.Do(ctx, PriorityLow, fail(errWire))

	if err := b.Do(ctx, PriorityHigh, ok); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("high priority: %v, want ErrCircuitOpen", err)
	}
	called := false
	if err := b.Do(ctx, PriorityCritical, func(context.Context) error { called = true; return nil }); err != nil || !called {
		t.Fatalf("critical: err %v called %v", err, called)
	}
	if got := b.State(); got != StateOpen {
		t.Fatalf("critical success closed the breaker: %v", got)
	}
	_ = b.Do(ctx, PriorityCritical, fail(errWire))
	if got := b.State(); got != StateOpen {
		t.Fatalf("after failed critical probe: %v", got)
	}
}

func TestBreakerStateChangesPublishedInOrder(t *testing.T) {
	t.Parallel()
	b, clk := newTestBreaker(BreakerConfig{FailureThreshold: 1, OpenTimeout: time.Second, SuccessesToClose: 1})
	var (
		mu  sync.Mutex
		got []string
	)
	b.OnStateChange(func(from, to State) {
		mu.Lock()
		got = append(got, from.String()+">"+to.String())
		mu.Unlock()
	})
	b.OnStateChange(func(State, State) { panic("listener panics") })
	b.OnStateChange(nil)
	ctx := context.Background()
	_ = b.Do(ctx, PriorityLow, fail(errWire))
	clk.Advance(time.Second)
	_ = b.Do(ctx, PriorityLow, fail(errWire)) // half-open, probe fails
	clk.Advance(time.Second)
	_ = b.Do(ctx, PriorityLow, ok)
	_ = b.Do(ctx, PriorityLow, fail(errWire))
	b.Reset()
	b.Reset() // no change, no notice
	want := []string{
		"closed>open", "open>half-open", "half-open>open",
		"open>half-open", "half-open>closed", "closed>open", "open>closed",
	}
	mu.Lock()
	defer mu.Unlock()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("transitions\n got %v\nwant %v", got, want)
	}
	if !b.Stats().LastOpened.IsZero() {
		t.Fatal("Reset kept LastOpened")
	}
}

func TestBreakerWaitForRecovery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	b := NewBreaker(BreakerConfig{FailureThreshold: 1, OpenTimeout: time.Hour})
	if b.WaitForRecovery(ctx, time.Now().Add(time.Hour)) {
		t.Fatal("closed breaker: waited")
	}
	_ = b.Do(ctx, PriorityLow, fail(errWire))

	// Woken by a state change.
	done := make(chan bool, 1)
	go func() { done <- b.WaitForRecovery(ctx, time.Now().Add(time.Hour)) }()
	waitFor(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return len(b.wakers) == 1
	})
	b.Reset()
	if !<-done {
		t.Fatal("WaitForRecovery = false after waiting")
	}

	// Bounded by the deadline.
	_ = b.Do(ctx, PriorityLow, fail(errWire))
	start := time.Now()
	b.WaitForRecovery(ctx, time.Now().Add(10*time.Millisecond))
	if time.Since(start) > time.Second {
		t.Fatal("deadline not honoured")
	}

	// Bounded by ctx.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	b.WaitForRecovery(cctx, time.Now().Add(time.Hour))

	// Bounded by the end of the open timeout, which nothing else signals.
	short := NewBreaker(BreakerConfig{FailureThreshold: 1, OpenTimeout: 20 * time.Millisecond})
	_ = short.Do(ctx, PriorityLow, fail(errWire))
	start = time.Now()
	short.WaitForRecovery(ctx, time.Now().Add(time.Hour))
	if time.Since(start) > time.Second {
		t.Fatal("open timeout did not bound the wait")
	}
	if got := short.State(); got != StateHalfOpen {
		t.Fatalf("after the wait: %v, want half-open", got)
	}
}

func TestBreakerDefaultsAndStrings(t *testing.T) {
	t.Parallel()
	b := NewBreaker(BreakerConfig{})
	if b.cfg != DefaultPolicy().Breaker {
		t.Fatalf("zero config: %+v", b.cfg)
	}
	for s, want := range map[State]string{StateClosed: "closed", StateOpen: "open", StateHalfOpen: "half-open", State(9): "unknown"} {
		if s.String() != want {
			t.Errorf("%d: %q", s, s.String())
		}
	}
}

func TestBreakerConcurrentUse(t *testing.T) {
	t.Parallel()
	b := NewBreaker(BreakerConfig{FailureThreshold: 3, OpenTimeout: time.Millisecond})
	var n atomic.Int64
	b.OnStateChange(func(State, State) { n.Add(1) })
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			for j := range 50 {
				if (i+j)%3 == 0 {
					_ = b.Do(context.Background(), PriorityLow, fail(errWire))
				} else {
					_ = b.Do(context.Background(), PriorityLow, ok)
				}
			}
		})
	}
	wg.Wait()
	_ = b.Stats()
}

// waitFor polls cond until it holds or a second has passed.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestBreakerProbeSlotSurvivesAPanic: a panic says nothing about the remote,
// so it neither opens nor closes the breaker, but the next call may probe.
func TestBreakerProbeSlotSurvivesAPanic(t *testing.T) {
	t.Parallel()
	b, clk := newTestBreaker(BreakerConfig{FailureThreshold: 1, OpenTimeout: time.Second})
	ctx := context.Background()
	_ = b.Do(ctx, PriorityLow, fail(errWire))
	clk.Advance(time.Second)
	func() {
		defer func() {
			if recover() == nil {
				t.Error("the panic was swallowed")
			}
		}()
		_ = b.Do(ctx, PriorityLow, func(context.Context) error { panic("boom") })
	}()
	if got := b.State(); got != StateHalfOpen {
		t.Fatalf("state after the panic = %v, want half-open", got)
	}
	if err := b.Do(ctx, PriorityLow, ok); err != nil {
		t.Fatalf("call after the panic: %v", err)
	}
}
