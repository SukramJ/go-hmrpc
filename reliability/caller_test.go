// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from aiohomematic, Copyright 2021-2026 SukramJ and Daniel Perna, MIT.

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
	"sukramj.dev/go-hmrpc/value"
)

// callerFunc adapts a function to hmrpc.Caller.
type callerFunc func(ctx context.Context, method string, params ...value.Value) (value.Value, error)

func (f callerFunc) Call(ctx context.Context, method string, params ...value.Value) (value.Value, error) {
	return f(ctx, method, params...)
}

// fastPolicy is DefaultPolicy with millisecond timings.
func fastPolicy() Policy {
	p := DefaultPolicy()
	p.Breaker.OpenTimeout = time.Hour
	p.Retry.Initial = time.Millisecond
	p.Retry.Max = 2 * time.Millisecond
	p.Retry.DutyCycleDelay = time.Millisecond
	p.Retry.TransmissionPendingDelay = time.Millisecond
	p.Retry.RecoveryWait = 5 * time.Millisecond
	return p
}

// TestCallerSendsLostReplyWriteOnce pins the lost-reply rule end to end:
// a setValue whose reply was lost may have switched the device, so it is
// not sent again; a getValue is.
func TestCallerSendsLostReplyWriteOnce(t *testing.T) {
	t.Parallel()
	calls := map[string]int{}
	var mu sync.Mutex
	next := callerFunc(func(_ context.Context, method string, _ ...value.Value) (value.Value, error) {
		mu.Lock()
		defer mu.Unlock()
		calls[method]++
		if calls[method] == 1 {
			return nil, hmrpc.WithContext(fmt.Errorf("read: %w", hmrpc.ErrReplyLost), hmrpc.Context{Method: method})
		}
		return value.Bool(true), nil
	})
	c := Wrap(next, WithPolicy(fastPolicy()))
	ctx := context.Background()
	if _, err := c.Call(ctx, "setValue", value.String("A:1"), value.String("STATE"), value.Bool(true)); !errors.Is(err, hmrpc.ErrReplyLost) {
		t.Fatalf("setValue: %v, want ErrReplyLost", err)
	}
	if _, err := c.Call(ctx, "getValue", value.String("A:1"), value.String("STATE")); err != nil {
		t.Fatalf("getValue: %v", err)
	}
	if calls["setValue"] != 1 || calls["getValue"] != 2 {
		t.Fatalf("calls %v, want setValue once, getValue twice", calls)
	}
}

func TestCallerCoalescesIdenticalReadsOnly(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	var reads, writes atomic.Int64
	next := callerFunc(func(_ context.Context, method string, _ ...value.Value) (value.Value, error) {
		if method == "getParamset" {
			reads.Add(1)
		} else {
			writes.Add(1)
		}
		<-release
		return value.Int(1), nil
	})
	var hooked atomic.Int64
	p := fastPolicy()
	p.Throttle.Read.MaxInFlight = 4
	p.Throttle.Write.MaxInFlight = 4
	c := Wrap(next, WithPolicy(p), WithCoalesceHook(func(string, int) { hooked.Add(1) }))
	ctx := context.Background()
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			if _, err := c.Call(ctx, "getParamset", value.String("A:1"), value.String("VALUES")); err != nil {
				t.Error(err)
			}
		})
		wg.Go(func() {
			if _, err := c.Call(ctx, "putParamset", value.String("A:1"), value.String("VALUES"), value.Struct{}); err != nil {
				t.Error(err)
			}
		})
	}
	waitFor(t, func() bool { return c.Stats().Coalescer.Total == 3 && writes.Load() == 3 })
	close(release)
	wg.Wait()
	if reads.Load() != 1 || writes.Load() != 3 || hooked.Load() != 2 {
		t.Fatalf("reads %d writes %d hooks %d; want 1, 3, 2", reads.Load(), writes.Load(), hooked.Load())
	}
}

func TestCallerBreakerOpensOnWireFailuresNotOnFaults(t *testing.T) {
	t.Parallel()
	var mode atomic.Int64 // 0 fault, 1 wire failure, 2 success
	var sent atomic.Int64
	next := callerFunc(func(_ context.Context, _ string, _ ...value.Value) (value.Value, error) {
		sent.Add(1)
		switch mode.Load() {
		case 0:
			return nil, &hmrpc.Fault{Code: hmrpc.FaultGeneral, Message: "device unreachable"}
		case 1:
			return nil, errWire
		default:
			return value.Bool(true), nil
		}
	})
	p := fastPolicy()
	p.Breaker.FailureThreshold = 2
	p.Retry.MaxAttempts = 1
	var changes []string
	c := Wrap(next, WithPolicy(p), WithStateListener(func(from, to State) { changes = append(changes, to.String()) }))
	ctx := context.Background()
	for range 5 {
		_, _ = c.Call(ctx, "setValue")
	}
	if got := c.Breaker().State(); got != StateClosed {
		t.Fatalf("after faults: %v, want closed", got)
	}
	mode.Store(1)
	for range 2 {
		_, _ = c.Call(ctx, "setValue")
	}
	if got := c.Breaker().State(); got != StateOpen {
		t.Fatalf("after wire failures: %v, want open", got)
	}
	mode.Store(2)
	before := sent.Load()
	if _, err := c.Call(ctx, "setValue"); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("open: %v", err)
	}
	if sent.Load() != before {
		t.Fatal("rejected call was sent")
	}
	// Control methods pass an open breaker.
	if _, err := c.Call(ctx, "init", value.String("http://x"), value.String("id")); err != nil {
		t.Fatalf("init through open breaker: %v", err)
	}
	// So does one critical probe.
	if _, err := c.Call(WithCallOptions(ctx, CallOptions{Priority: PriorityCritical}), "setValue"); err != nil {
		t.Fatalf("critical: %v", err)
	}
	if fmt.Sprint(changes) != "[open]" {
		t.Fatalf("listener heard %v", changes)
	}
}

func TestCallerRetriesThroughThePolicy(t *testing.T) {
	t.Parallel()
	var n atomic.Int64
	next := callerFunc(func(context.Context, string, ...value.Value) (value.Value, error) {
		switch n.Add(1) {
		case 1:
			return nil, &hmrpc.Fault{Code: hmrpc.FaultDutyCycle}
		case 2:
			return nil, errWire
		default:
			return value.Int(7), nil
		}
	})
	c := Wrap(next, WithPolicy(fastPolicy()))
	v, err := c.Call(context.Background(), "getValue")
	if err != nil || v != value.Int(7) {
		t.Fatalf("%v %v", v, err)
	}
	if s := c.Stats(); s.Retry.Retries != 2 || s.Retry.Succeeded != 1 || s.Breaker.Requests != 1 {
		t.Fatalf("stats %+v", s)
	}
}

// TestCallerWaitsForBreakerRecovery: an attempt chain that finds the
// breaker opened by other calls waits for it instead of sending again.
func TestCallerWaitsForBreakerRecovery(t *testing.T) {
	t.Parallel()
	var c *Caller
	var n atomic.Int64
	next := callerFunc(func(context.Context, string, ...value.Value) (value.Value, error) {
		if n.Add(1) == 1 {
			// Another call has meanwhile found the link dead.
			for range 5 {
				c.Breaker().record(context.Background(), errWire, nil)
			}
			return nil, errWire
		}
		return value.Int(1), nil
	})
	c = Wrap(next, WithPolicy(fastPolicy()))
	if _, err := c.Call(context.Background(), "getValue"); err != nil {
		t.Fatal(err)
	}
	if s := c.Stats(); s.Retry.RecoveryWaits != 1 {
		t.Fatalf("stats %+v", s.Retry)
	}
}

func TestCallerSupersedeAndPurge(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	next := callerFunc(func(context.Context, string, ...value.Value) (value.Value, error) {
		<-release
		return value.Bool(true), nil
	})
	p := fastPolicy()
	p.Retry.MaxAttempts = 1
	p.Throttle.Write.MaxQueueDepth = 0
	c := Wrap(next, WithPolicy(p))
	ctx := context.Background()
	call := func(o CallOptions) <-chan error {
		ch := make(chan error, 1)
		go func() {
			_, err := c.Call(WithCallOptions(ctx, o), "setValue", value.String(o.Address))
			ch <- err
		}()
		return ch
	}
	holder := call(CallOptions{Address: "A:1"})
	waitFor(t, func() bool { return c.Stats().Write.InFlight == 1 })
	old := call(CallOptions{Address: "A:1"})
	other := call(CallOptions{Address: "B:1"})
	waitFor(t, func() bool { return c.Stats().Write.Waiting == 2 })
	newer := call(CallOptions{Address: "A:1", Supersede: true})
	if err := <-old; !errors.Is(err, ErrSuperseded) {
		t.Fatalf("superseded call: %v", err)
	}
	waitFor(t, func() bool { return c.Stats().Write.Waiting == 2 })
	if n := c.Purge("B:1"); n != 1 {
		t.Fatalf("purged %d", n)
	}
	if err := <-other; !errors.Is(err, ErrSuperseded) {
		t.Fatalf("purged call: %v", err)
	}
	close(release)
	for _, ch := range []<-chan error{holder, newer} {
		if err := <-ch; err != nil {
			t.Fatal(err)
		}
	}
	if c.Breaker().State() != StateClosed {
		t.Fatal("shed calls opened the breaker")
	}
}

func TestCallerCloseReleasesWaiters(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)
	next := callerFunc(func(context.Context, string, ...value.Value) (value.Value, error) {
		<-release
		return nil, nil
	})
	p := fastPolicy()
	p.Retry.MaxAttempts = 1
	c := Wrap(next, WithPolicy(p))
	ctx := context.Background()
	go func() { _, _ = c.Call(ctx, "setValue") }()
	waitFor(t, func() bool { return c.Stats().Write.InFlight == 1 })
	queued := make(chan error, 1)
	go func() { _, err := c.Call(ctx, "setValue"); queued <- err }()
	waitFor(t, func() bool { return c.Stats().Write.Waiting == 1 })
	reading := make(chan error, 1)
	go func() { _, err := c.Call(ctx, "listDevices"); reading <- err }()
	waitFor(t, func() bool { return c.Stats().Read.InFlight == 1 })
	c.Close()
	if err := <-queued; !errors.Is(err, ErrThrottleClosed) {
		t.Fatalf("queued write: %v", err)
	}
	if err := <-reading; !errors.Is(err, ErrCoalescerCleared) {
		t.Fatalf("coalesced read: %v", err)
	}
	if _, err := c.Call(ctx, "init"); !errors.Is(err, ErrThrottleClosed) {
		t.Fatalf("after close: %v", err)
	}
}

func TestCallerWithoutCoalescing(t *testing.T) {
	t.Parallel()
	p := fastPolicy()
	p.Coalesce = false
	c := Wrap(callerFunc(func(context.Context, string, ...value.Value) (value.Value, error) { return value.Int(3), nil }), WithPolicy(p))
	if v, err := c.Call(context.Background(), "getValue"); err != nil || v != value.Int(3) {
		t.Fatalf("%v %v", v, err)
	}
	if s := c.Stats(); s.Coalescer != (CoalescerStats{}) || s.Read.InFlight != 0 {
		t.Fatalf("stats %+v", s)
	}
	c.Close()
}

// TestDefaultPolicyValues pins the operating values carried over from
// openccu-loom; changing one is a behaviour change for every consumer.
func TestDefaultPolicyValues(t *testing.T) {
	t.Parallel()
	p := DefaultPolicy()
	want := Policy{
		Breaker: BreakerConfig{FailureThreshold: 5, OpenTimeout: 30 * time.Second, SuccessesToClose: 2},
		Retry: RetryConfig{
			MaxAttempts: 3, Initial: 2 * time.Second, Max: 30 * time.Second, Multiplier: 2, Jitter: 0.2,
			DutyCycleDelay: 40 * time.Second, TransmissionPendingDelay: 5 * time.Second, RecoveryWait: 120 * time.Second,
		},
		Throttle: ThrottlePolicy{
			Read:    ThrottleConfig{MaxInFlight: 1, MaxQueueDepth: 4},
			Write:   ThrottleConfig{MaxInFlight: 1, MaxQueueDepth: 4},
			Control: ThrottleConfig{MaxInFlight: 8, MaxQueueDepth: 32},
		},
		ControlMethods: []string{"init", "ping", "getVersion", "system.listMethods", "system.methodHelp", "Session.login", "Session.logout", "Session.renew"},
		Coalesce:       true,
	}
	if fmt.Sprintf("%+v", p) != fmt.Sprintf("%+v", want) {
		t.Fatalf("DefaultPolicy\n got %+v\nwant %+v", p, want)
	}
	// Control methods the catalogue knows are ones it may resend.
	for _, m := range p.ControlMethods {
		if info, ok := hmrpc.LookupMethod(m); ok && !info.ResendSafe {
			t.Errorf("control method %s is not resend-safe", m)
		}
	}
	if CallOptionsFrom(context.Background()) != (CallOptions{}) {
		t.Fatal("empty context carries options")
	}
}

func TestCallerReportsOnlyExhaustedCallsToTheHook(t *testing.T) {
	t.Parallel()
	type report struct {
		method   string
		attempts int
		err      error
	}
	var mu sync.Mutex
	var got []report
	hook := func(method string, attempts int, err error) {
		mu.Lock()
		got = append(got, report{method, attempts, err})
		mu.Unlock()
	}
	var fail atomic.Pointer[error]
	next := callerFunc(func(context.Context, string, ...value.Value) (value.Value, error) {
		if err := fail.Load(); err != nil {
			return nil, *err
		}
		return value.Int(1), nil
	})
	setFail := func(err error) {
		if err == nil {
			fail.Store(nil)
			return
		}
		fail.Store(&err)
	}
	c := Wrap(next, WithPolicy(fastPolicy()), WithExhaustedHook(hook))

	// A permanent fault stops at once, and a success after a retry is
	// no exhaustion either.
	setFail(&hmrpc.Fault{Code: hmrpc.FaultUnknownParamset})
	_, _ = c.Call(context.Background(), "getValue")
	setFail(nil)
	if _, err := c.Call(context.Background(), "getValue"); err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("hook called for a call that was not exhausted: %+v", got)
	}

	setFail(errWire)
	_, err := c.Call(context.Background(), "getValue")
	want := fastPolicy().Retry.MaxAttempts
	if len(got) != 1 || got[0].method != "getValue" || got[0].attempts != want || got[0].err.Error() != err.Error() {
		t.Fatalf("hook reports = %+v, call error %v, want one with %d attempts", got, err, want)
	}
	if s := c.Stats(); s.Retry.Exhausted != 1 {
		t.Fatalf("stats %+v", s)
	}
}

// TestCallerCriticalCallPassesAProbeThatWaits: the probe slot limits what is
// on the wire. A probe between two attempts is not, so it does not hold up a
// critical call; another ordinary call still waits for its outcome.
func TestCallerCriticalCallPassesAProbeThatWaits(t *testing.T) {
	t.Parallel()
	p := fastPolicy()
	p.Breaker = BreakerConfig{FailureThreshold: 1, OpenTimeout: time.Millisecond, SuccessesToClose: 5}
	p.Retry.MaxAttempts = 2
	p.Retry.DutyCycleDelay = time.Hour
	answered := make(chan struct{})
	var calls atomic.Int64
	next := callerFunc(func(_ context.Context, _ string, params ...value.Value) (value.Value, error) {
		if params[0] == value.String("LOW:1") {
			calls.Add(1)
			close(answered)
			return nil, &hmrpc.Fault{Code: hmrpc.FaultDutyCycle}
		}
		return value.Nil{}, nil
	})
	c := Wrap(next, WithPolicy(p))
	defer c.Close()
	_ = c.Breaker().Do(context.Background(), PriorityLow, fail(errWire))
	time.Sleep(5 * time.Millisecond)

	lowCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	set := func(ctx context.Context, addr string) error {
		_, err := c.Call(ctx, "setValue", value.String(addr), value.String("STATE"), value.Bool(true))
		return err
	}
	go func() { done <- set(lowCtx, "LOW:1") }()
	<-answered
	deadline := time.Now().Add(5 * time.Second)
	for c.Stats().Retry.Retries == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if err := set(context.Background(), "OTHER:1"); !errors.Is(err, ErrCircuitOpen) {
		t.Errorf("ordinary call while the probe waits: %v, want ErrCircuitOpen", err)
	}
	critical := WithCallOptions(context.Background(), CallOptions{Priority: PriorityCritical})
	for range 2 {
		if err := set(critical, "SIREN:1"); err != nil {
			t.Errorf("critical call while the probe waits: %v", err)
		}
	}
	cancel()
	if err := <-done; err == nil {
		t.Error("the cancelled probe succeeded")
	}
	if err := set(context.Background(), "OTHER:1"); err != nil {
		t.Errorf("call after the probe ended: %v", err)
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("the waiting probe was sent %d times", n)
	}
}
