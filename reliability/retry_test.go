// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package reliability

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
)

// newTestRetrier returns a retrier whose sleeps are recorded instead of
// taken.
func newTestRetrier(cfg RetryConfig, recovery RecoveryWaiter) (*Retrier, *[]time.Duration) {
	r := NewRetrier(cfg, recovery)
	var (
		mu     sync.Mutex
		sleeps []time.Duration
	)
	r.sleep = func(ctx context.Context, d time.Duration) error {
		mu.Lock()
		sleeps = append(sleeps, d)
		mu.Unlock()
		return ctx.Err()
	}
	return r, &sleeps
}

// failing returns an fn that fails with errs in turn, then succeeds, and
// counts its calls.
func failing(calls *int, errs ...error) func(context.Context, int) error {
	return func(_ context.Context, attempt int) error {
		*calls++
		if attempt != *calls {
			panic("attempt number out of step")
		}
		if *calls <= len(errs) {
			return errs[*calls-1]
		}
		return nil
	}
}

func fault(code hmrpc.FaultCode) error {
	return hmrpc.WithContext(&hmrpc.Fault{Code: code, Message: "test"}, hmrpc.Context{Protocol: hmrpc.XMLRPC, Method: "m"})
}

func TestRetryRetriesTransientFaultsAndConnectionErrors(t *testing.T) {
	t.Parallel()
	for _, err := range []error{
		errWire,
		fault(hmrpc.FaultGeneral),
		fault(hmrpc.FaultDeviceOutOfRange),
		ErrQueueFull,
	} {
		r, _ := newTestRetrier(RetryConfig{MaxAttempts: 3}, nil)
		calls := 0
		if got := r.Do(context.Background(), "getValue", failing(&calls, err)); got != nil {
			t.Errorf("%v: Do = %v, want success on retry", err, got)
		}
		if calls != 2 {
			t.Errorf("%v: %d calls, want 2", err, calls)
		}
		if s := r.Stats(); s.Retries != 1 || s.Succeeded != 1 {
			t.Errorf("%v: stats %+v", err, s)
		}
	}
}

func TestRetryStopsOnPermanentErrors(t *testing.T) {
	t.Parallel()
	for _, err := range []error{
		fault(hmrpc.FaultUnknownDevice),
		fault(hmrpc.FaultInvalidParameter),
		fault(hmrpc.FaultCode(-99)),
		// -1 for an unknown method, worded as BidCos-RF and CUxD send it.
		hmrpc.WithContext(&hmrpc.Fault{Code: hmrpc.FaultGeneral, Message: "system.notAMethod: unknown method name"}, hmrpc.Context{Protocol: hmrpc.XMLRPC, Method: "m"}),
		hmrpc.WithContext(&hmrpc.Fault{Code: hmrpc.FaultGeneral, Message: "system.multicall: unknown.method name"}, hmrpc.Context{Protocol: hmrpc.BINRPC, Method: "m"}),
		hmrpc.ErrAuthFailure,
		hmrpc.ErrPermissionDenied,
		hmrpc.ErrUnsupported,
		hmrpc.ErrMalformed,
		hmrpc.ErrUnencodableString,
		ErrSuperseded,
		ErrThrottleClosed,
		ErrCircuitOpen, // without a recovery waiter
		errors.New("unclassified"),
	} {
		r, sleeps := newTestRetrier(RetryConfig{MaxAttempts: 5}, nil)
		calls := 0
		if got := r.Do(context.Background(), "getValue", failing(&calls, err, err)); !errors.Is(got, err) {
			t.Errorf("%v: Do = %v", err, got)
		}
		if calls != 1 || len(*sleeps) != 0 {
			t.Errorf("%v: %d calls, %d sleeps; want 1, 0", err, calls, len(*sleeps))
		}
	}
}

// TestRetryDoesNotRepeatAPermissionRefusalCarriedByATransientFault pins
// that a -1 fault classified as a missing scope (an openccu-lite tier
// refusal) is sent once, while the same fault unclassified is still
// retried as transient.
func TestRetryDoesNotRepeatAPermissionRefusalCarriedByATransientFault(t *testing.T) {
	t.Parallel()
	raw := hmrpc.WithContext(&hmrpc.Fault{Code: hmrpc.FaultGeneral, Message: "not permitted: setValue needs rpc:operate"}, hmrpc.Context{Protocol: hmrpc.XMLRPC, Method: "setValue"})
	refusal := fmt.Errorf("%w: %w", &hmrpc.ScopeMissingError{Scope: "rpc:operate", Operation: "setValue"}, raw)

	r, sleeps := newTestRetrier(RetryConfig{MaxAttempts: 5}, nil)
	calls := 0
	if got := r.Do(context.Background(), "setValue", failing(&calls, refusal, refusal)); !errors.Is(got, hmrpc.ErrScopeMissing) {
		t.Fatalf("Do = %v, want the scope refusal", got)
	}
	if calls != 1 || len(*sleeps) != 0 {
		t.Fatalf("scope refusal: %d calls, %d sleeps; want 1, 0", calls, len(*sleeps))
	}

	r, _ = newTestRetrier(RetryConfig{MaxAttempts: 5}, nil)
	calls = 0
	if got := r.Do(context.Background(), "setValue", failing(&calls, raw)); got != nil {
		t.Fatalf("bare -1 fault: Do = %v, want success on retry", got)
	}
	if calls != 2 {
		t.Fatalf("bare -1 fault: %d calls, want 2", calls)
	}
}

// TestRetryResendsLostReplyOnlyWhenCatalogueAllows pins that a lost reply
// is resent only for a method the catalogue marks ResendSafe: setValue and
// putParamset are not, getValue and addLink are, and an uncatalogued
// method is sent once.
func TestRetryResendsLostReplyOnlyWhenCatalogueAllows(t *testing.T) {
	t.Parallel()
	lost := fmt.Errorf("read reply: %w", hmrpc.ErrReplyLost)
	for _, tc := range []struct {
		method    string
		wantCalls int
	}{
		{"setValue", 1},
		{"putParamset", 1},
		{"system.multicall", 1},
		{"noSuchMethod", 1},
		{"", 1},
		{"getValue", 2},
		{"addLink", 2},
	} {
		r, _ := newTestRetrier(RetryConfig{MaxAttempts: 3}, nil)
		calls := 0
		err := r.Do(context.Background(), tc.method, failing(&calls, lost))
		if calls != tc.wantCalls {
			t.Errorf("%s: %d calls, want %d", tc.method, calls, tc.wantCalls)
		}
		if tc.wantCalls == 1 {
			if !errors.Is(err, hmrpc.ErrReplyLost) {
				t.Errorf("%s: err %v, want ErrReplyLost", tc.method, err)
			}
			if r.Stats().LostReplyStops != 1 {
				t.Errorf("%s: LostReplyStops %d", tc.method, r.Stats().LostReplyStops)
			}
		} else if err != nil {
			t.Errorf("%s: err %v", tc.method, err)
		}
	}
}

// TestRetryResendsNeverSentWrite: a dial that never reached the remote is
// not a lost reply, so a write is retried.
func TestRetryResendsNeverSentWrite(t *testing.T) {
	t.Parallel()
	r, _ := newTestRetrier(RetryConfig{MaxAttempts: 3}, nil)
	calls := 0
	if err := r.Do(context.Background(), "setValue", failing(&calls, errWire)); err != nil || calls != 2 {
		t.Fatalf("err %v calls %d", err, calls)
	}
}

func TestRetryDutyCycleUsesFixedDelay(t *testing.T) {
	t.Parallel()
	r, sleeps := newTestRetrier(RetryConfig{MaxAttempts: 4}, nil)
	calls := 0
	err := r.Do(context.Background(), "installFirmware", failing(&calls,
		fault(hmrpc.FaultDutyCycle), fault(hmrpc.FaultDutyCycle), errWire))
	if err != nil {
		t.Fatal(err)
	}
	if len(*sleeps) != 3 {
		t.Fatalf("sleeps %v", *sleeps)
	}
	if (*sleeps)[0] != DefaultDutyCycleDelay || (*sleeps)[1] != DefaultDutyCycleDelay {
		t.Fatalf("duty-cycle waits %v, want %v without jitter", (*sleeps)[:2], DefaultDutyCycleDelay)
	}
	// The schedule did not advance on the fixed waits: the first ordinary
	// failure waits the initial backoff, within the jitter band.
	if d := (*sleeps)[2]; d < 1600*time.Millisecond || d > 2400*time.Millisecond {
		t.Fatalf("first backoff after fixed waits %v, want 2 s ± 20 %%", d)
	}
}

func TestRetryTransmissionPendingUsesFixedDelay(t *testing.T) {
	t.Parallel()
	r, sleeps := newTestRetrier(RetryConfig{MaxAttempts: 2, TransmissionPendingDelay: 7 * time.Second}, nil)
	calls := 0
	if err := r.Do(context.Background(), "putParamset", failing(&calls, fault(hmrpc.FaultTransmissionPending))); err != nil {
		t.Fatal(err)
	}
	if len(*sleeps) != 1 || (*sleeps)[0] != 7*time.Second {
		t.Fatalf("sleeps %v, want [7s]", *sleeps)
	}
}

func TestRetryBackoffIsExponentialAndCapped(t *testing.T) {
	t.Parallel()
	r, sleeps := newTestRetrier(RetryConfig{MaxAttempts: 6, Initial: time.Second, Max: 5 * time.Second, Jitter: -1}, nil)
	calls := 0
	err := r.Do(context.Background(), "getValue", failing(&calls, errWire, errWire, errWire, errWire, errWire, errWire))
	if !errors.Is(err, hmrpc.ErrNoConnection) {
		t.Fatalf("err %v", err)
	}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 5 * time.Second, 5 * time.Second}
	if fmt.Sprint(*sleeps) != fmt.Sprint(want) {
		t.Fatalf("sleeps %v, want %v", *sleeps, want)
	}
	if s := r.Stats(); s.Exhausted != 1 || s.Retries != 5 {
		t.Fatalf("stats %+v", s)
	}
}

func TestRetryJitterStaysInBand(t *testing.T) {
	t.Parallel()
	r := NewRetrier(RetryConfig{Jitter: 0.2}, nil)
	r.rng = rand.New(rand.NewPCG(1, 2)) //nolint:gosec // deterministic test source
	seen := map[time.Duration]bool{}
	for range 200 {
		d := r.jitter(10 * time.Second)
		if d < 8*time.Second || d > 12*time.Second {
			t.Fatalf("jitter %v outside ±20 %%", d)
		}
		seen[d] = true
	}
	if len(seen) < 10 {
		t.Fatalf("jitter barely varies: %d distinct values", len(seen))
	}
}

func TestRetryStopsWhenContextDone(t *testing.T) {
	t.Parallel()
	// Cancelled during the attempt.
	ctx, cancel := context.WithCancel(context.Background())
	r, _ := newTestRetrier(RetryConfig{MaxAttempts: 5}, nil)
	calls := 0
	err := r.Do(ctx, "getValue", func(context.Context, int) error { calls++; cancel(); return errWire })
	if !errors.Is(err, hmrpc.ErrNoConnection) || calls != 1 {
		t.Fatalf("err %v calls %d", err, calls)
	}

	// Cancelled during the real backoff sleep.
	r2 := NewRetrier(RetryConfig{MaxAttempts: 5, Initial: time.Hour}, nil)
	ctx2, cancel2 := context.WithCancel(context.Background())
	calls = 0
	go func() { time.Sleep(5 * time.Millisecond); cancel2() }()
	if err := r2.Do(ctx2, "getValue", func(context.Context, int) error { calls++; return errWire }); calls != 1 || err == nil {
		t.Fatalf("err %v calls %d", err, calls)
	}
}

// fakeRecovery is a RecoveryWaiter that reports a wait while open is set.
type fakeRecovery struct {
	mu        sync.Mutex
	open      bool
	deadlines []time.Duration
	cancel    context.CancelFunc
}

func (f *fakeRecovery) WaitForRecovery(_ context.Context, deadline time.Time) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deadlines = append(f.deadlines, time.Until(deadline))
	if f.cancel != nil {
		f.cancel()
	}
	waited := f.open
	f.open = false
	return waited
}

func TestRetryWaitsForRecoveryWhileBreakerOpen(t *testing.T) {
	t.Parallel()
	rec := &fakeRecovery{open: true}
	r, sleeps := newTestRetrier(RetryConfig{MaxAttempts: 3}, rec)
	calls := 0
	if err := r.Do(context.Background(), "getValue", failing(&calls, ErrCircuitOpen, errWire)); err != nil {
		t.Fatal(err)
	}
	// First failure: the breaker was open, the retrier waited for it and
	// did not sleep. Second: nothing to wait for, a regular backoff.
	if len(*sleeps) != 1 {
		t.Fatalf("sleeps %v, want one backoff", *sleeps)
	}
	if len(rec.deadlines) != 2 || rec.deadlines[0] < DefaultRecoveryWait-time.Second {
		t.Fatalf("recovery deadlines %v, want about %v", rec.deadlines, DefaultRecoveryWait)
	}
	if s := r.Stats(); s.RecoveryWaits != 1 {
		t.Fatalf("stats %+v", s)
	}
}

func TestRetryFixedDelayDoesNotWaitForRecovery(t *testing.T) {
	t.Parallel()
	rec := &fakeRecovery{open: true}
	r, sleeps := newTestRetrier(RetryConfig{MaxAttempts: 2}, rec)
	calls := 0
	_ = r.Do(context.Background(), "x", failing(&calls, fault(hmrpc.FaultDutyCycle)))
	if len(rec.deadlines) != 0 || len(*sleeps) != 1 {
		t.Fatalf("recovery %v sleeps %v", rec.deadlines, *sleeps)
	}
}

func TestRetryRecoveryWaitEndsOnCancel(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	rec := &fakeRecovery{open: true, cancel: cancel}
	r, _ := newTestRetrier(RetryConfig{MaxAttempts: 3}, rec)
	calls := 0
	if err := r.Do(ctx, "getValue", failing(&calls, errWire, errWire)); !errors.Is(err, hmrpc.ErrNoConnection) || calls != 1 {
		t.Fatalf("err %v calls %d", err, calls)
	}
}

func TestRetryDefaults(t *testing.T) {
	t.Parallel()
	r := NewRetrier(RetryConfig{}, nil)
	if r.cfg != DefaultPolicy().Retry {
		t.Fatalf("zero config: %+v\nwant %+v", r.cfg, DefaultPolicy().Retry)
	}
	if NewRetrier(RetryConfig{Jitter: -1}, nil).cfg.Jitter != 0 {
		t.Fatal("negative jitter not turned off")
	}
	if err := sleepCtx(context.Background(), time.Millisecond); err != nil {
		t.Fatal(err)
	}
}
