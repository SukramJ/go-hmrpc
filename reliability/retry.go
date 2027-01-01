// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from aiohomematic, Copyright 2021-2026 SukramJ and Daniel Perna, MIT.

package reliability

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
)

// RecoveryWaiter lets a [Retrier] wait for the link to recover instead of
// sleeping its backoff. [*Breaker] implements it.
type RecoveryWaiter interface {
	// WaitForRecovery blocks until recovery is signalled, deadline passes
	// or ctx is done, and reports true. When there is nothing to wait for
	// it returns false at once, and the retrier sleeps its regular backoff.
	WaitForRecovery(ctx context.Context, deadline time.Time) bool
}

// RetryStats is a snapshot of a [Retrier]'s counters, cumulative since
// construction.
type RetryStats struct {
	// Retries counts attempts after the first one of a call.
	Retries int64
	// Succeeded counts calls that succeeded after at least one retry.
	Succeeded int64
	// Exhausted counts calls that failed on their last attempt.
	Exhausted int64
	// RecoveryWaits counts waits for recovery instead of a backoff sleep.
	RecoveryWaits int64
	// LostReplyStops counts calls not repeated after a lost reply because
	// the catalogue does not mark the method safe to resend.
	LostReplyStops int64
}

// ExhaustedHook is told about a call that failed on the last attempt
// [RetryConfig.MaxAttempts] allows: the method, the number of attempts and
// the error the call returns. It runs before the call returns, on the
// calling goroutine, or for a coalesced read on the goroutine that makes the
// shared call, and must not block. A call that stops early (an error a
// repeat cannot change, a lost reply that is not safe to resend, a done
// context) is not exhausted and not reported.
type ExhaustedHook func(method string, attempts int, err error)

// Retrier repeats a failed call with exponential backoff and jitter. Safe
// for concurrent use.
//
// It repeats only what a repeat can change: a transport failure
// ([hmrpc.ErrNoConnection]), a transient fault ([hmrpc.Fault.Transient]), a
// full throttle queue, and, when a [RecoveryWaiter] is set, a breaker
// rejection. After a lost reply ([hmrpc.ErrReplyLost]) the remote may
// already have executed the call, so it is sent again only when the method
// catalogue marks it safe to resend ([hmrpc.MethodInfo.ResendSafe]); a
// method the catalogue does not know is sent once.
type Retrier struct {
	cfg      RetryConfig
	recovery RecoveryWaiter
	// sleep waits d or until ctx is done; replaced in tests.
	sleep func(ctx context.Context, d time.Duration) error
	now   func() time.Time

	jitterMu sync.Mutex
	rng      *rand.Rand

	mu    sync.Mutex
	stats RetryStats

	// exhausted is set by [Wrap] before the first call and read only.
	exhausted ExhaustedHook
}

// NewRetrier returns a retrier. A zero field of cfg takes the value of
// [DefaultPolicy]. recovery may be nil.
func NewRetrier(cfg RetryConfig, recovery RecoveryWaiter) *Retrier {
	d := DefaultPolicy().Retry
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = d.MaxAttempts
	}
	if cfg.Initial <= 0 {
		cfg.Initial = d.Initial
	}
	if cfg.Max <= 0 {
		cfg.Max = d.Max
	}
	if cfg.Multiplier <= 1 {
		cfg.Multiplier = d.Multiplier
	}
	switch {
	case cfg.Jitter < 0:
		cfg.Jitter = 0
	case cfg.Jitter == 0:
		cfg.Jitter = d.Jitter
	}
	if cfg.DutyCycleDelay <= 0 {
		cfg.DutyCycleDelay = d.DutyCycleDelay
	}
	if cfg.TransmissionPendingDelay <= 0 {
		cfg.TransmissionPendingDelay = d.TransmissionPendingDelay
	}
	if cfg.RecoveryWait <= 0 {
		cfg.RecoveryWait = d.RecoveryWait
	}
	seed := uint64(time.Now().UnixNano()) //nolint:gosec // jitter seed only
	return &Retrier{
		cfg:      cfg,
		recovery: recovery,
		sleep:    sleepCtx,
		now:      time.Now,
		rng:      rand.New(rand.NewPCG(seed, seed>>1)), //nolint:gosec // jitter only, not security-sensitive
	}
}

// Stats returns a snapshot of the counters.
func (r *Retrier) Stats() RetryStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats
}

// Do runs fn, and again after a retryable failure, up to MaxAttempts
// times. method is the remote method fn calls; it decides whether a lost
// reply may be resent. Pass "" when fn calls no catalogued method, and a
// lost reply is then never resent. attempt counts from 1.
//
// When ctx is done, Do returns the last error at once. When the attempts
// are used up, the error wraps the last one.
func (r *Retrier) Do(ctx context.Context, method string, fn func(ctx context.Context, attempt int) error) error {
	return r.do(ctx, ctx, method, r.recovery, fn)
}

// do is the loop behind [Retrier.Do]. recovery is nil for a call that must
// not wait for the breaker, such as the registration that re-establishes
// the link. waits is ctx or a child of it; when it ends before ctx, the
// call was ended, superseded for one: it is not repeated, and the error
// wraps the cause of waits.
func (r *Retrier) do(ctx, waits context.Context, method string, recovery RecoveryWaiter, fn func(ctx context.Context, attempt int) error) error {
	delay := r.cfg.Initial
	for attempt := 1; ; attempt++ {
		err := fn(ctx, attempt)
		if err == nil {
			if attempt > 1 {
				r.count(func(s *RetryStats) { s.Succeeded++ })
			}
			return nil
		}
		if ctx.Err() != nil || !retryable(err, recovery != nil) {
			return err
		}
		if errors.Is(err, hmrpc.ErrReplyLost) && !resendSafe(method) {
			r.count(func(s *RetryStats) { s.LostReplyStops++ })
			return err
		}
		if attempt >= r.cfg.MaxAttempts {
			r.count(func(s *RetryStats) { s.Exhausted++ })
			err = fmt.Errorf("reliability: %s failed after %d attempts: %w", method, attempt, err)
			if r.exhausted != nil {
				r.exhausted(method, attempt, err)
			}
			return err
		}
		if waits.Err() != nil {
			return stopped(ctx, waits, method, err)
		}
		r.count(func(s *RetryStats) { s.Retries++ })

		wait, fixed := r.fixedDelay(err)
		if !fixed {
			wait = r.jitter(delay)
			delay = min(time.Duration(float64(delay)*r.cfg.Multiplier), r.cfg.Max)
		}
		if recovery != nil && !fixed {
			// The next attempt bypasses the breaker, so while it is open
			// the retrier waits for it instead of sending into a link
			// another call has just found dead. The deadline is never
			// earlier than the end of the backoff the wait replaces.
			deadline := r.now().Add(max(wait, r.cfg.RecoveryWait))
			if recovery.WaitForRecovery(waits, deadline) {
				r.count(func(s *RetryStats) { s.RecoveryWaits++ })
				if waits.Err() != nil {
					return stopped(ctx, waits, method, err)
				}
				continue
			}
		}
		if r.sleep(waits, wait) != nil {
			return stopped(ctx, waits, method, err)
		}
	}
}

// stopped returns the outcome of a call whose waits ended after its last
// attempt failed with err: err when the caller left, else the cause waits
// ended with and the text of err. err is not wrapped, because the call did not fail
// for that reason.
func stopped(ctx, waits context.Context, method string, err error) error {
	if ctx.Err() != nil {
		return err
	}
	return fmt.Errorf("reliability: %s not repeated: %w; last attempt: %s", method, context.Cause(waits), err.Error())
}

// retryable reports whether a repeat of the call can turn out differently.
// A breaker rejection can, but only when the retrier waits for recovery.
func retryable(err error, waitsForRecovery bool) bool {
	if isEnded(err) {
		return false
	}
	// A permission refusal can arrive as a transient fault (an
	// openccu-lite tier refusal is code -1); only another credential can
	// change its answer.
	if errors.Is(err, hmrpc.ErrPermissionDenied) {
		return false
	}
	if f, ok := errors.AsType[*hmrpc.Fault](err); ok {
		return f.Transient()
	}
	switch {
	case errors.Is(err, hmrpc.ErrNoConnection), errors.Is(err, ErrQueueFull):
		return true
	case errors.Is(err, ErrCircuitOpen):
		return waitsForRecovery
	default:
		return false
	}
}

// fixedDelay returns the wait a fault prescribes instead of the backoff:
// DUTY_CYCLE and TRANSMISSION_PENDING each have their own. The backoff
// schedule does not advance on them, so a later ordinary failure starts
// where the schedule stood.
func (r *Retrier) fixedDelay(err error) (time.Duration, bool) {
	f, ok := errors.AsType[*hmrpc.Fault](err)
	if !ok {
		return 0, false
	}
	switch f.Code {
	case hmrpc.FaultDutyCycle:
		return r.cfg.DutyCycleDelay, true
	case hmrpc.FaultTransmissionPending:
		return r.cfg.TransmissionPendingDelay, true
	default:
		return 0, false
	}
}

func (r *Retrier) jitter(d time.Duration) time.Duration {
	if r.cfg.Jitter <= 0 {
		return d
	}
	r.jitterMu.Lock()
	f := r.rng.Float64()
	r.jitterMu.Unlock()
	out := time.Duration(float64(d) * (1 + (f*2-1)*r.cfg.Jitter))
	if out < 0 {
		return d
	}
	return out
}

func (r *Retrier) count(f func(*RetryStats)) {
	r.mu.Lock()
	f(&r.stats)
	r.mu.Unlock()
}

// resendSafe reports whether the catalogue allows sending method again
// after a lost reply.
func resendSafe(method string) bool {
	info, ok := hmrpc.LookupMethod(method)
	return ok && info.ResendSafe
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
