// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from aiohomematic, Copyright 2021-2026 SukramJ and Daniel Perna, MIT.

package reliability

import (
	"context"
	"errors"
	"sync"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
)

// ErrCircuitOpen is returned for a call the [Breaker] did not let through:
// the breaker is open, or it is half-open and its single probe is in flight.
// The call was not sent.
var ErrCircuitOpen = errors.New("reliability: circuit breaker open")

// State is the state of a [Breaker]. The zero value is [StateClosed].
type State uint8

// The breaker states.
const (
	// StateClosed lets every call through and counts wire failures.
	StateClosed State = iota
	// StateOpen rejects calls with [ErrCircuitOpen] until the open timeout
	// has passed.
	StateOpen
	// StateHalfOpen lets one probe through at a time; enough successes
	// close the breaker, one wire failure opens it again.
	StateHalfOpen
)

// String returns "closed", "open" or "half-open".
func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// StateListener is told about every state change of a [Breaker]. It runs on
// the goroutine that caused the change, after the breaker's lock is
// released, so it may call back into the breaker; it must not block.
type StateListener func(from, to State)

// BreakerStats is a snapshot of a [Breaker]'s counters, cumulative since
// construction.
type BreakerStats struct {
	State State
	// Requests counts calls submitted to [Breaker.Do], let through or not.
	Requests int64
	// Rejected counts calls answered with [ErrCircuitOpen].
	Rejected int64
	// Opened counts transitions into [StateOpen].
	Opened int64
	// LastOpened is when the breaker last opened; zero if it never did or
	// was reset since.
	LastOpened time.Time
}

// Breaker is a circuit breaker over the link to one remote. Only a wire
// failure counts against it (see [IsWireFailure]): a remote that answers,
// even with a fault, is reachable. Safe for concurrent use.
type Breaker struct {
	cfg BreakerConfig
	now func() time.Time

	mu         sync.Mutex
	state      State
	failures   int
	halfOpenOK int
	openedAt   time.Time
	// probe is the call that holds the probe slot; nil when it is free.
	probe     *probe
	listeners []StateListener
	wakers    []chan struct{}
	stats     BreakerStats
}

// probe is a call let through a breaker that is not closed.
type probe struct {
	b *Breaker
	// waiting is set between two attempts: the call then has nothing on the
	// wire. Guarded by the breaker's mu.
	waiting bool
}

// setWaiting says whether the probe is between two attempts; a nil probe is
// an ordinary call through a closed breaker.
func (p *probe) setWaiting(w bool) {
	if p == nil {
		return
	}
	p.b.mu.Lock()
	p.waiting = w
	p.b.mu.Unlock()
}

// NewBreaker returns a closed breaker. A zero field of cfg takes the value
// of [DefaultPolicy].
func NewBreaker(cfg BreakerConfig) *Breaker {
	d := DefaultPolicy().Breaker
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = d.FailureThreshold
	}
	if cfg.OpenTimeout <= 0 {
		cfg.OpenTimeout = d.OpenTimeout
	}
	if cfg.SuccessesToClose <= 0 {
		cfg.SuccessesToClose = d.SuccessesToClose
	}
	return &Breaker{cfg: cfg, now: time.Now}
}

// OnStateChange adds a listener. Listeners run in the order they were
// added; a nil listener is ignored.
func (b *Breaker) OnStateChange(l StateListener) {
	if l == nil {
		return
	}
	b.mu.Lock()
	b.listeners = append(b.listeners, l)
	b.mu.Unlock()
}

// State returns the current state. An open breaker whose timeout has passed
// turns half-open here, and its listeners hear of it.
func (b *Breaker) State() State {
	b.mu.Lock()
	n := b.refreshLocked()
	s := b.state
	b.mu.Unlock()
	n.publish()
	return s
}

// Stats returns a snapshot of the counters.
func (b *Breaker) Stats() BreakerStats {
	b.mu.Lock()
	n := b.refreshLocked()
	s := b.stats
	s.State = b.state
	b.mu.Unlock()
	n.publish()
	return s
}

// Do runs fn if the breaker lets the call through and records its outcome.
// ctx is the caller's context; it is what tells a call the caller abandoned
// from one the remote failed (see [IsWireFailure]).
//
// A [PriorityCritical] call may send one probe through an open breaker. It
// shares the single probe slot with half-open; its outcome is recorded, but
// its success does not close an open breaker, because one answer is not the
// recovery the open timeout waits for.
//
// fn holds the slot until it returns. Inside a [Caller] a probe that waits
// for its next attempt does not keep a critical call out: nothing is on the
// wire then, and the wait can take minutes. A panic in fn frees the slot and
// counts neither as a success nor as a failure.
func (b *Breaker) Do(ctx context.Context, prio Priority, fn func(ctx context.Context) error) error {
	return b.do(ctx, prio, func(ctx context.Context, _ *probe) error { return fn(ctx) })
}

// do is [Breaker.Do] for a caller that repeats: fn gets the slot it holds,
// nil when the breaker is closed, to say when it waits.
func (b *Breaker) do(ctx context.Context, prio Priority, fn func(ctx context.Context, p *probe) error) error {
	b.mu.Lock()
	// The lazy open → half-open change is published before fn runs, so a
	// probe that fails at once cannot publish half-open → open first.
	n := b.refreshLocked()
	b.stats.Requests++
	taken := b.probe != nil && (prio != PriorityCritical || !b.probe.waiting)
	var p *probe
	switch b.state {
	case StateOpen:
		if prio != PriorityCritical || taken {
			b.stats.Rejected++
			b.mu.Unlock()
			n.publish()
			return ErrCircuitOpen
		}
		p = &probe{b: b}
	case StateHalfOpen:
		if taken {
			b.stats.Rejected++
			b.mu.Unlock()
			n.publish()
			return ErrCircuitOpen
		}
		p = &probe{b: b}
	case StateClosed:
	}
	if p != nil {
		b.probe = p
	}
	b.mu.Unlock()
	n.publish()

	defer b.release(p) // for a panic; record frees the slot otherwise
	err := fn(ctx, p)
	b.record(ctx, err, p)
	return err
}

// release frees the probe slot if p still holds it.
func (b *Breaker) release(p *probe) {
	b.mu.Lock()
	b.releaseLocked(p)
	b.mu.Unlock()
}

func (b *Breaker) releaseLocked(p *probe) {
	if p != nil && b.probe == p {
		b.probe = nil
	}
}

// record moves the state machine by the outcome of one call.
func (b *Breaker) record(ctx context.Context, err error, p *probe) {
	b.mu.Lock()
	b.releaseLocked(p)
	from := b.state
	switch {
	case err == nil:
		b.failures = 0
		if b.state == StateHalfOpen {
			b.halfOpenOK++
			if b.halfOpenOK >= b.cfg.SuccessesToClose {
				b.state = StateClosed
				b.halfOpenOK = 0
			}
		}
	case IsWireFailure(ctx, err):
		b.halfOpenOK = 0
		b.failures++
		if b.state == StateHalfOpen ||
			(b.state == StateClosed && b.failures >= b.cfg.FailureThreshold) {
			b.openLocked()
		}
	}
	n := b.noticeLocked(from)
	b.mu.Unlock()
	n.publish()
}

// Reset closes the breaker and clears its failure history, for an operator
// who knows the remote has recovered.
func (b *Breaker) Reset() {
	b.mu.Lock()
	from := b.state
	b.state = StateClosed
	b.failures = 0
	b.halfOpenOK = 0
	b.openedAt = time.Time{}
	b.stats.LastOpened = time.Time{}
	n := b.noticeLocked(from)
	b.mu.Unlock()
	n.publish()
}

// WaitForRecovery implements [RecoveryWaiter]. When the breaker is open it
// blocks until the breaker leaves the open state, its open timeout passes,
// deadline passes or ctx is done, and reports true. When the breaker is not
// open it returns false at once.
func (b *Breaker) WaitForRecovery(ctx context.Context, deadline time.Time) bool {
	b.mu.Lock()
	n := b.refreshLocked()
	if b.state != StateOpen {
		b.mu.Unlock()
		n.publish()
		return false
	}
	// The open → half-open change happens lazily on the next look at the
	// state, so without a caller nothing would wake this wait before the
	// deadline. The end of the open timeout bounds it instead.
	if reopen := b.openedAt.Add(b.cfg.OpenTimeout); reopen.Before(deadline) {
		deadline = reopen
	}
	ch := make(chan struct{})
	b.wakers = append(b.wakers, ch)
	wait := deadline.Sub(b.now())
	b.mu.Unlock()

	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ch:
	case <-timer.C:
	case <-ctx.Done():
	}
	// Give the state a look so the open → half-open change is published.
	b.State()
	return true
}

func (b *Breaker) openLocked() {
	b.state = StateOpen
	b.openedAt = b.now()
	b.stats.Opened++
	b.stats.LastOpened = b.openedAt
}

// refreshLocked turns an open breaker half-open once the open timeout has
// passed.
func (b *Breaker) refreshLocked() notice {
	if b.state != StateOpen || b.now().Sub(b.openedAt) < b.cfg.OpenTimeout {
		return notice{}
	}
	b.state = StateHalfOpen
	b.halfOpenOK = 0
	return b.noticeLocked(StateOpen)
}

// noticeLocked builds the notification for a change from from to the
// current state, and releases recovery waiters when the breaker left the
// open state.
func (b *Breaker) noticeLocked(from State) notice {
	if from == b.state {
		return notice{}
	}
	n := notice{from: from, to: b.state, listeners: append([]StateListener(nil), b.listeners...)}
	if b.state != StateOpen {
		n.wakers = b.wakers
		b.wakers = nil
	}
	return n
}

// notice is one state change, built under the breaker's lock and published
// after it is released, so listener code never runs under the lock.
type notice struct {
	from, to  State
	listeners []StateListener
	wakers    []chan struct{}
}

func (n notice) publish() {
	for _, ch := range n.wakers {
		close(ch)
	}
	for _, l := range n.listeners {
		callListener(l, n.from, n.to)
	}
}

// callListener runs one listener and recovers a panic, so a faulty
// listener neither unwinds the call that caused the change nor keeps the
// remaining listeners from hearing of it.
func callListener(l StateListener, from, to State) {
	defer func() { _ = recover() }()
	l(from, to)
}

// IsWireFailure reports whether err tells something about the link to the
// remote, which is the only thing a [Breaker] reacts to. ctx is the context
// the caller passed in.
//
// These errors are not wire failures:
//
//   - the breaker's own rejection, which would otherwise feed itself;
//   - an answer of the remote: a fault, an error object, a malformed reply
//     ([hmrpc.ErrClientException]), an unsupported method, rejected or
//     insufficient credentials. The remote answered, so it is reachable;
//   - a request that was never sent ([hmrpc.ErrUnencodableString]);
//   - the caller going away: its own context is done and the error is that
//     context's. A timeout of the transport itself, with the caller's
//     context still live, is a wire failure;
//   - a call this package shed itself: a full or closed throttle, a call
//     superseded by a newer one, a coalesced call that was cleared.
//
// Every other error, a transport failure ([hmrpc.ErrNoConnection]) above
// all, is one.
func IsWireFailure(ctx context.Context, err error) bool {
	switch {
	case err == nil,
		isEnded(err),
		errors.Is(err, ErrCircuitOpen),
		errors.Is(err, hmrpc.ErrClientException),
		errors.Is(err, hmrpc.ErrUnsupported),
		errors.Is(err, hmrpc.ErrAuthFailure),
		errors.Is(err, hmrpc.ErrPermissionDenied),
		errors.Is(err, hmrpc.ErrUnencodableString),
		errors.Is(err, ErrQueueFull),
		errors.Is(err, ErrThrottleClosed),
		errors.Is(err, ErrSuperseded),
		errors.Is(err, ErrCoalescerCleared),
		callerGone(ctx, err):
		return false
	}
	return true
}

// callerGone reports whether err is the call unwinding because the caller's
// own context is done. Both halves are needed: a deadline error with a live
// caller context comes from a deadline further down and is a real timeout.
func callerGone(ctx context.Context, err error) bool {
	if ctx.Err() == nil {
		return false
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
