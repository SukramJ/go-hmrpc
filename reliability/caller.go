// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package reliability

import (
	"context"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// Option configures [Wrap].
type Option func(*options)

type options struct {
	policy       Policy
	stateChange  []StateListener
	coalesceHook CoalesceHook
	exhausted    ExhaustedHook
}

// WithPolicy replaces [DefaultPolicy].
func WithPolicy(p Policy) Option {
	return func(o *options) { o.policy = p }
}

// WithStateListener adds a listener for the breaker's state changes.
func WithStateListener(l StateListener) Option {
	return func(o *options) { o.stateChange = append(o.stateChange, l) }
}

// WithCoalesceHook sets the hook told about every call that joins an
// identical read in flight.
func WithCoalesceHook(h CoalesceHook) Option {
	return func(o *options) { o.coalesceHook = h }
}

// WithExhaustedHook sets the hook told about every call that failed on
// its last allowed attempt.
func WithExhaustedHook(h ExhaustedHook) Option {
	return func(o *options) { o.exhausted = h }
}

// Caller is an [hmrpc.Caller] that sends every call through the
// reliability primitives:
//
//	coalescer → breaker → retrier → throttle → next
//
// The coalescer comes first, so callers that join an identical read in
// flight hold no throttle permit and count once against the breaker. The
// breaker sees one outcome per call, not per attempt. The throttle permit
// is held per attempt and returned before each backoff, so a call that
// backs off does not block the calls behind it.
//
// A method in [Policy.ControlMethods] passes the breaker in every state
// and uses the control throttle; a method the catalogue marks
// [hmrpc.EffectRead] uses the read throttle and is coalesced; every other
// method uses the write throttle. [CallOptions] in the call's context set
// the priority and the address.
//
// A call that waits, for a permit or for its next attempt, is not sent any
// more once a newer write to the same target was sent: it fails with
// [ErrSuperseded]. The package documentation has the rule.
type Caller struct {
	next      hmrpc.Caller
	control   map[string]struct{}
	breaker   *Breaker
	retrier   *Retrier
	read      *Throttle
	write     *Throttle
	ctrl      *Throttle
	coalescer *Coalescer
	order     callOrder
}

var _ hmrpc.Caller = (*Caller)(nil)

// Wrap returns a [Caller] around next with [DefaultPolicy] unless an
// option replaces it.
func Wrap(next hmrpc.Caller, opts ...Option) *Caller {
	o := options{policy: DefaultPolicy()}
	for _, opt := range opts {
		opt(&o)
	}
	p := o.policy
	c := &Caller{
		next:    next,
		control: make(map[string]struct{}, len(p.ControlMethods)),
		breaker: NewBreaker(p.Breaker),
		read:    NewThrottle(p.Throttle.Read),
		write:   NewThrottle(p.Throttle.Write),
		ctrl:    NewThrottle(p.Throttle.Control),
	}
	for _, m := range p.ControlMethods {
		c.control[m] = struct{}{}
	}
	for _, l := range o.stateChange {
		c.breaker.OnStateChange(l)
	}
	c.retrier = NewRetrier(p.Retry, c.breaker)
	c.retrier.exhausted = o.exhausted
	if p.Coalesce {
		c.coalescer = NewCoalescer(o.coalesceHook)
	}
	return c
}

// Call implements [hmrpc.Caller].
func (c *Caller) Call(ctx context.Context, method string, params ...value.Value) (value.Value, error) {
	opts := CallOptionsFrom(ctx)
	_, isControl := c.control[method]
	info, known := hmrpc.LookupMethod(method)
	isRead := known && info.Effect == hmrpc.EffectRead

	throttle := c.write
	var targets []target
	switch {
	case isControl:
		throttle = c.ctrl
	case isRead:
		throttle = c.read
	default:
		targets = writeTargets(method, params)
	}

	exec := func(ctx context.Context) (value.Value, error) {
		var out value.Value
		tk, waits := c.order.enter(ctx, throttle, opts.Address, targets)
		defer c.order.leave(tk)
		var slot *probe
		attempt := func(ctx context.Context, n int) error {
			// Once: what is older than this call now is all there will be,
			// and a repeat must not touch the calls made since.
			if n == 1 && opts.Supersede && opts.Address != "" {
				c.order.supersede(tk)
			}
			if err := throttle.acquire(waits, opts.Priority, opts.Address, tk); err != nil {
				if why := c.order.whyEnded(tk); why != nil && ctx.Err() == nil {
					return why
				}
				return err
			}
			defer throttle.Release()
			if err := c.order.send(tk); err != nil {
				return err
			}
			defer c.order.sent(tk)
			slot.setWaiting(false)
			defer slot.setWaiting(true)
			v, err := c.next.Call(ctx, method, params...)
			if err != nil {
				return err
			}
			out = v
			return nil
		}
		var err error
		if isControl {
			// A control call passes the breaker, and so does not wait for
			// it either: it is what re-establishes the link.
			err = c.retrier.do(ctx, waits, method, nil, attempt)
		} else {
			err = c.breaker.do(ctx, opts.Priority, func(ctx context.Context, p *probe) error {
				slot = p
				return c.retrier.do(ctx, waits, method, c.breaker, attempt)
			})
		}
		return out, err
	}

	if c.coalescer != nil && isRead && !isControl {
		return c.coalescer.Do(ctx, CoalesceKey(method, params), exec)
	}
	return exec(ctx)
}

// Purge cancels the calls for any of addrs that wait, in the queue of a
// throttle or for their next attempt; each fails with [ErrSuperseded]. A
// call on the wire finishes its attempt and is not repeated. It returns the
// number of calls cancelled while they waited.
func (c *Caller) Purge(addrs ...string) int { return c.order.purge(addrs) }

// Abort ends every call in progress that is not on the wire, in the queue
// of a throttle or between two attempts: each fails with err, which is
// neither repeated nor counted against the breaker. A call on the wire
// finishes its attempt and is not repeated. Later calls pass. It returns
// the number of calls it ended while they waited.
//
// It is for a link found dead: a command that outlived the outage in the
// queue would act on a device long after it was given.
func (c *Caller) Abort(err error) int { return c.order.abort(err) }

// Close releases every waiting call, one between two attempts included,
// with [ErrThrottleClosed] or [ErrCoalescerCleared] and refuses further
// calls. It does not close next.
func (c *Caller) Close() {
	c.order.close(ErrThrottleClosed)
	if c.coalescer != nil {
		c.coalescer.Clear()
	}
	c.read.Close()
	c.write.Close()
	c.ctrl.Close()
}

// Breaker returns the circuit breaker.
func (c *Caller) Breaker() *Breaker { return c.breaker }

// Stats is a snapshot of every primitive of a [Caller].
type Stats struct {
	Breaker   BreakerStats
	Retry     RetryStats
	Read      ThrottleStats
	Write     ThrottleStats
	Control   ThrottleStats
	Coalescer CoalescerStats
}

// Stats returns a snapshot of every primitive's counters. Coalescer is
// zero when coalescing is off.
func (c *Caller) Stats() Stats {
	s := Stats{
		Breaker: c.breaker.Stats(),
		Retry:   c.retrier.Stats(),
		Read:    c.read.Stats(),
		Write:   c.write.Stats(),
		Control: c.ctrl.Stats(),
	}
	if c.coalescer != nil {
		s.Coalescer = c.coalescer.Stats()
	}
	return s
}
