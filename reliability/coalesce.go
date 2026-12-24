// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from aiohomematic, Copyright 2021-2026 SukramJ and Daniel Perna, MIT.

package reliability

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"sukramj.dev/go-hmrpc/value"
)

// Errors of a [Coalescer].
var (
	// ErrCoalescerCleared: [Coalescer.Clear] abandoned the shared call
	// before it settled. Whether the call reached the remote is unknown.
	ErrCoalescerCleared = errors.New("reliability: coalesced call cleared")
	// ErrCoalescedCallPanicked: the shared call panicked; the panic is
	// recovered and every participant gets this error.
	ErrCoalescedCallPanicked = errors.New("reliability: coalesced call panicked")
)

// CoalesceHook is told about every caller that joins a call already in
// flight; the caller that starts the call is not reported. waiters is the
// number of callers that joined so far. It runs without the coalescer's
// lock held and must not block.
type CoalesceHook func(key string, waiters int)

// CoalescerStats is a snapshot of a [Coalescer]'s counters, cumulative
// since construction.
type CoalescerStats struct {
	// Total counts calls to [Coalescer.Do].
	Total int64
	// Executed counts calls that ran the function.
	Executed int64
	// Coalesced counts calls that joined a call in flight.
	Coalesced int64
	// Failed counts shared calls that ended with an error.
	Failed int64
	// InFlight is the number of distinct keys in flight now.
	InFlight int
}

// Coalescer runs one call per key at a time: a caller that asks for a key
// already in flight waits for that call and gets its result. Safe for
// concurrent use.
//
// The shared call belongs to the group, not to the caller that started
// it. It runs under that caller's values and deadline but not its
// cancellation, so the first caller leaving does not fail the others; it
// is cancelled once every participant has left. Each caller still returns
// as soon as its own context is done.
type Coalescer struct {
	mu    sync.Mutex
	calls map[string]*sharedCall
	hook  CoalesceHook
	stats CoalescerStats
}

type sharedCall struct {
	done   chan struct{}
	cancel context.CancelFunc
	// joined and active are guarded by the coalescer's lock. joined counts
	// callers that joined and never decreases; active counts participants
	// still waiting, the starter included.
	joined int
	active int

	once sync.Once
	val  value.Value
	err  error
}

func (c *sharedCall) settle(v value.Value, err error) {
	c.once.Do(func() {
		c.val, c.err = v, err
		close(c.done)
	})
}

// NewCoalescer returns a coalescer. hook may be nil.
func NewCoalescer(hook CoalesceHook) *Coalescer {
	return &Coalescer{calls: make(map[string]*sharedCall), hook: hook}
}

// Do runs fn once for all concurrent callers with the same key.
func (c *Coalescer) Do(ctx context.Context, key string, fn func(ctx context.Context) (value.Value, error)) (value.Value, error) {
	c.mu.Lock()
	c.stats.Total++
	// A call nobody waits for any more is being cancelled; joining it would
	// inherit a result nobody wanted, so a fresh one starts instead.
	if call, ok := c.calls[key]; ok && call.active > 0 {
		c.stats.Coalesced++
		call.joined++
		call.active++
		joined, hook := call.joined, c.hook
		c.mu.Unlock()
		if hook != nil {
			hook(key, joined)
		}
		return c.await(ctx, call)
	}
	call := &sharedCall{done: make(chan struct{}), active: 1}
	callCtx := sharedContext(ctx, call)
	c.calls[key] = call
	c.stats.Executed++
	c.mu.Unlock()

	go c.run(callCtx, key, call, fn)
	return c.await(ctx, call)
}

// Clear abandons every call in flight: each is cancelled, and every
// participant gets [ErrCoalescerCleared] rather than an empty result, which
// would pass an abandoned call off as a successful one.
func (c *Coalescer) Clear() {
	c.mu.Lock()
	calls := make([]*sharedCall, 0, len(c.calls))
	for k, call := range c.calls {
		calls = append(calls, call)
		delete(c.calls, k)
	}
	c.mu.Unlock()
	for _, call := range calls {
		call.settle(nil, ErrCoalescerCleared)
		call.cancel()
	}
}

// Stats returns a snapshot of the counters.
func (c *Coalescer) Stats() CoalescerStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.stats
	s.InFlight = len(c.calls)
	return s
}

// sharedContext keeps the starter's values and deadline and drops its
// cancellation, since the group outlives that one caller.
func sharedContext(ctx context.Context, call *sharedCall) context.Context {
	base := context.WithoutCancel(ctx)
	var callCtx context.Context
	if d, ok := ctx.Deadline(); ok {
		callCtx, call.cancel = context.WithDeadline(base, d)
	} else {
		callCtx, call.cancel = context.WithCancel(base)
	}
	return callCtx
}

// run executes the shared call. The map entry goes before the call
// settles: settling wakes the participants, and one of them starting the
// same key again must not find the finished call.
func (c *Coalescer) run(ctx context.Context, key string, call *sharedCall, fn func(ctx context.Context) (value.Value, error)) {
	defer call.cancel()
	v, err := invoke(ctx, fn)
	c.mu.Lock()
	if cur, ok := c.calls[key]; ok && cur == call {
		delete(c.calls, key)
	}
	if err != nil {
		c.stats.Failed++
	}
	c.mu.Unlock()
	call.settle(v, err)
}

// invoke runs fn and turns a panic into an error: fn runs on its own
// goroutine, where a panic could not unwind into a caller.
func invoke(ctx context.Context, fn func(ctx context.Context) (value.Value, error)) (v value.Value, err error) {
	defer func() {
		if p := recover(); p != nil {
			v, err = nil, fmt.Errorf("%w: %v", ErrCoalescedCallPanicked, p)
		}
	}()
	return fn(ctx)
}

func (c *Coalescer) await(ctx context.Context, call *sharedCall) (value.Value, error) {
	select {
	case <-call.done:
		c.leave(call)
		return call.val, call.err
	case <-ctx.Done():
		c.leave(call)
		return nil, ctx.Err()
	}
}

// leave drops one participant and cancels the shared call when the last
// one has gone.
func (c *Coalescer) leave(call *sharedCall) {
	c.mu.Lock()
	call.active--
	last := call.active <= 0
	c.mu.Unlock()
	if last {
		call.cancel()
	}
}

// CoalesceKey returns the key identical calls share: the method and every
// parameter in an encoding that tells kinds apart (the integer 1, the
// string "1" and the double 1 give different keys) and delimits each
// string by its length.
func CoalesceKey(method string, params []value.Value) string {
	var b strings.Builder
	writeString(&b, method)
	for _, p := range params {
		writeValue(&b, p)
	}
	return b.String()
}

func writeString(b *strings.Builder, s string) {
	b.WriteString(strconv.Itoa(len(s)))
	b.WriteByte(':')
	b.WriteString(s)
}

func writeValue(b *strings.Builder, v value.Value) {
	switch x := v.(type) {
	case nil:
		b.WriteByte('_')
	case value.Nil:
		b.WriteByte('n')
	case value.Int:
		b.WriteByte('i')
		b.WriteString(strconv.FormatInt(int64(x), 10))
		b.WriteByte(';')
	case value.Bool:
		b.WriteByte('b')
		b.WriteString(strconv.FormatBool(bool(x)))
		b.WriteByte(';')
	case value.String:
		b.WriteByte('s')
		writeString(b, string(x))
	case value.Double:
		b.WriteByte('d')
		b.WriteString(strconv.FormatUint(math.Float64bits(float64(x)), 16))
		b.WriteByte(';')
	case value.DateTime:
		b.WriteByte('t')
		writeString(b, time.Time(x).Format(time.RFC3339Nano))
	case value.Base64:
		b.WriteByte('x')
		writeString(b, string(x))
	case value.Struct:
		b.WriteByte('{')
		b.WriteString(strconv.Itoa(len(x.Members)))
		b.WriteByte(':')
		for _, m := range x.Members {
			writeString(b, m.Name)
			writeValue(b, m.Value)
		}
	case value.Array:
		b.WriteByte('[')
		b.WriteString(strconv.Itoa(len(x)))
		b.WriteByte(':')
		for _, e := range x {
			writeValue(b, e)
		}
	}
}
