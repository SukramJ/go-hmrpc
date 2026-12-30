// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from aiohomematic, Copyright 2021-2026 SukramJ and Daniel Perna, MIT.

package reliability

import (
	"container/heap"
	"context"
	"errors"
	"sync"
	"time"
)

// Errors of a [Throttle]. None of them means that the attempt it ended
// reached the remote; an earlier attempt of a [Caller]'s call may have.
var (
	// ErrThrottleClosed: the throttle was closed; the call was not sent.
	ErrThrottleClosed = errors.New("reliability: throttle closed")
	// ErrSuperseded: a purge or a newer call for the same address or
	// target took the place of this one while it waited, in the queue or,
	// in a [Caller], for its next attempt.
	ErrSuperseded = errors.New("reliability: call superseded")
	// ErrQueueFull: the queue of waiting calls is at its bound. A stalled
	// remote drains permits at zero rate; failing fast keeps the memory
	// bounded and hands the call back to the retrier's backoff.
	ErrQueueFull = errors.New("reliability: throttle queue full")
)

// ThrottleStats is a snapshot of a [Throttle]'s gauges and counters. The
// counters are cumulative since construction.
type ThrottleStats struct {
	// InFlight is the number of permits held now.
	InFlight int
	// Waiting is the number of calls queued for a permit now.
	Waiting int
	// Critical counts [PriorityCritical] acquisitions.
	Critical int64
	// Queued counts non-critical calls that found no free permit, those
	// refused with [ErrQueueFull] included.
	Queued int64
	// QueueRejected counts calls refused with [ErrQueueFull].
	QueueRejected int64
	// Purged counts queued calls cancelled by a purge.
	Purged int64
	// BurstWaits counts calls held back by the burst window.
	BurstWaits int64
	// HighBurstWaits counts [PriorityHigh] calls held back by the burst
	// window; a subset of BurstWaits.
	HighBurstWaits int64
	// DelayWaits counts calls held back by the inter-command delay.
	DelayWaits int64
	// ClosedOut counts waiting calls released by [Throttle.Close].
	ClosedOut int64
}

// Throttle is a priority-aware semaphore: at most MaxInFlight callers hold
// a permit, and waiting callers are admitted by priority, critical first,
// in arrival order within one priority. Optional guards pace non-critical
// calls: a burst window, a minimum gap between calls and a bound on the
// queue. A [PriorityCritical] call passes all three guards and waits only
// for a permit. Safe for concurrent use.
type Throttle struct {
	cfg     ThrottleConfig
	closeCh chan struct{}

	mu        sync.Mutex
	closed    bool
	inFlight  int
	waiters   waiterHeap
	seq       uint64
	burst     []time.Time
	lastAdmit time.Time
	stats     ThrottleStats
}

// NewThrottle returns a throttle. MaxInFlight below 1 means 1; the burst
// guard is on only when BurstThreshold and BurstWindow are both positive.
func NewThrottle(cfg ThrottleConfig) *Throttle {
	cfg.MaxInFlight = max(cfg.MaxInFlight, 1)
	if cfg.BurstThreshold <= 0 || cfg.BurstWindow <= 0 {
		cfg.BurstThreshold, cfg.BurstWindow = 0, 0
	}
	return &Throttle{cfg: cfg, closeCh: make(chan struct{})}
}

// Acquire blocks until the caller holds a permit, and returns nil, or
// fails with ctx's error, [ErrThrottleClosed], [ErrQueueFull] or
// [ErrSuperseded]. addr tags the waiting call for [Throttle.Purge]; it may
// be empty. Each successful Acquire needs exactly one [Throttle.Release].
func (t *Throttle) Acquire(ctx context.Context, prio Priority, addr string) error {
	return t.acquire(ctx, prio, addr, nil)
}

// acquire is [Throttle.Acquire] for the call tk, nil outside a [Caller].
func (t *Throttle) acquire(ctx context.Context, prio Priority, addr string, tk *ticket) error {
	if prio == PriorityCritical {
		t.mu.Lock()
		t.stats.Critical++
		t.mu.Unlock()
	}
	if err := t.pace(ctx, prio, false); err != nil {
		return err
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return ErrThrottleClosed
	}
	if t.inFlight < t.cfg.MaxInFlight && t.waiters.Len() == 0 {
		t.inFlight++
		t.mu.Unlock()
		return t.admit(ctx, prio)
	}
	if prio != PriorityCritical {
		t.stats.Queued++
		if t.cfg.MaxQueueDepth > 0 && t.waiters.Len() >= t.cfg.MaxQueueDepth {
			t.stats.QueueRejected++
			t.mu.Unlock()
			return ErrQueueFull
		}
	}
	w := &waiter{ready: make(chan struct{}), prio: prio, seq: t.seq, addr: addr, tk: tk}
	t.seq++
	heap.Push(&t.waiters, w)
	t.mu.Unlock()

	select {
	case <-w.ready:
		switch {
		case w.purged:
			return ErrSuperseded
		case w.closedOut:
			// Close hands no permit to the waiters it drains.
			return ErrThrottleClosed
		}
		// The permit is reserved, but the pacing guards still apply: a
		// call that queued before any sample was taken must not bypass
		// them.
		return t.admit(ctx, prio)
	case <-ctx.Done():
		t.cancel(w)
		return ctx.Err()
	}
}

// AcquireSuperseding purges the calls queued for addr, then acquires like
// [Throttle.Acquire]. The two steps lock separately: a call for addr that
// queues between them is not purged.
func (t *Throttle) AcquireSuperseding(ctx context.Context, prio Priority, addr string) error {
	if addr != "" {
		t.Purge(addr)
	}
	return t.Acquire(ctx, prio, addr)
}

// Release returns a permit and admits the most urgent waiting call.
func (t *Throttle) Release() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.inFlight > 0 {
		t.inFlight--
	}
	t.wakeLocked()
}

// Purge cancels every queued call tagged with one of addrs; each fails with
// [ErrSuperseded]. Calls already holding a permit are not touched. Empty
// addresses are ignored. It returns the number of cancelled calls.
func (t *Throttle) Purge(addrs ...string) int {
	set := make(map[string]struct{}, len(addrs))
	for _, a := range addrs {
		if a != "" {
			set[a] = struct{}{}
		}
	}
	if len(set) == 0 {
		return 0
	}
	return t.purge(func(w *waiter) bool {
		_, hit := set[w.addr]
		return hit
	})
}

// purge cancels the queued calls match selects.
func (t *Throttle) purge(match func(*waiter) bool) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := 0
	keep := t.waiters[:0]
	for _, w := range t.waiters {
		if match(w) {
			w.purged = true
			close(w.ready)
			n++
			continue
		}
		keep = append(keep, w)
	}
	clear(t.waiters[len(keep):])
	t.waiters = keep
	heap.Init(&t.waiters)
	t.stats.Purged += int64(n)
	return n
}

// Close refuses further calls and releases every waiting one with
// [ErrThrottleClosed]. Calls holding a permit keep it. Close is idempotent.
func (t *Throttle) Close() {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	for t.waiters.Len() > 0 {
		w := popWaiter(&t.waiters)
		w.closedOut = true
		t.stats.ClosedOut++
		close(w.ready)
	}
	t.mu.Unlock()
	close(t.closeCh)
}

// Stats returns a snapshot of the gauges and counters.
func (t *Throttle) Stats() ThrottleStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.stats
	s.InFlight = t.inFlight
	s.Waiting = t.waiters.Len()
	return s
}

// admit waits for the pacing guards with a permit in hand and records the
// admission. When the wait fails, it gives the permit back.
func (t *Throttle) admit(ctx context.Context, prio Priority) error {
	if err := t.pace(ctx, prio, true); err != nil {
		t.Release()
		return err
	}
	return nil
}

// pace waits until the burst window and the inter-command delay admit a
// non-critical call. With record it records the admission under the same lock
// as the check that allowed it, so calls that check at the same moment cannot
// all take the last free place of the window.
func (t *Throttle) pace(ctx context.Context, prio Priority, record bool) error {
	if prio == PriorityCritical {
		return nil
	}
	burstCounted, delayCounted := false, false
	for {
		t.mu.Lock()
		if t.closed {
			t.mu.Unlock()
			return ErrThrottleClosed
		}
		now := time.Now()
		var wait time.Duration
		if t.cfg.BurstThreshold > 0 {
			t.pruneLocked(now)
			if len(t.burst) >= t.cfg.BurstThreshold {
				wait = t.burst[0].Add(t.cfg.BurstWindow).Sub(now)
				if !burstCounted {
					burstCounted = true
					t.stats.BurstWaits++
					if prio == PriorityHigh {
						t.stats.HighBurstWaits++
					}
				}
			}
		}
		if wait <= 0 && t.cfg.InterCommandDelay > 0 && !t.lastAdmit.IsZero() {
			if gap := t.cfg.InterCommandDelay - now.Sub(t.lastAdmit); gap > 0 {
				wait = gap
				if !delayCounted {
					delayCounted = true
					t.stats.DelayWaits++
				}
			}
		}
		if wait <= 0 && record {
			t.admitLocked(now)
		}
		t.mu.Unlock()
		if wait <= 0 {
			return nil
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-t.closeCh:
			timer.Stop()
			return ErrThrottleClosed
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

// admitLocked records a non-critical admission for the pacing guards.
// Critical calls are not recorded, so emergency traffic does not slow the
// calls after it.
func (t *Throttle) admitLocked(now time.Time) {
	t.lastAdmit = now
	if t.cfg.BurstThreshold > 0 {
		t.pruneLocked(now)
		t.burst = append(t.burst, now)
	}
}

func (t *Throttle) pruneLocked(now time.Time) {
	cutoff := now.Add(-t.cfg.BurstWindow)
	i := 0
	for i < len(t.burst) && !t.burst[i].After(cutoff) {
		i++
	}
	if i > 0 {
		t.burst = append(t.burst[:0], t.burst[i:]...)
	}
}

// wakeLocked hands a free permit to the most urgent waiting call.
func (t *Throttle) wakeLocked() {
	if t.inFlight >= t.cfg.MaxInFlight || t.waiters.Len() == 0 {
		return
	}
	w := popWaiter(&t.waiters)
	t.inFlight++
	close(w.ready)
}

// cancel removes a waiter whose caller gave up. A waiter that was already
// admitted holds a reserved permit, which goes back; one released by Purge
// or Close was given none.
func (t *Throttle) cancel(w *waiter) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i, o := range t.waiters {
		if o == w {
			heap.Remove(&t.waiters, i)
			return
		}
	}
	if w.purged || w.closedOut {
		return
	}
	select {
	case <-w.ready:
		if t.inFlight > 0 {
			t.inFlight--
		}
		t.wakeLocked()
	default:
	}
}

type waiter struct {
	ready     chan struct{}
	prio      Priority
	seq       uint64
	addr      string
	tk        *ticket // nil outside a [Caller]
	purged    bool    // set under the throttle's lock before ready closes
	closedOut bool    // set under the throttle's lock before ready closes
}

// waiterHeap orders waiters by priority, most urgent first, then by
// arrival.
type waiterHeap []*waiter

func (h waiterHeap) Len() int { return len(h) }

func (h waiterHeap) Less(i, j int) bool {
	if h[i].prio != h[j].prio {
		return h[i].prio > h[j].prio
	}
	return h[i].seq < h[j].seq
}

func (h waiterHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

// Push implements heap.Interface; only popWaiter and Acquire use it, and
// only with *waiter. The parameter type is fixed by heap.Interface.
func (h *waiterHeap) Push(x any) {
	if w, ok := x.(*waiter); ok {
		*h = append(*h, w)
	}
}

// Pop implements heap.Interface; its result type is fixed by
// heap.Interface.
func (h *waiterHeap) Pop() any {
	old := *h
	n := len(old)
	w := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return w
}

func popWaiter(h *waiterHeap) *waiter {
	w, _ := heap.Pop(h).(*waiter)
	return w
}
