// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package reliability

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// queue starts an Acquire on its own goroutine, waits until it is queued,
// and returns its result channel.
func queue(ctx context.Context, t *testing.T, th *Throttle, prio Priority, addr string) <-chan error {
	t.Helper()
	before := th.Stats().Waiting
	ch := make(chan error, 1)
	go func() { ch <- th.Acquire(ctx, prio, addr) }()
	waitFor(t, func() bool { return th.Stats().Waiting == before+1 })
	return ch
}

func TestThrottleAdmitsByPriorityThenArrival(t *testing.T) {
	t.Parallel()
	th := NewThrottle(ThrottleConfig{MaxInFlight: 1})
	ctx := context.Background()
	if err := th.Acquire(ctx, PriorityLow, ""); err != nil {
		t.Fatal(err)
	}
	var (
		mu    sync.Mutex
		order []string
	)
	type entry struct {
		name string
		prio Priority
	}
	entries := []entry{{"low1", PriorityLow}, {"high1", PriorityHigh}, {"low2", PriorityLow}, {"crit", PriorityCritical}, {"high2", PriorityHigh}}
	chans := make([]<-chan error, 0, len(entries))
	for _, e := range entries {
		ch := queue(ctx, t, th, e.prio, "")
		out := make(chan error, 1)
		go func() {
			err := <-ch
			mu.Lock()
			order = append(order, e.name)
			mu.Unlock()
			out <- err
		}()
		chans = append(chans, out)
	}
	for range entries {
		th.Release()
		waitFor(t, func() bool { return th.Stats().InFlight == 1 })
		waitFor(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(order) == len(entries)-th.Stats().Waiting
		})
	}
	for _, ch := range chans {
		if err := <-ch; err != nil {
			t.Fatal(err)
		}
	}
	want := "[crit high1 high2 low1 low2]"
	mu.Lock()
	defer mu.Unlock()
	if got := sprint(order); got != want {
		t.Fatalf("order %s, want %s", got, want)
	}
}

func sprint(s []string) string {
	out := "["
	for i, x := range s {
		if i > 0 {
			out += " "
		}
		out += x
	}
	return out + "]"
}

func TestThrottleQueueDepthRejectsNonCritical(t *testing.T) {
	t.Parallel()
	th := NewThrottle(ThrottleConfig{MaxInFlight: 1, MaxQueueDepth: 1})
	ctx := context.Background()
	_ = th.Acquire(ctx, PriorityLow, "")
	first := queue(ctx, t, th, PriorityLow, "")
	if err := th.Acquire(ctx, PriorityHigh, ""); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("over depth: %v, want ErrQueueFull", err)
	}
	crit := queue(ctx, t, th, PriorityCritical, "")
	th.Release()
	if err := <-crit; err != nil {
		t.Fatal(err)
	}
	th.Release()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	s := th.Stats()
	if s.QueueRejected != 1 || s.Critical != 1 || s.Queued != 2 {
		t.Fatalf("stats %+v", s)
	}
}

func TestThrottlePurgeSupersedesQueuedCallsForAddress(t *testing.T) {
	t.Parallel()
	th := NewThrottle(ThrottleConfig{MaxInFlight: 1})
	ctx := context.Background()
	_ = th.Acquire(ctx, PriorityLow, "A:1") // in flight: never purged
	a1 := queue(ctx, t, th, PriorityLow, "A:1")
	b := queue(ctx, t, th, PriorityLow, "B:1")
	a2 := queue(ctx, t, th, PriorityHigh, "A:1")

	if n := th.Purge("", "nope"); n != 0 {
		t.Fatalf("purge of unknown: %d", n)
	}
	if n := th.Purge(); n != 0 {
		t.Fatalf("empty purge: %d", n)
	}
	// A superseding call for A:1 purges both queued A:1 calls.
	sup := make(chan error, 1)
	go func() { sup <- th.AcquireSuperseding(ctx, PriorityLow, "A:1") }()
	for _, ch := range []<-chan error{a1, a2} {
		if err := <-ch; !errors.Is(err, ErrSuperseded) {
			t.Fatalf("purged waiter: %v", err)
		}
	}
	waitFor(t, func() bool { return th.Stats().Waiting == 2 })
	th.Release()
	if err := <-b; err != nil {
		t.Fatal(err)
	}
	th.Release()
	if err := <-sup; err != nil {
		t.Fatal(err)
	}
	if s := th.Stats(); s.Purged != 2 || s.InFlight != 1 {
		t.Fatalf("stats %+v", s)
	}
}

func TestThrottleCloseReleasesWaitersWithoutPermit(t *testing.T) {
	t.Parallel()
	th := NewThrottle(ThrottleConfig{MaxInFlight: 1})
	ctx := context.Background()
	_ = th.Acquire(ctx, PriorityLow, "")
	w := queue(ctx, t, th, PriorityLow, "")
	th.Close()
	th.Close()
	if err := <-w; !errors.Is(err, ErrThrottleClosed) {
		t.Fatalf("waiter: %v", err)
	}
	if err := th.Acquire(ctx, PriorityCritical, ""); !errors.Is(err, ErrThrottleClosed) {
		t.Fatalf("after close: %v", err)
	}
	th.Release()
	th.Release() // never below zero
	if s := th.Stats(); s.InFlight != 0 || s.ClosedOut != 1 {
		t.Fatalf("stats %+v", s)
	}
}

func TestThrottleCancelledWaiterLeavesQueue(t *testing.T) {
	t.Parallel()
	th := NewThrottle(ThrottleConfig{MaxInFlight: 1})
	_ = th.Acquire(context.Background(), PriorityLow, "")
	ctx, cancel := context.WithCancel(context.Background())
	w := queue(ctx, t, th, PriorityLow, "")
	cancel()
	if err := <-w; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiter: %v", err)
	}
	if s := th.Stats(); s.Waiting != 0 || s.InFlight != 1 {
		t.Fatalf("stats %+v", s)
	}
}

// TestThrottleCancelAfterAdmissionReturnsPermit covers the race where a
// waiter is admitted and its caller gives up before it notices.
func TestThrottleCancelAfterAdmissionReturnsPermit(t *testing.T) {
	t.Parallel()
	th := NewThrottle(ThrottleConfig{MaxInFlight: 1})
	w := &waiter{ready: make(chan struct{})}
	th.mu.Lock()
	th.inFlight = 1
	th.mu.Unlock()
	close(w.ready) // admitted: wakeLocked reserved the permit
	th.cancel(w)
	if s := th.Stats(); s.InFlight != 0 {
		t.Fatalf("permit leaked: %+v", s)
	}
	// A waiter released by Purge or Close holds no permit.
	th.mu.Lock()
	th.inFlight = 1
	th.mu.Unlock()
	pw := &waiter{ready: make(chan struct{}), purged: true}
	close(pw.ready)
	th.cancel(pw)
	if s := th.Stats(); s.InFlight != 1 {
		t.Fatalf("holder's permit taken: %+v", s)
	}
	// Not admitted and not queued: nothing to do.
	th.cancel(&waiter{ready: make(chan struct{})})
}

func TestThrottleBurstWindow(t *testing.T) {
	t.Parallel()
	const window = 60 * time.Millisecond
	th := NewThrottle(ThrottleConfig{MaxInFlight: 10, BurstThreshold: 2, BurstWindow: window})
	ctx := context.Background()
	start := time.Now()
	for range 2 {
		if err := th.Acquire(ctx, PriorityLow, ""); err != nil {
			t.Fatal(err)
		}
	}
	if time.Since(start) > window/2 {
		t.Fatal("calls within the threshold were held back")
	}
	// Critical passes the window.
	if err := th.Acquire(ctx, PriorityCritical, ""); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > window/2 {
		t.Fatal("critical call was held back")
	}
	if err := th.Acquire(ctx, PriorityHigh, ""); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) < window*9/10 {
		t.Fatalf("third call after %v, want about %v", time.Since(start), window)
	}
	s := th.Stats()
	if s.BurstWaits != 1 || s.HighBurstWaits != 1 {
		t.Fatalf("stats %+v", s)
	}
	// Cancelled while held back.
	cctx, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
	defer cancel()
	_ = th.Acquire(ctx, PriorityLow, "")
	if err := th.Acquire(cctx, PriorityLow, ""); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cancelled in window: %v", err)
	}
	// Closed while held back.
	done := make(chan error, 1)
	go func() { done <- th.Acquire(ctx, PriorityLow, "") }()
	waitFor(t, func() bool { return th.Stats().BurstWaits >= 3 })
	th.Close()
	if err := <-done; !errors.Is(err, ErrThrottleClosed) {
		t.Fatalf("closed in window: %v", err)
	}
}

func TestThrottleBurstOffWhenHalfConfigured(t *testing.T) {
	t.Parallel()
	th := NewThrottle(ThrottleConfig{BurstThreshold: 1})
	ctx := context.Background()
	for range 3 {
		if err := th.Acquire(ctx, PriorityLow, ""); err != nil {
			t.Fatal(err)
		}
		th.Release()
	}
	if th.Stats().BurstWaits != 0 {
		t.Fatal("burst guard active without a window")
	}
}

func TestThrottleInterCommandDelay(t *testing.T) {
	t.Parallel()
	const gap = 40 * time.Millisecond
	th := NewThrottle(ThrottleConfig{MaxInFlight: 10, InterCommandDelay: gap})
	ctx := context.Background()
	_ = th.Acquire(ctx, PriorityLow, "")
	start := time.Now()
	if err := th.Acquire(ctx, PriorityCritical, ""); err != nil || time.Since(start) > gap/2 {
		t.Fatalf("critical held back: %v %v", err, time.Since(start))
	}
	if err := th.Acquire(ctx, PriorityLow, ""); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) < gap*9/10 {
		t.Fatalf("second call after %v, want about %v", time.Since(start), gap)
	}
	if th.Stats().DelayWaits != 1 {
		t.Fatalf("stats %+v", th.Stats())
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
	defer cancel()
	if err := th.Acquire(cctx, PriorityLow, ""); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cancelled in gap: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- th.Acquire(ctx, PriorityLow, "") }()
	waitFor(t, func() bool { return th.Stats().DelayWaits >= 3 })
	th.Close()
	if err := <-done; !errors.Is(err, ErrThrottleClosed) {
		t.Fatalf("closed in gap: %v", err)
	}
}

// TestThrottleQueuedCallHonoursPacing: a call admitted from the queue
// still waits for the pacing guards, and gives its permit back if its
// caller leaves meanwhile.
func TestThrottleQueuedCallHonoursPacing(t *testing.T) {
	t.Parallel()
	th := NewThrottle(ThrottleConfig{MaxInFlight: 1, InterCommandDelay: time.Hour})
	ctx := context.Background()
	if err := th.Acquire(ctx, PriorityCritical, ""); err != nil {
		t.Fatal(err)
	}
	// Both queue while no non-critical call has been admitted, so the
	// gap does not hold them before they queue.
	cctx, cancel := context.WithCancel(ctx)
	w1 := queue(cctx, t, th, PriorityLow, "")
	w2 := queue(cctx, t, th, PriorityLow, "")
	th.Release()
	if err := <-w1; err != nil {
		t.Fatal(err)
	}
	// w2 is admitted from the queue, then held by the gap w1 started.
	th.Release()
	waitFor(t, func() bool { return th.Stats().DelayWaits == 1 })
	cancel()
	if err := <-w2; !errors.Is(err, context.Canceled) {
		t.Fatalf("held queued call: %v", err)
	}
	if s := th.Stats(); s.InFlight != 0 {
		t.Fatalf("permit kept by cancelled call: %+v", s)
	}
}

func TestPriorityString(t *testing.T) {
	t.Parallel()
	for p, want := range map[Priority]string{PriorityLow: "low", PriorityHigh: "high", PriorityCritical: "critical", Priority(7): "unknown"} {
		if p.String() != want {
			t.Errorf("%d: %q", p, p.String())
		}
	}
	var zero Priority
	if zero != PriorityLow || zero == PriorityCritical {
		t.Fatal("the zero priority must be low, never critical")
	}
}

func TestThrottleConcurrentUseKeepsCapacity(t *testing.T) {
	t.Parallel()
	th := NewThrottle(ThrottleConfig{MaxInFlight: 3})
	var (
		mu       sync.Mutex
		cur, top int
		wg       sync.WaitGroup
	)
	for i := range 40 {
		wg.Go(func() {
			if err := th.Acquire(context.Background(), Priority(i%3), ""); err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			cur++
			top = max(top, cur)
			mu.Unlock()
			time.Sleep(100 * time.Microsecond)
			mu.Lock()
			cur--
			mu.Unlock()
			th.Release()
		})
	}
	wg.Wait()
	if top > 3 {
		t.Fatalf("%d in flight, capacity 3", top)
	}
}

// TestThrottleBurstHoldsForConcurrentCalls: calls that ask at the same moment
// must not all take the last free place of the window.
func TestThrottleBurstHoldsForConcurrentCalls(t *testing.T) {
	t.Parallel()
	const calls, threshold = 16, 2
	for range 200 {
		th := NewThrottle(ThrottleConfig{MaxInFlight: calls, BurstThreshold: threshold, BurstWindow: time.Hour})
		ctx, cancel := context.WithCancel(context.Background())
		start := make(chan struct{})
		var admitted atomic.Int32
		var wg sync.WaitGroup
		for range calls {
			wg.Go(func() {
				<-start
				if th.Acquire(ctx, PriorityLow, "") == nil {
					admitted.Add(1)
				}
			})
		}
		close(start)
		waitFor(t, func() bool { return th.Stats().BurstWaits >= calls-threshold || admitted.Load() > threshold })
		cancel()
		wg.Wait()
		if n := admitted.Load(); n != threshold {
			t.Fatalf("%d calls admitted in one window, want %d", n, threshold)
		}
		if s := th.Stats(); s.InFlight != threshold {
			t.Fatalf("refused calls kept a permit: %+v", s)
		}
	}
}
