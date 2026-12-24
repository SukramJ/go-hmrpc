// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from aiohomematic, Copyright 2021-2026 SukramJ and Daniel Perna, MIT.

package reliability

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/value"
)

func TestCoalescerRunsOnceForConcurrentCallers(t *testing.T) {
	t.Parallel()
	var hooks atomic.Int64
	c := NewCoalescer(func(string, int) { hooks.Add(1) })
	release := make(chan struct{})
	var runs atomic.Int64
	fn := func(context.Context) (value.Value, error) {
		runs.Add(1)
		<-release
		return value.Int(42), nil
	}
	const n = 10
	var wg sync.WaitGroup
	results := make(chan value.Value, n)
	for range n {
		wg.Go(func() {
			v, err := c.Do(context.Background(), "k", fn)
			if err != nil {
				t.Error(err)
			}
			results <- v
		})
	}
	waitFor(t, func() bool { return c.Stats().Total == n })
	if c.Stats().InFlight != 1 {
		t.Fatalf("in flight %d", c.Stats().InFlight)
	}
	close(release)
	wg.Wait()
	close(results)
	for v := range results {
		if v != value.Int(42) {
			t.Fatalf("result %v", v)
		}
	}
	s := c.Stats()
	if runs.Load() != 1 || s.Executed != 1 || s.Coalesced != n-1 || hooks.Load() != n-1 || s.InFlight != 0 {
		t.Fatalf("runs %d hooks %d stats %+v", runs.Load(), hooks.Load(), s)
	}
	// A finished key starts afresh.
	if _, err := c.Do(context.Background(), "k", func(context.Context) (value.Value, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	if c.Stats().Executed != 2 {
		t.Fatal("completed key was reused")
	}
}

func TestCoalescerSharesErrorsAndCountsFailures(t *testing.T) {
	t.Parallel()
	c := NewCoalescer(nil)
	boom := errors.New("boom")
	if _, err := c.Do(context.Background(), "k", func(context.Context) (value.Value, error) { return nil, boom }); !errors.Is(err, boom) {
		t.Fatalf("err %v", err)
	}
	if _, err := c.Do(context.Background(), "p", func(context.Context) (value.Value, error) { panic("bad") }); !errors.Is(err, ErrCoalescedCallPanicked) {
		t.Fatalf("panic: %v", err)
	}
	if c.Stats().Failed != 2 {
		t.Fatalf("stats %+v", c.Stats())
	}
}

func TestCoalescerStarterLeavingDoesNotFailOthers(t *testing.T) {
	t.Parallel()
	c := NewCoalescer(nil)
	release := make(chan struct{})
	var sharedCtx context.Context
	fn := func(ctx context.Context) (value.Value, error) {
		sharedCtx = ctx
		<-release
		return value.Bool(true), nil
	}
	startCtx, cancelStart := context.WithCancel(context.Background())
	starter := make(chan error, 1)
	go func() { _, err := c.Do(startCtx, "k", fn); starter <- err }()
	waitFor(t, func() bool { return c.Stats().InFlight == 1 })
	joiner := make(chan value.Value, 1)
	go func() { v, _ := c.Do(context.Background(), "k", fn); joiner <- v }()
	waitFor(t, func() bool { return c.Stats().Coalesced == 1 })
	cancelStart()
	if err := <-starter; !errors.Is(err, context.Canceled) {
		t.Fatalf("starter: %v", err)
	}
	close(release)
	if v := <-joiner; v != value.Bool(true) {
		t.Fatalf("joiner got %v", v)
	}
	if sharedCtx == nil {
		t.Fatal("fn did not run")
	}
}

func TestCoalescerCancelsSharedCallWhenEveryoneLeaves(t *testing.T) {
	t.Parallel()
	c := NewCoalescer(nil)
	cancelled := make(chan struct{})
	fn := func(ctx context.Context) (value.Value, error) {
		<-ctx.Done()
		close(cancelled)
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err := c.Do(ctx, "k", fn); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err %v", err)
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("shared call not cancelled")
	}
}

func TestCoalescerClearReleasesWaitersWithError(t *testing.T) {
	t.Parallel()
	c := NewCoalescer(nil)
	c.Clear() // empty: no-op
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := c.Do(context.Background(), "k", func(context.Context) (value.Value, error) {
			<-release
			return value.Int(1), nil
		})
		done <- err
	}()
	waitFor(t, func() bool { return c.Stats().InFlight == 1 })
	c.Clear()
	if err := <-done; !errors.Is(err, ErrCoalescerCleared) {
		t.Fatalf("err %v", err)
	}
	close(release)
	waitFor(t, func() bool { return c.Stats().InFlight == 0 })
}

func TestCoalesceKeyTellsValuesApart(t *testing.T) {
	t.Parallel()
	when := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	sets := [][]value.Value{
		nil,
		{nil},
		{value.Nil{}},
		{value.Int(1)},
		{value.String("1")},
		{value.Double(1)},
		{value.Bool(true)},
		{value.String("true")},
		{value.Base64("1")},
		{value.DateTime(when)},
		{value.String("a"), value.String("b")},
		{value.String("a:b")},
		{value.Array{value.Int(1)}},
		{value.Array{}},
		{value.Struct{Members: []value.Member{{Name: "a", Value: value.Int(1)}}}},
		{value.Struct{Members: []value.Member{{Name: "a", Value: value.String("1")}}}},
	}
	seen := map[string]int{}
	for i, s := range sets {
		k := CoalesceKey("getParamset", s)
		if j, dup := seen[k]; dup {
			t.Fatalf("sets %d and %d share key %q", j, i, k)
		}
		seen[k] = i
		if CoalesceKey("getParamset", s) != k {
			t.Fatalf("key of set %d not stable", i)
		}
	}
	if CoalesceKey("a", nil) == CoalesceKey("b", nil) {
		t.Fatal("methods share a key")
	}
}

func TestCoalescerStress(t *testing.T) {
	t.Parallel()
	c := NewCoalescer(nil)
	var wg sync.WaitGroup
	for i := range 200 {
		wg.Go(func() {
			key := string(rune('a' + i%5))
			v, err := c.Do(context.Background(), key, func(context.Context) (value.Value, error) {
				time.Sleep(50 * time.Microsecond)
				return value.String(key), nil
			})
			if errors.Is(err, ErrCoalescerCleared) {
				return
			}
			if err != nil || v != value.String(key) {
				t.Errorf("key %s: %v %v", key, v, err)
			}
			if i%50 == 0 {
				c.Clear()
			}
		})
	}
	wg.Wait()
}
