// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"sukramj.dev/go-hmrpc"
)

// guard runs consumer code (what names it) on a goroutine of the connection
// and turns a panic into an error. The consumer has no place to recover
// there, so one bad message would end the whole process. On a CCU the
// handler runs under the receiver, which recovers it the same way.
func (c *Connection) guard(what string, f func() error) (err error) {
	defer c.running(what)()
	defer func() {
		if p := recover(); p != nil {
			c.log.Error("consumer code panicked", slog.String("in", what), slog.Any("panic", p), slog.String("stack", string(debug.Stack())))
			err = fmt.Errorf("ccu: %s panicked: %v", what, p)
		}
	}()
	return f()
}

// running notes that the consumer's code what has begun; the function it
// returns notes the end. [Connection.Close] names what did not return.
func (c *Connection) running(what string) func() {
	c.runningMu.Lock()
	defer c.runningMu.Unlock()
	if c.runs == nil {
		c.runs = map[string]int{}
	}
	c.runs[what]++
	return func() {
		c.runningMu.Lock()
		defer c.runningMu.Unlock()
		c.runs[what]--
		if c.runs[what] == 0 {
			delete(c.runs, what)
		}
	}
}

// stillRunning names the consumer's code that has not returned.
func (c *Connection) stillRunning() string {
	c.runningMu.Lock()
	defer c.runningMu.Unlock()
	if len(c.runs) == 0 {
		return "a call of the connection"
	}
	return strings.Join(slices.Sorted(maps.Keys(c.runs)), ", ")
}

// within runs f and waits d for it; it reports whether f returned.
func within(d time.Duration, f func()) bool {
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-done:
		return true
	case <-t.C:
		return false
	}
}

// guardedObserver is the consumer's observer on calls the connection makes on
// its own goroutines, where a panic would end the process.
type guardedObserver struct {
	c    *Connection
	next hmrpc.Observer
}

// Start implements [hmrpc.Observer].
func (o guardedObserver) Start(ctx context.Context, call hmrpc.Context) (span hmrpc.Span) {
	_ = o.c.guard("Observer", func() error { span = o.next.Start(ctx, call); return nil })
	return span
}

// End implements [hmrpc.Observer].
func (o guardedObserver) End(span hmrpc.Span, result hmrpc.Result) {
	_ = o.c.guard("Observer", func() error { o.next.End(span, result); return nil })
}
