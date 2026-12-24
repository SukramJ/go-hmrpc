// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpc

import (
	"context"
	"time"
)

// Observer sees every call a client of the module makes. It is the hook for
// metrics and tracing; the module itself records nothing.
//
// A client calls [Observer.Start] after the request is validated and before
// it goes on the wire, and [Observer.End] exactly once for every Start, with
// the span Start returned. Both run on the calling goroutine and must not
// block.
type Observer interface {
	Start(ctx context.Context, call Context) Span
	End(span Span, result Result)
}

// Span is the observer's own handle for one call; the client passes it back
// unchanged. It is any because its shape belongs to the observer (a trace
// span, a start time, nothing at all).
type Span any

// Result is the outcome of one observed call.
type Result struct {
	Duration time.Duration
	// Err is nil on success, otherwise the error the client returns to its
	// caller, already wrapped in a [*ContextError].
	Err error
}

// NopObserver observes nothing. Clients use it when none is configured.
type NopObserver struct{}

// Start implements [Observer].
func (NopObserver) Start(context.Context, Context) Span { return nil }

// End implements [Observer].
func (NopObserver) End(Span, Result) {}
