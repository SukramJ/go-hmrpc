// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpc

import (
	"context"
	"time"
)

// receiptKey is the context key of a [receipt].
type receiptKey struct{}

// receipt is when a callback arrived and which batch it came in.
type receipt struct {
	at    time.Time
	batch uint64
}

// WithReceipt returns ctx carrying the receive time and the batch id of the
// call it serves. rfd and hs485d send the events queued for a client as one
// system.multicall (OpenCCU-Base src/libhsscomm/HSSXmlRpcEventDispatcher.cpp:39-70,
// src/libelvutils/Actor.cpp:62-76), which the server unrolls into one
// handler call per sub-call; the receipt is stamped once per request,
// before it is unrolled, so every sub-call of a batch carries the same time
// and id. A
// zero at or batch reads as absent: [ReceivedAt] or [Batch] then reports
// false; a context stamped so is not stamped again. The receiver, [Mux] and an openccu-lite connection stamp it; a
// handler reads it with [ReceivedAt] and [Batch]. A test or another receive
// path may stamp it too.
func WithReceipt(ctx context.Context, at time.Time, batch uint64) context.Context {
	return context.WithValue(ctx, receiptKey{}, receipt{at: at, batch: batch})
}

// ReceivedAt reports when the request carrying this call arrived; ok is
// false outside a receive path.
func ReceivedAt(ctx context.Context) (t time.Time, ok bool) {
	r, ok := ctx.Value(receiptKey{}).(receipt)
	if !ok || r.at.IsZero() {
		return time.Time{}, false
	}
	return r.at, true
}

// Batch reports the request this call came in: equal for every sub-call of
// one system.multicall, distinct across requests served by one receiver or
// one [Mux] (on openccu-lite, the box's batch). ok is false outside a
// receive path.
func Batch(ctx context.Context) (id uint64, ok bool) {
	r, ok := ctx.Value(receiptKey{}).(receipt)
	if !ok || r.batch == 0 {
		return 0, false
	}
	return r.batch, true
}

// hasReceipt reports whether ctx already carries a receipt, so a nested
// dispatch keeps the outer request's.
func hasReceipt(ctx context.Context) bool {
	_, ok := ctx.Value(receiptKey{}).(receipt)
	return ok
}

// StampReceipt returns ctx with a receipt of now and the next id of
// counter, unless ctx already carries one. Servers call it once per
// request, before unrolling a system.multicall.
func StampReceipt(ctx context.Context, next func() uint64) context.Context {
	if hasReceipt(ctx) {
		return ctx
	}
	return WithReceipt(ctx, time.Now(), next())
}
