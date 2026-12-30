// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package batch keeps the account of one system.multicall while it is
// served: how large its answer has become and which sub-calls failed. A
// system.multicall inside another one shares the account of the outer one,
// so nesting neither multiplies the limit nor the log lines.
package batch

import (
	"context"
	"fmt"
	"sync"
	"unicode/utf8"

	"sukramj.dev/go-hmrpc/value"
)

// Method is the method name of a batch.
const Method = "system.multicall"

// arrayHead is the size of an array or a struct without its content: a type
// tag and a count.
const arrayHead = 8

// Failure describes a failed sub-call.
type Failure struct {
	Method  string
	Index   int // position in the batch that holds the sub-call
	Code    int
	Message string
}

// Run is the account of one request. Safe for concurrent use.
type Run struct {
	limit int64

	mu     sync.Mutex
	size   int64
	calls  int
	failed int
	first  Failure
}

type runKey struct{}

// Start returns the account ctx carries, or a new one with the given limit in
// bytes and a context carrying it. outer reports whether it is new: the caller
// serves the request itself, not a batch inside it.
func Start(ctx context.Context, limit int64) (_ context.Context, r *Run, outer bool) {
	if r, ok := ctx.Value(runKey{}).(*Run); ok {
		return ctx, r, false
	}
	r = &Run{limit: limit, size: arrayHead}
	return context.WithValue(ctx, runKey{}, r), r, true
}

// Add records a sub-call of method and the entry it adds to the answer. It
// returns an error once the answer is larger than the limit, and from then on
// for every call: the batch cannot be answered any more.
//
// The size is that of the BIN-RPC encoding. XML-RPC takes more bytes for
// every value, so a batch refused here is too large in either protocol.
func (r *Run) Add(method string, entry value.Value) error {
	var n int64
	if _, isResult := entry.(value.Array); isResult && method == Method {
		// The results of an inner batch, which it has added itself: what is
		// left is the array of results and the one around it.
		n = 2 * arrayHead
	} else {
		n = Size(entry)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	r.size += n
	if r.size > r.limit {
		return fmt.Errorf("%s: answer exceeds %d bytes", Method, r.limit)
	}
	return nil
}

// Fail records that a sub-call failed. Only the first failure is kept.
func (r *Run) Fail(f Failure) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failed == 0 {
		r.first = f
	}
	r.failed++
}

// Summary returns the number of sub-calls that ran, how many of them failed,
// and the first failure.
func (r *Run) Summary() (calls, failed int, first Failure) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls, r.failed, r.first
}

// Size returns the number of bytes v takes in BIN-RPC.
func Size(v value.Value) int64 {
	switch x := v.(type) {
	case value.Bool:
		return 5
	case value.Double:
		return 12
	case value.String:
		return 8 + textSize(string(x))
	case value.Base64:
		return 8 + int64(len(x))
	case value.Array:
		n := int64(arrayHead)
		for _, e := range x {
			n += Size(e)
		}
		return n
	case value.Struct:
		n := int64(arrayHead)
		for _, m := range x.Members {
			n += 4 + textSize(m.Name) + Size(m.Value)
		}
		return n
	default: // Int, DateTime, and Nil, which is sent as an empty string
		return 8
	}
}

// textSize is the length of s in ISO-8859-1, one byte per character.
func textSize(s string) int64 { return int64(utf8.RuneCountInString(s)) }
