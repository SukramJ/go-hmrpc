// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package sendtrack tells a call that never reached the remote apart from
// one whose reply was lost after the request went out.
//
// A transport error alone does not say whether the remote saw the call: a
// refused dial and a connection that breaks after the request was written
// both surface as an error. For a read the difference does not matter; for
// a state-changing call it decides whether sending it again repeats an
// action the remote already took.
package sendtrack

import (
	"fmt"
	"net/http"
	"net/http/httptrace"
	"sync/atomic"

	hmrpc "sukramj.dev/go-hmrpc"
)

// Tracker records whether a request was written in full.
type Tracker struct {
	written atomic.Bool
}

// Trace returns req with a client trace that marks the tracker once the
// request, headers and body, was written without error. A write that fails
// part-way leaves it unmarked: the remote never received a complete request
// and cannot have executed it.
func (t *Tracker) Trace(req *http.Request) *http.Request {
	trace := &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				t.written.Store(true)
			}
		},
	}
	return req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
}

// MarkWritten records a complete write; raw-socket transports call it after
// the request frame went out.
func (t *Tracker) MarkWritten() { t.written.Store(true) }

// Written reports whether the request reached the wire in full.
func (t *Tracker) Written() bool { return t.written.Load() }

// Err wraps a transport error from sending the request or reading its
// reply: [hmrpc.ErrReplyLost] once the request was written,
// [hmrpc.ErrNoConnection] before that.
func (t *Tracker) Err(err error) error {
	if t.Written() {
		return fmt.Errorf("%w: %w", hmrpc.ErrReplyLost, err)
	}
	return fmt.Errorf("%w: %w", hmrpc.ErrNoConnection, err)
}
